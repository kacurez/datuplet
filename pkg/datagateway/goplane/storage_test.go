package goplane

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/io/gocloud/blobfs"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go/middleware"
	"github.com/google/uuid"
	"gocloud.dev/blob"
	"gocloud.dev/blob/memblob"
	"gocloud.dev/gcerrors"

	"github.com/datuplet/datuplet/pkg/catalogwriter"
	"github.com/datuplet/datuplet/pkg/icebergjob"
)

// TestAbortWithoutCancel: with the middleware, AbortMultipartUpload reaches
// the server although its context is already cancelled (as it is when the
// transfer manager aborts an upload the writer cancelled); other operations
// still honour cancellation.
func TestAbortWithoutCancel(t *testing.T) {
	var aborts, others atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete && r.URL.Query().Has("uploadId") {
			aborts.Add(1)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		others.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	client := s3.New(s3.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(srv.URL),
		UsePathStyle: true,
		Credentials:  credentials.NewStaticCredentialsProvider("k", "s", ""),
		APIOptions:   []func(*middleware.Stack) error{abortWithoutCancel},
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
		Bucket: aws.String("b"), Key: aws.String("k"), UploadId: aws.String("u1"),
	}); err != nil {
		t.Fatalf("AbortMultipartUpload on a cancelled context: %v", err)
	}
	if aborts.Load() != 1 {
		t.Fatalf("server saw %d aborts", aborts.Load())
	}
	if _, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String("b"), Key: aws.String("k")}); err == nil {
		t.Fatal("HeadObject ignored the cancelled context")
	}
	if others.Load() != 0 {
		t.Fatalf("server saw %d other requests", others.Load())
	}
}

func TestIOProps(t *testing.T) {
	exp := time.UnixMilli(1_900_000_000_000)
	s3 := func(endpoint, region string) catalogwriter.S3Creds {
		return catalogwriter.S3Creds{
			AccessKeyID: "AKIA-test", SecretAccessKey: "SECRET-VALUE", SessionToken: "SESSION-VALUE",
			Region: region, Endpoint: endpoint, Issued: exp.Add(-time.Hour), Expires: exp,
		}
	}
	s3Base := func(region string) map[string]string {
		return map[string]string{
			"s3.access-key-id":     "AKIA-test",
			"s3.secret-access-key": "SECRET-VALUE",
			"s3.session-token":     "SESSION-VALUE",
			"s3.region":            region,
		}
	}
	with := func(m map[string]string, kv ...string) map[string]string {
		out := maps.Clone(m)
		for i := 0; i < len(kv); i += 2 {
			out[kv[i]] = kv[i+1]
		}
		return out
	}
	cases := []struct {
		name  string
		creds catalogwriter.Creds
		want  map[string]string
	}{
		{"minio endpoint path style", s3("http://minio.datuplet.svc:9000", "local-01"),
			with(s3Base("local-01"), "s3.endpoint", "http://minio.datuplet.svc:9000", "s3.force-virtual-addressing", "false")},
		{"aws regional endpoint virtual", s3("https://s3.eu-west-1.amazonaws.com", "eu-west-1"),
			with(s3Base("eu-west-1"), "s3.endpoint", "https://s3.eu-west-1.amazonaws.com", "s3.force-virtual-addressing", "true")},
		{"bare amazonaws.com virtual", s3("https://amazonaws.com", "eu-west-1"),
			with(s3Base("eu-west-1"), "s3.endpoint", "https://amazonaws.com", "s3.force-virtual-addressing", "true")},
		{"amazonaws look-alike path style", s3("https://x.amazonaws.com.evil.io", "eu-west-1"),
			with(s3Base("eu-west-1"), "s3.endpoint", "https://x.amazonaws.com.evil.io", "s3.force-virtual-addressing", "false")},
		{"empty region defaults", s3("http://127.0.0.1:9000", ""),
			with(s3Base("us-east-1"), "s3.endpoint", "http://127.0.0.1:9000", "s3.force-virtual-addressing", "false")},
		{"no endpoint is AWS default virtual", s3("", "eu-central-1"),
			with(s3Base("eu-central-1"), "s3.force-virtual-addressing", "true")},
		{"gcs token", catalogwriter.GCSCreds{OAuthToken: "GCS-TOKEN-VALUE", GCPProjectID: "proj-1", Expires: exp},
			map[string]string{
				"gcs.oauth2.token":            "GCS-TOKEN-VALUE",
				"gcs.oauth2.token-expires-at": "1900000000000",
				"gcs.project-id":              "proj-1",
			}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ioProps(tc.creds)
			if err != nil {
				t.Fatalf("ioProps: %v", err)
			}
			if !maps.Equal(got, tc.want) {
				t.Fatalf("props mismatch:\n got  %v\n want %v", keysOnly(got), keysOnly(tc.want))
			}
		})
	}

	secrets := []string{"SECRET-VALUE", "SESSION-VALUE", "GCS-TOKEN-VALUE"}
	bad := []struct {
		name  string
		creds catalogwriter.Creds
	}{
		{"nil creds", nil},
		{"malformed endpoint", s3("http://[::1", "r")},
		{"endpoint without host", s3("http://", "r")},
		{"s3 without key", catalogwriter.S3Creds{SecretAccessKey: "SECRET-VALUE", SessionToken: "SESSION-VALUE"}},
		{"gcs without token", catalogwriter.GCSCreds{GCPProjectID: "p"}},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ioProps(tc.creds)
			if err == nil {
				t.Fatalf("ioProps accepted %s: %v", tc.name, keysOnly(got))
			}
			for _, s := range secrets {
				if strings.Contains(err.Error(), s) {
					t.Fatalf("error leaks a secret: %v", err)
				}
			}
		})
	}
}

// keysOnly renders props without secret values for failure messages.
func keysOnly(m map[string]string) map[string]string {
	out := map[string]string{}
	for k, v := range m {
		switch k {
		case "s3.secret-access-key", "s3.session-token", "gcs.oauth2.token":
			v = "<redacted>"
		}
		out[k] = v
	}
	return out
}

func TestCredsValidity(t *testing.T) {
	now := time.Now()
	cases := []struct {
		name            string
		issued, expires time.Time
		want            bool
	}{
		{"no expiry passes", time.Time{}, time.Time{}, true},
		{"1h ttl 59m left", now.Add(-time.Minute), now.Add(59 * time.Minute), true},
		{"1h ttl 1m left", now.Add(-59 * time.Minute), now.Add(time.Minute), false},
		{"10h ttl 3h left", now.Add(-7 * time.Hour), now.Add(3 * time.Hour), true},
		{"10h ttl 2h left", now.Add(-8 * time.Hour), now.Add(2 * time.Hour), false},
		{"no issued, 3m left", time.Time{}, now.Add(3 * time.Minute), true},
		{"expired", now.Add(-2 * time.Hour), now.Add(-time.Hour), false},
	}
	for _, tc := range cases {
		c := catalogwriter.S3Creds{Issued: tc.issued, Expires: tc.expires}
		if got := validFor(c, now); got != tc.want {
			t.Errorf("%s: validFor = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// The names of a rewriter's files have a whole UUID of its own.
func TestRewriterNames(t *testing.T) {
	seen := map[string]bool{}
	for range 2 {
		prefix := New(Config{}).OpenRewriter("ns", "tbl").(*rewriter).prefix
		id, ok := strings.CutPrefix(prefix, "part-cow-")
		if _, err := uuid.Parse(id); !ok || err != nil || len(id) != 36 {
			t.Errorf("prefix %q does not end in a whole UUID", prefix)
		}
		if seen[prefix] {
			t.Errorf("prefix %q twice", prefix)
		}
		seen[prefix] = true
	}
}

// A survivor file is created, never overwritten; other files are as before.
func TestCreateUploadSurvivorOnce(t *testing.T) {
	bucket := memblob.OpenBucket(nil)
	defer bucket.Close()
	fsys := blobfs.New(context.Background(), bucket, blobfs.DefaultObjectLocationExtractor("b", "s3"))
	write := func(path, content string, opts *blob.WriterOptions) error {
		w, err := createUpload(context.Background(), fsys, path, opts)
		if err != nil {
			return err
		}
		if _, err := w.Write([]byte(content)); err != nil {
			return errors.Join(err, w.Close())
		}
		return w.Close()
	}
	for _, tc := range []struct {
		key  string
		opts *blob.WriterOptions
		once bool
	}{
		{"t/data/part-cow-x-00000.parquet", nil, true},
		{"t/data/k=a/part-cow-x-00000.parquet", partitionUploadOptions(), true},
		{"t/data/part-run-x-00000.parquet", nil, false},
	} {
		if err := write("s3://b/"+tc.key, "first", tc.opts); err != nil {
			t.Fatal(err)
		}
		err := write("s3://b/"+tc.key, "second", tc.opts)
		got, rerr := bucket.ReadAll(context.Background(), tc.key)
		if rerr != nil {
			t.Fatal(rerr)
		}
		want := "second"
		if tc.once {
			want = "first"
		}
		if (err != nil) != tc.once || string(got) != want {
			t.Errorf("%s: second create: %v, content %q", tc.key, err, got)
		}
		if tc.opts != nil && tc.opts.IfNotExist {
			t.Errorf("%s: the caller's options changed", tc.key)
		}
	}
}

// exclusiveIO is a datupleticeio.ExclusiveCreator over a bucket, as the GCS IO
// is. It notes which method made each file.
type exclusiveIO struct {
	iceio.WriteFileIO
	bucket *blob.Bucket
	calls  []string
}

func (f *exclusiveIO) Create(name string) (iceio.FileWriter, error) {
	f.calls = append(f.calls, "Create "+name)
	return f.writer(name, nil)
}

func (f *exclusiveIO) CreateExclusive(name string) (iceio.FileWriter, error) {
	f.calls = append(f.calls, "CreateExclusive "+name)
	return f.writer(name, &blob.WriterOptions{IfNotExist: true})
}

func (f *exclusiveIO) writer(name string, opts *blob.WriterOptions) (iceio.FileWriter, error) {
	w, err := f.bucket.NewWriter(context.Background(), strings.TrimPrefix(name, "gs://b/"), opts)
	if err != nil {
		return nil, err
	}
	return blobWriter{w}, nil
}

type blobWriter struct{ *blob.Writer }

func (w blobWriter) ReadFrom(r io.Reader) (int64, error) { return io.Copy(w.Writer, r) }

func TestCreateUploadExclusiveIO(t *testing.T) {
	bucket := memblob.OpenBucket(nil)
	defer bucket.Close()
	fsys := &exclusiveIO{bucket: bucket}
	var want []string
	for _, tc := range []struct{ path, method string }{
		{"gs://b/t/data/part-cow-x-00000.parquet", "CreateExclusive"},
		{"gs://b/t/data/k=a/part-cow-x-00000.parquet", "CreateExclusive"},
		{"gs://b/t/data/part-run-x-00000.parquet", "Create"},
		{"gs://b/t/data/part-cow-k=a/part-run-x-00000.parquet", "Create"},
	} {
		w, err := createUpload(context.Background(), fsys, tc.path, partitionUploadOptions())
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		want = append(want, tc.method+" "+tc.path)
	}
	if !slices.Equal(fsys.calls, want) {
		t.Errorf("calls:\n%q\nwant:\n%q", fsys.calls, want)
	}
}

// A taken survivor name fails the commit attempt only: the intent is neither
// blocked nor retried in place. The error is the one CommitTableFiles returns,
// from a rewrite that found its survivor name taken.
func TestSurvivorConflictIsRecoverable(t *testing.T) {
	pt := newPartTable(t, eventSchema)
	pt.upsertCOW(nameKey, events(evRow{1, "a", 1}, evRow{2, "a", 1}))
	data, keys := pt.upsertFiles(nameKey, events(evRow{1, "a", 2}))

	bucket := memblob.OpenBucket(nil)
	defer bucket.Close()
	fsys := &exclusiveIO{bucket: bucket}
	p := New(Config{Tables: &testTables{cat: pt.cat}})
	defer p.Close()
	taken := 0
	p.openSink = func(ctx context.Context, _ map[string]string, path string, opts *blob.WriterOptions) (io.WriteCloser, error) {
		// An upload of ours whose answer was lost has taken the name.
		w, err := createUpload(ctx, fsys, path, opts)
		if err != nil {
			return nil, err
		}
		if err := w.Close(); err != nil {
			return nil, fmt.Errorf("first upload: %w", err)
		}
		taken++
		return createUpload(ctx, fsys, path, opts)
	}

	files := append(data, keys...)
	part := &icebergjob.PartitionedFiles{SpecID: files[0].SpecID}
	var paths []string
	for _, f := range files {
		paths = append(paths, f.Path)
		part.Tuples = append(part.Tuples, f.Partition)
		part.SortOrderIDs = append(part.SortOrderIDs, f.SortOrderID)
		part.EqualityIDs = append(part.EqualityIDs, f.EqualityIDs)
	}
	_, err := icebergjob.CommitTableFiles(context.Background(), pt.cat, pt.ident, paths, part, icebergjob.WriteModeUpsert, nil, files[0].Path,
		icebergjob.WithRewriter(p.OpenRewriter("ns", "tbl")))
	if taken != 1 || gcerrors.Code(err) != gcerrors.FailedPrecondition {
		t.Fatalf("commit with %d names taken: %v", taken, err)
	}
	if icebergjob.IsNotApplicable(err) {
		t.Errorf("%v blocks the intent", err)
	}
	if catalogwriter.IsCommitConflict(err) {
		t.Errorf("%v is retried as a commit conflict", err)
	}
}
