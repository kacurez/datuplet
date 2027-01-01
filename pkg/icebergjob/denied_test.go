package icebergjob

import (
	"cmp"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	icebergtable "github.com/apache/iceberg-go/table"
)

// s3Answers is an S3 server with one bucket, "b". It answers a request for an
// object with the status its key has in objects, or 404, and a listing with
// listStatus and the keys in listed.
type s3Answers struct {
	objects    map[string]int
	listed     []string
	listStatus int
	listings   atomic.Int32
}

func (s *s3Answers) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	status, body := http.StatusOK, "x"
	if key := strings.TrimPrefix(r.URL.Path, "/b"); strings.Trim(key, "/") == "" {
		s.listings.Add(1)
		type object struct {
			Key, LastModified string
			Size              int
		}
		page := struct {
			XMLName  xml.Name `xml:"ListBucketResult"`
			Contents []object
		}{}
		for _, k := range s.listed {
			if strings.HasPrefix(k, r.URL.Query().Get("prefix")) {
				page.Contents = append(page.Contents, object{Key: k, LastModified: "2027-01-01T00:00:00.000Z", Size: 1})
			}
		}
		out, _ := xml.Marshal(page)
		status, body = s.listStatus, string(out)
	} else {
		status = cmp.Or(s.objects[strings.TrimPrefix(key, "/")], http.StatusNotFound)
	}
	code := map[int]string{403: "AccessDenied", 404: "NoSuchKey", 400: "InvalidRequest"}[status]
	if code != "" {
		body = "<Error><Code>" + code + "</Code></Error>"
	}
	w.Header().Set("Content-Type", "application/xml")
	w.Header().Set("Content-Length", fmt.Sprint(len(body)))
	w.WriteHeader(status)
	if r.Method != http.MethodHead {
		fmt.Fprint(w, body)
	}
}

// open starts s and returns iceberg-go's IO on it.
func (s *s3Answers) open(t *testing.T) iceio.IO {
	t.Helper()
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	fsys, err := iceio.LoadFS(context.Background(), map[string]string{
		iceio.S3EndpointURL: srv.URL, iceio.S3Region: "local-01", iceio.S3ForceVirtualAddressing: "false",
		iceio.S3AccessKeyID: "id", iceio.S3SecretAccessKey: "secret", iceio.S3SessionToken: "token",
	}, "s3://b/t")
	if err != nil {
		t.Fatal(err)
	}
	return fsys
}

// otherIO is an IO that is not iceberg-go's blob IO, as that for GCS is not.
type otherIO struct{ iceio.IO }

// A 403 says that an object is gone only when a listing shows that it is.
func TestIsGone(t *testing.T) {
	const key = "t/data/a.parquet"
	for name, tc := range map[string]struct {
		object, list int
		listed       []string
		other        bool
		gone         bool
		listings     int32
	}{
		"404":                             {object: 404, gone: true},
		"403, not listed":                 {object: 403, list: 200, gone: true, listings: 1},
		"403, longer names listed":        {object: 403, list: 200, listed: []string{key + ".tmp"}, gone: true, listings: 1},
		"403, listed":                     {object: 403, list: 200, listed: []string{key, key + ".tmp"}, listings: 1},
		"403, listing denied":             {object: 403, list: 403, listings: 1},
		"403, listing fails":              {object: 403, list: 400, listings: 1},
		"403 of a storage without a list": {object: 403, list: 200, other: true},
		"another error":                   {object: 400, list: 200},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			s := &s3Answers{objects: map[string]int{key: tc.object}, listStatus: tc.list, listed: tc.listed}
			fsys := s.open(t)
			if tc.other {
				fsys = otherIO{fsys}
			}
			path := "s3://b/" + key
			_, openErr := fsys.Open(path)
			for op, err := range map[string]error{"open": openErr, "remove": fsys.Remove(path)} {
				s.listings.Store(0)
				if err == nil {
					t.Fatalf("%s: no error", op)
				}
				if got := isGone(ctx, fsys, path, err); got != tc.gone || s.listings.Load() != tc.listings {
					t.Errorf("%s: isGone(%v) = %v after %d listings, want %v after %d", op, err, got, s.listings.Load(), tc.gone, tc.listings)
				}
			}
		})
	}
}

// missingFile names the file that is gone, and keeps an error that can pass.
func TestMissingFileDenied(t *testing.T) {
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64})
	md, err := icebergtable.NewMetadata(schema, iceberg.UnpartitionedSpec, icebergtable.UnsortedSortOrder, "s3://b/t", nil)
	if err != nil {
		t.Fatal(err)
	}
	paths := []string{"s3://b/t/1", "s3://b/t/2", "s3://b/t/3"}
	for name, tc := range map[string]struct {
		s    *s3Answers
		err  string // the key whose answer is the error of the commit
		gone string
	}{
		"gone":            {&s3Answers{objects: map[string]int{"t/1": 200, "t/2": 403, "t/3": 200}, listStatus: 200, listed: []string{"t/1", "t/3"}}, "t/2", "t/2"},
		"not permitted":   {&s3Answers{objects: map[string]int{"t/1": 200, "t/2": 403, "t/3": 403}, listStatus: 200, listed: []string{"t/1", "t/2", "t/3"}}, "t/2", ""},
		"nothing allowed": {&s3Answers{objects: map[string]int{"t/1": 403, "t/2": 403, "t/3": 403}, listStatus: 403}, "t/1", ""},
		"back again":      {&s3Answers{objects: map[string]int{"t/1": 200, "t/2": 200, "t/3": 200, "x": 403}, listStatus: 200}, "x", ""},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			fsys := tc.s.open(t)
			_, cause := fsys.Open("s3://b/" + tc.err)
			tbl := icebergtable.New(icebergtable.Identifier{"ns", "t"}, md, "s3://b/t/m.json",
				func(context.Context) (iceio.IO, error) { return fsys, nil }, nil)
			got := missingFile(ctx, tbl, paths, cause)
			if !errors.Is(got, cause) || IsNotApplicable(got) != (tc.gone != "") {
				t.Fatalf("missingFile = %v, want gone = %q", got, tc.gone)
			}
			if tc.gone != "" && !strings.Contains(got.Error(), "data file s3://b/"+tc.gone+" is gone") {
				t.Errorf("missingFile = %v, want it to name %s", got, tc.gone)
			}
			// Without permissions, one file is enough to see that.
			if n := tc.s.listings.Load(); n > 1 {
				t.Errorf("%d listings, want at most 1", n)
			}
		})
	}
}

// A file that is already gone counts as deleted also when S3 answers 403.
func TestDeleteFilesDenied(t *testing.T) {
	s := &s3Answers{objects: map[string]int{"t/gone": 403, "t/kept": 403}, listStatus: 200, listed: []string{"t/kept"}}
	deleted, left, bytes := deleteFiles(context.Background(), s.open(t), []string{"s3://b/t/gone", "s3://b/t/kept"},
		map[string]int64{"s3://b/t/gone": 5, "s3://b/t/kept": 7})
	if deleted != 1 || left != 1 || bytes != 5 {
		t.Errorf("deleted %d (%d bytes), left %d; want 1 (5 bytes), 1", deleted, bytes, left)
	}
}
