package icebergjob

import (
	"bytes"
	"cmp"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/io/gocloud/blobfs"
	icebergtable "github.com/apache/iceberg-go/table"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"gocloud.dev/blob/s3blob"
)

// s3Answers is an S3 server with one bucket, "b". It answers a request for an
// object with the status its key has in objects, or 404, and a listing with
// listStatus and the keys in listed. fault changes every listing but those of a
// directory, which always succeed: the plan of an orphan cleanup needs one.
// Requests for other buckets are recorded, and allowed.
type s3Answers struct {
	objects    map[string]int
	bodies     map[string][]byte // objects that can be read, with their content
	listed     []string
	listStatus int
	fault      listFault
	requestID  string
	listings   atomic.Int32

	mu      sync.Mutex
	deletes []string // the keys of the DELETE requests
	foreign []string // the requests for other buckets
}

type listFault int

const (
	noAnswer       listFault = iota + 1 // the connection is closed instead of an answer
	noNextPage                          // the same, after a first page that says there is more
	cutAnswer                           // the connection is closed within the answer
	emptyBody                           // an answer without a body
	noToken                             // a page that says there is more, but not where
	sameToken                           // every page names the same next one
	tokenAtEnd                          // the last page names a next one
	otherBucket                         // the listing of another bucket
	otherPrefix                         // the listing of another prefix
	noKeyCount                          // a listing that does not count its keys
	wrongCount                          // a listing that counts more keys than it has
	noTruncated                         // a listing that does not say whether it is complete
	noKey                               // the listing of an object without a key
	foreignKey                          // the listing of an object that does not have the prefix
	commonPrefix                        // a listing that hides keys behind a common prefix
	zeroMaxKeys                         // a listing that was limited to no keys
	withDelimiter                       // a listing with a delimiter, which was not asked for
	withStartAfter                      // a listing of only later keys, the same
	withEncoding                        // a listing of encoded keys, the same
	tokenCycle                          // pages that name each other as the next one
	endless                             // every page names a new next one
	laterPage                           // the first answer is a page of a later part of the listing
	otherPage                           // the second answer is the page of another token
	noEcho                              // the second answer does not say of which token it is the page
	onSecondPage                        // no fault: the keys are on a second page
)

func (s *s3Answers) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("X-Amz-Request-Id", s.requestID)
	status, body := http.StatusOK, "x"
	if !strings.HasPrefix(r.URL.Path+"/", "/b/") {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.foreign = append(s.foreign, r.Method+" "+r.URL.String())
		return
	}
	if key := strings.TrimPrefix(r.URL.Path, "/b"); strings.Trim(key, "/") == "" {
		n := s.listings.Add(1)
		q := r.URL.Query()
		prefix, next := q.Get("prefix"), q.Has("continuation-token")
		fault, listStatus := s.fault, s.listStatus
		if strings.HasSuffix(prefix, "/") {
			fault, listStatus = 0, http.StatusOK
		}
		if n > 1000 { // the client does not stop
			fault, listStatus = 0, http.StatusInternalServerError
		}
		if fault == noAnswer || fault == noNextPage && next {
			panic(http.ErrAbortHandler)
		}
		if fault == cutAnswer {
			w.Header().Set("Content-Length", "1000")
			fmt.Fprint(w, "<ListBucketResult>")
			w.(http.Flusher).Flush()
			panic(http.ErrAbortHandler)
		}
		type object struct {
			Key          string `xml:",omitempty"`
			LastModified string
			Size         int
		}
		type common struct{ Prefix string }
		page := struct {
			XMLName               xml.Name `xml:"ListBucketResult"`
			Name, Prefix          string
			KeyCount              *int
			MaxKeys               int
			Contents              []object
			CommonPrefixes        []common
			IsTruncated           *bool
			NextContinuationToken string `xml:",omitempty"`
			Delimiter             string `xml:",omitempty"`
			StartAfter            string `xml:",omitempty"`
			EncodingType          string `xml:",omitempty"`
			ContinuationToken     string `xml:",omitempty"`
		}{Name: "b", Prefix: prefix, KeyCount: new(int), MaxKeys: 1000, IsTruncated: new(bool), ContinuationToken: q.Get("continuation-token")}
		for _, k := range s.listed {
			if strings.HasPrefix(k, prefix) && (fault != onSecondPage || next) {
				page.Contents = append(page.Contents, object{Key: k, LastModified: "2026-01-01T00:00:00.000Z", Size: 1})
			}
		}
		switch fault {
		case noKey:
			page.Contents = append(page.Contents, object{LastModified: "2026-01-01T00:00:00.000Z", Size: 1})
		case foreignKey:
			page.Contents = append(page.Contents, object{Key: "t/other", LastModified: "2026-01-01T00:00:00.000Z", Size: 1})
		}
		*page.KeyCount = len(page.Contents)
		switch fault {
		case noNextPage, sameToken:
			*page.IsTruncated, page.NextContinuationToken = true, "next"
		case onSecondPage:
			if !next {
				*page.IsTruncated, page.NextContinuationToken = true, "next"
			}
		case laterPage:
			page.ContinuationToken = "later"
		case otherPage, noEcho:
			if !next {
				*page.IsTruncated, page.NextContinuationToken = true, "next"
			} else if page.ContinuationToken = "later"; fault == noEcho {
				page.ContinuationToken = ""
			}
		case noToken:
			*page.IsTruncated = true
		case tokenAtEnd:
			page.NextContinuationToken = "next"
		case otherBucket:
			page.Name = "other"
		case otherPrefix:
			page.Prefix = "other"
		case noKeyCount:
			page.KeyCount = nil
		case wrongCount:
			*page.KeyCount++
		case noTruncated:
			page.IsTruncated = nil
		case commonPrefix:
			page.CommonPrefixes = []common{{prefix}}
		case zeroMaxKeys:
			page.MaxKeys = 0
		case withDelimiter:
			page.Delimiter = "/"
		case withStartAfter:
			page.StartAfter = prefix
		case withEncoding:
			page.EncodingType = "url"
		case tokenCycle:
			*page.IsTruncated, page.NextContinuationToken = true, "A"
			if q.Get("continuation-token") == "A" {
				page.NextContinuationToken = "B"
			}
		case endless:
			*page.IsTruncated, page.NextContinuationToken = true, fmt.Sprint("next", n)
		}
		out, _ := xml.Marshal(page)
		status, body = listStatus, string(out)
		if fault == emptyBody {
			body = ""
		}
	} else {
		key = strings.TrimPrefix(key, "/")
		if r.Method == http.MethodDelete {
			s.mu.Lock()
			s.deletes = append(s.deletes, key)
			s.mu.Unlock()
		}
		if content, ok := s.bodies[key]; ok && r.Method == http.MethodGet {
			http.ServeContent(w, r, "", time.Unix(1, 0), bytes.NewReader(content))
			return
		}
		status = cmp.Or(s.objects[key], http.StatusNotFound)
	}
	code := map[int]string{403: "AccessDenied", 404: "NoSuchKey", 400: "InvalidRequest", 500: "InternalError"}[status]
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

// A 403 or a 404 says that an object is gone only when a listing shows that it is.
func TestIsGone(t *testing.T) {
	const key = "t/data/a.parquet"
	for name, tc := range map[string]struct {
		object, list int
		listed       []string
		other        bool
		gone         bool
		listings     int32
	}{
		"404, not listed":                 {object: 404, list: 200, gone: true, listings: 1},
		"404, longer names listed":        {object: 404, list: 200, listed: []string{key + ".tmp"}, gone: true, listings: 1},
		"404, listed":                     {object: 404, list: 200, listed: []string{key, key + ".tmp"}, listings: 1},
		"404, listing denied":             {object: 404, list: 403, listings: 1},
		"404 of a storage without a list": {object: 404, list: 200, other: true},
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

func deniedTable(t *testing.T, fsys iceio.IO) *icebergtable.Table {
	t.Helper()
	return deniedTableAt(t, fsys, "s3://b/t")
}

func deniedTableAt(t *testing.T, fsys iceio.IO, location string) *icebergtable.Table {
	t.Helper()
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64})
	md, err := icebergtable.NewMetadata(schema, iceberg.UnpartitionedSpec, icebergtable.UnsortedSortOrder, location, nil)
	if err != nil {
		t.Fatal(err)
	}
	return icebergtable.New(icebergtable.Identifier{"ns", "t"}, md, location+"/m.json",
		func(context.Context) (iceio.IO, error) { return fsys, nil }, nil)
}

// A listing that breaks off says nothing, also when its error wraps the io.EOF
// that ends a listing: a commit can be tried again, a file is not deleted.
func TestBrokenListingIsNotGone(t *testing.T) {
	t.Setenv("AWS_MAX_ATTEMPTS", "1")
	for name, tc := range map[string]struct {
		fault listFault
		err   error
		pages int32 // at least: the HTTP client can ask again
	}{
		"wrapped EOF on the first page":    {noAnswer, io.EOF, 1},
		"wrapped EOF after the first page": {noNextPage, io.EOF, 2},
		"unexpected EOF":                   {cutAnswer, io.ErrUnexpectedEOF, 1},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			const path = "s3://b/t/a.parquet"
			s := &s3Answers{objects: map[string]int{"t/a.parquet": 403}, listed: []string{"t/a.parquet.tmp"},
				listStatus: 200, fault: tc.fault}
			fsys := s.open(t)
			tbl := deniedTable(t, fsys)

			if listed, err := isListed(ctx, fsys, path); listed || err == tc.err || !errors.Is(err, tc.err) {
				t.Fatalf("isListed = %v, %v; want an error that wraps %v", listed, err, tc.err)
			}
			if n := s.listings.Load(); n < tc.pages {
				t.Errorf("%d pages asked for, want at least %d", n, tc.pages)
			}

			mustNotBeGone(t, s, fsys, tbl, path)
		})
	}
}

// mustNotBeGone asserts that the answers of s do not block a commit of the file
// at path and do not count as its deletion, and that nothing else is deleted.
func mustNotBeGone(t *testing.T, s *s3Answers, fsys iceio.IO, tbl *icebergtable.Table, path string) {
	t.Helper()
	ctx := context.Background()
	_, cause := fsys.Open(path)
	if got := missingFile(ctx, tbl, []string{path}, cause); got == nil || got != cause || IsNotApplicable(got) {
		t.Errorf("commit: missingFile = %v, want the error of the storage as it is, which does not block", got)
	}
	if deleted, left, bytes := deleteFiles(ctx, fsys, []string{path}, map[string]int64{path: 5}); deleted != 0 || left != 1 || bytes != 0 {
		t.Errorf("expiry: deleted %d (%d bytes), left %d; want 0, 1 left", deleted, bytes, left)
	}
	key := strings.TrimPrefix(strings.TrimPrefix(path, "s3://"), "b/")
	s.listed = []string{key} // for the plan; a listing of the key stays as it is
	res, err := DeleteOrphansOnTable(ctx, tbl, OrphanOpts{OlderThan: time.Hour, MaxFiles: 10})
	// A listing does not spell a path as bucket/key, so that plan is refused.
	refused := strings.HasPrefix(path, "b/") && errors.Is(err, ErrRefused)
	if err == nil || !refused && !strings.Contains(err.Error(), "deleted 0 of 1 orphan files") {
		t.Errorf("orphan cleanup = %+v, %v; want an error that says 0 of 1 deleted", res, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if slices.ContainsFunc(s.deletes, func(k string) bool { return k != key }) {
		t.Errorf("DELETE of %q, want only %s", s.deletes, key)
	}
}

// Neither a 403 nor a 404 is enough when the listing that must confirm it is not
// a whole listing of the key.
func TestUnprovenIsNotGone(t *testing.T) {
	t.Setenv("AWS_MAX_ATTEMPTS", "1")
	const path = "s3://b/t/a.parquet"
	for name, answer := range map[string]*s3Answers{
		"empty body":               {fault: emptyBody},
		"truncated, no token":      {fault: noToken},
		"truncated, same token":    {fault: sameToken},
		"complete, but a token":    {fault: tokenAtEnd},
		"another bucket":           {fault: otherBucket},
		"another prefix":           {fault: otherPrefix},
		"no key count":             {fault: noKeyCount},
		"fewer keys than counted":  {fault: wrongCount},
		"not said to be complete":  {fault: noTruncated},
		"an object without a key":  {fault: noKey},
		"an object elsewhere":      {fault: foreignKey},
		"a common prefix":          {fault: commonPrefix},
		"at most 0 keys":           {fault: zeroMaxKeys},
		"a delimiter":              {fault: withDelimiter},
		"only later keys":          {fault: withStartAfter},
		"encoded keys":             {fault: withEncoding},
		"a later page first":       {fault: laterPage},
		"another page second":      {fault: otherPage},
		"a second page of nothing": {fault: noEcho},
		"server error":             {listStatus: 500},
		"server error, id has 301": {listStatus: 500, requestID: "7301A"},
		"denied, id has 301":       {listStatus: 403, requestID: "7301A"},
		"listed":                   {listed: []string{"t/a.parquet"}},
		"listed on page 2":         {listed: []string{"t/a.parquet"}, fault: onSecondPage},
	} {
		for _, status := range []int{403, 404} {
			t.Run(fmt.Sprintf("%d, %s", status, name), func(t *testing.T) {
				s := &s3Answers{objects: map[string]int{"t/a.parquet": status}, listStatus: cmp.Or(answer.listStatus, 200),
					listed: answer.listed, fault: answer.fault, requestID: answer.requestID}
				fsys := s.open(t)
				mustNotBeGone(t, s, fsys, deniedTable(t, fsys), path)
			})
		}
	}
}

// gocloud takes any error with "301" in its text for "not found". The file is
// there: its commit can be tried again, its deletion failed, and the object that
// has its name and a slash, which iceberg-go deletes then, stays.
func TestMisreadNotFoundIsNotGone(t *testing.T) {
	t.Setenv("AWS_MAX_ATTEMPTS", "1")
	for name, tc := range map[string]struct{ status, slash int }{
		"500":                    {500, 404},
		"403":                    {403, 404},
		"500, a slash object":    {500, 200},
		"403, a slash object":    {403, 200},
		"500, slash not allowed": {500, 403},
	} {
		// The IO takes all these spellings of the same object.
		for _, location := range []string{"s3://b/t", "t", "b/t"} {
			t.Run(name+", "+location, func(t *testing.T) {
				s := &s3Answers{objects: map[string]int{"t/a.parquet": tc.status, "t/a.parquet/": tc.slash}, listStatus: 200,
					listed: []string{"t/a.parquet"}, requestID: "7301A"}
				fsys, path := s.open(t), location+"/a.parquet"
				if _, err := fsys.Open(path); !isNotFoundErr(err) {
					t.Fatalf("open = %v, which is no longer taken for not found", err)
				}
				mustNotBeGone(t, s, fsys, deniedTableAt(t, fsys, location), path)
			})
		}
	}
}

// A 404 and a 403 whose listing is whole and does not have the file, also over
// two pages, prove that it is gone: the commit is blocked, the deletion done.
func TestUnlistedIsGone(t *testing.T) {
	ctx := context.Background()
	const path = "s3://b/t/a.parquet"
	for _, status := range []int{403, 404} {
		for _, fault := range []listFault{0, onSecondPage} {
			s := &s3Answers{objects: map[string]int{"t/a.parquet": status}, listStatus: 200, listed: []string{"t/a.parquet.tmp"}, fault: fault}
			fsys := s.open(t)
			_, cause := fsys.Open(path)
			if got := missingFile(ctx, deniedTable(t, fsys), []string{path}, cause); !IsNotApplicable(got) {
				t.Errorf("%d, fault %d: missingFile = %v, want an error that blocks the commit", status, fault, got)
			}
			if deleted, left, _ := deleteFiles(ctx, fsys, []string{path}, nil); deleted != 1 || left != 0 {
				t.Errorf("%d, fault %d: deleted %d, left %d; want 1, 0", status, fault, deleted, left)
			}
		}
	}
}

// gocloud gives the object of such a key another name, so a listing of the key
// would prove nothing.
func TestEscapedKeyIsNotGone(t *testing.T) {
	s := &s3Answers{listStatus: 200}
	fsys := s.open(t)
	for _, path := range []string{"s3://b/t/a../b", "s3://b/t/a\nb", "s3://b", "s3://b/"} {
		if isGone(context.Background(), fsys, path, fs.ErrNotExist) || removeFile(context.Background(), fsys, path) == nil {
			t.Errorf("%q is taken for gone", path)
		}
	}
	if len(s.deletes) != 0 {
		t.Errorf("DELETE of %q", s.deletes)
	}
}

// A 403 and a complete listing without the file block the commit for good. That
// is right only for a store whose listings have every object that was written
// before, as docs/warehouse-setup.md requires: this store answers the same as one
// that has the file but does not list it yet. Change both together.
func TestDeniedAndUnlistedFileBlocksCommitRelyingOnListingConsistency(t *testing.T) {
	ctx := context.Background()
	const path = "s3://b/t/data/a.parquet"
	fsys := (&s3Answers{objects: map[string]int{"t/data/a.parquet": 403}, listStatus: 200}).open(t)
	_, cause := fsys.Open(path)
	if !isDeniedErr(cause) {
		t.Fatalf("open = %v, want a 403", cause)
	}
	if got := missingFile(ctx, deniedTable(t, fsys), []string{path}, cause); !IsNotApplicable(got) {
		t.Errorf("missingFile = %v, want an error that blocks the commit", got)
	}
}

// missingFile names the file that is gone, and keeps an error that can pass.
func TestMissingFileDenied(t *testing.T) {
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
			got := missingFile(ctx, deniedTable(t, fsys), paths, cause)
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

// A listing whose pages go in a circle, or on forever, is given up.
func TestEndlessListingIsNotGone(t *testing.T) {
	const path = "s3://b/t/a.parquet"
	for name, tc := range map[string]struct {
		fault listFault
		pages int32
	}{"a circle": {tokenCycle, 3}, "no end": {endless, 100}} {
		t.Run(name, func(t *testing.T) {
			s := &s3Answers{objects: map[string]int{"t/a.parquet": 404}, listStatus: 200, fault: tc.fault}
			fsys := s.open(t)
			if listed, err := isListed(context.Background(), fsys, path); listed || err == nil {
				t.Errorf("isListed = %v, %v; want an error", listed, err)
			}
			if n := s.listings.Load(); n != tc.pages {
				t.Errorf("%d pages asked for, want %d", n, tc.pages)
			}
			mustNotBeGone(t, s, fsys, deniedTable(t, fsys), path)
		})
	}
}

// The credentials of a table may reach other buckets. Nothing is asked of them,
// and nothing deleted there, whatever a manifest or a listing names.
func TestOtherBucketIsLeftAlone(t *testing.T) {
	ctx := context.Background()
	nothingAsked := func(t *testing.T, s *s3Answers) {
		t.Helper()
		if len(s.foreign) != 0 || len(s.deletes) != 0 {
			t.Errorf("requests for other buckets: %q, DELETE of %q; want none", s.foreign, s.deletes)
		}
	}

	t.Run("listing proof", func(t *testing.T) {
		s := &s3Answers{listStatus: 200}
		fsys := s.open(t)
		for _, path := range []string{"s3://other/t/a.parquet", "s3a://other/t/a.parquet", "s3://bb/a", "s3://B/a"} {
			if isGone(ctx, fsys, path, fs.ErrNotExist) {
				t.Errorf("%s is taken for gone", path)
			}
			if err := removeFile(ctx, fsys, path); !errors.Is(err, blobfs.ErrUnsupportedObjectAuthority) {
				t.Errorf("removeFile(%s) = %v, want an error about the bucket", path, err)
			}
			if got := missingFile(ctx, deniedTable(t, fsys), []string{path}, fs.ErrNotExist); got != fs.ErrNotExist {
				t.Errorf("missingFile(%s) = %v, want the error as it is", path, got)
			}
		}
		nothingAsked(t, s)
		if n := s.listings.Load(); n != 0 {
			t.Errorf("%d listings, want none", n)
		}
	})

	t.Run("expiry", func(t *testing.T) {
		const manifest, list, valuable = "s3://b/t/metadata/m.avro", "s3://b/t/metadata/l.avro", "s3://other/valuable"
		f := newManifestFixture(t)
		var m, l bytes.Buffer
		mf, err := iceberg.WriteManifest(manifest, &m, 2, *iceberg.UnpartitionedSpec, f.sch, 1,
			[]iceberg.ManifestEntry{entry(iceberg.EntryStatusADDED, 1, f.dataFile(valuable, 5))})
		if err != nil {
			t.Fatal(err)
		}
		seq := int64(1)
		if err := iceberg.WriteManifestList(2, &l, 1, nil, &seq, 0, []iceberg.ManifestFile{mf}); err != nil {
			t.Fatal(err)
		}
		s := &s3Answers{listStatus: 200, bodies: map[string][]byte{"t/metadata/m.avro": m.Bytes(), "t/metadata/l.avro": l.Bytes()},
			objects: map[string]int{"t/metadata/m.avro": 200, "t/metadata/l.avro": 200}}
		fsys, paths, sizes, err := committedDeletionSet(ctx, deniedTable(t, s.open(t)),
			[]icebergtable.Snapshot{{SnapshotID: 1, SequenceNumber: 1, ManifestList: list}})
		if err != nil || !slices.Contains(paths, valuable) || len(paths) != 3 {
			t.Fatalf("deletion set = %q, %v; want 3 files with %s", paths, err, valuable)
		}
		if deleted, left, _ := deleteFiles(ctx, fsys, paths, sizes); deleted != 2 || left != 1 {
			t.Errorf("deleted %d, left %d; want 2, 1", deleted, left)
		}
		slices.Sort(s.deletes)
		if want := []string{"t/metadata/l.avro", "t/metadata/m.avro"}; !slices.Equal(s.deletes, want) {
			t.Errorf("DELETE of %q, want %q", s.deletes, want)
		}
		s.deletes = nil
		nothingAsked(t, s)
	})

	t.Run("orphan cleanup", func(t *testing.T) {
		s := &s3Answers{listStatus: 200, listed: []string{"t/a.parquet"}}
		var client *s3.Client
		if !s.open(t).(*blobfs.FileIO).As(&client) {
			t.Fatal("no S3 client")
		}
		bucket, err := s3blob.OpenBucket(ctx, client, "b", nil)
		if err != nil {
			t.Fatal(err)
		}
		// An IO that lists its bucket under the name of another one.
		fsys := blobfs.New(ctx, bucket, func(string) (blobfs.ObjectLocation, error) {
			return blobfs.NewObjectLocation("s3", "other", "t"), nil
		})
		_, err = DeleteOrphansOnTable(ctx, deniedTableAt(t, fsys, "s3://other/t"), OrphanOpts{OlderThan: time.Hour, MaxFiles: 10})
		if err == nil || !strings.Contains(err.Error(), "deleted 0 of 1 orphan files") {
			t.Errorf("orphan cleanup = %v; want an error that says 0 of 1 deleted", err)
		}
		nothingAsked(t, s)
	})
}

// The object that is listed and deleted for a path is the one that the IO uses
// for it: that of iceberg-go's extractor, and of the IO's own request.
func TestS3ObjectIsThatOfTheIO(t *testing.T) {
	ctx := context.Background()
	s := &s3Answers{}
	fsys := s.open(t)
	extract := blobfs.DefaultObjectLocationExtractor("b", s3Schemes...)
	for path, want := range map[string]string{ // "" is no object
		"s3://b/t/a.parquet":  "t/a.parquet",
		"s3a://b/t/a.parquet": "t/a.parquet",
		"s3n://b/t/a.parquet": "t/a.parquet",
		"oss://b/t/a.parquet": "t/a.parquet",
		"t/a.parquet":         "t/a.parquet",
		"b/t/a.parquet":       "t/a.parquet",
		"b/b/t":               "b/t",
		"s3://b/b/t":          "b/t",
		"bb/t":                "bb/t",
		"other/t":             "other/t",
		"b":                   "b",
		"/t/a":                "/t/a",
		"/b/t/a":              "/b/t/a",
		"b//t/a":              "/t/a",
		"s3://b//t/a":         "/t/a",
		"s3://b/t//a":         "t//a",
		"s3://b/t/":           "t/",
		"s3://b/d=a%20b/c%2F": "d=a%20b/c%2F",
		"d=a%20b/c%2F":        "d=a%20b/c%2F",
		"b/d=a b+&<é>/x?y#z":  "d=a b+&<é>/x?y#z",
		"s3://b/d=a b/x?y#z":  "d=a b/x?y#z",
		"s3://b":              "",
		"s3://b/":             "",
		"b/":                  "",
		"":                    "",
		"s3://b?x/t":          "",
		"s3:///t":             "",
		"s3://other/t":        "",
		"gs://b/t":            "",
		"S3://b/t":            "",
		"https://b/t":         "",
	} {
		_, bucket, key, err := s3Object(ctx, fsys, path)
		location, extractErr := extract(path)
		if (err != nil) != (want == "") || (extractErr != nil) != (want == "") || errors.Is(err, errNotS3) {
			t.Errorf("%q: s3Object = %v, the extractor = %v; want an error: %v", path, err, extractErr, want == "")
			continue
		}
		if want == "" {
			continue
		}
		s.deletes, s.objects = nil, map[string]int{want: 200}
		if err := fsys.Remove(path); err != nil {
			t.Errorf("%q: remove = %v", path, err)
		}
		if bucket != "b" || key != want || location.Key() != want || !slices.Equal(s.deletes, []string{want}) {
			t.Errorf("%q: s3Object = %q in %q, the extractor %q, the IO's requests %q; want %q in b", path, key, bucket, location.Key(), s.deletes, want)
		}
	}
	if len(s.foreign) != 0 {
		t.Errorf("requests for other buckets: %q", s.foreign)
	}
}

// s3Schemes are all the schemes that open an S3 IO.
func TestS3Schemes(t *testing.T) {
	t.Setenv("AWS_REGION", "local-01")
	for _, scheme := range iceio.GetRegisteredSchemes() {
		fsys, err := iceio.LoadFS(context.Background(), nil, scheme+"://b/t")
		var client *s3.Client
		blobs, ok := fsys.(*blobfs.FileIO)
		if isS3 := err == nil && ok && blobs.As(&client); isS3 != slices.Contains(s3Schemes, scheme) {
			t.Errorf("%s: an S3 IO = %v (%v), which s3Schemes does not say", scheme, isS3, err)
		}
	}
}

// The files that a compaction or a dry run wrote and no longer needs are deleted
// like the others: after a misread error the object key + "/" stays.
func TestDeleteWrittenKeepsSlashObject(t *testing.T) {
	t.Setenv("AWS_MAX_ATTEMPTS", "1")
	s := &s3Answers{objects: map[string]int{"t/a.parquet": 500, "t/a.parquet/": 200}, listStatus: 200,
		listed: []string{"t/a.parquet"}, requestID: "7301A"}
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // it also runs after a cancellation
	deleteWritten(ctx, deniedTable(t, s.open(t)), []icebergtable.CompactionGroupResult{
		{NewDataFiles: []iceberg.DataFile{newManifestFixture(t).dataFile("s3://b/t/a.parquet", 5)}}})
	if want := []string{"t/a.parquet"}; !slices.Equal(s.deletes, want) {
		t.Errorf("DELETE of %q, want %q", s.deletes, want)
	}
}

// s3Snapshot stores a snapshot in s, whose one manifest has files.
func s3Snapshot(t *testing.T, s *s3Answers, id int64, files ...string) icebergtable.Snapshot {
	t.Helper()
	f := newManifestFixture(t)
	var entries []iceberg.ManifestEntry
	for _, path := range files {
		entries = append(entries, entry(iceberg.EntryStatusADDED, id, f.dataFile(path, 5)))
	}
	var m, l bytes.Buffer
	manifest, list := fmt.Sprintf("t/metadata/m%d.avro", id), fmt.Sprintf("t/metadata/l%d.avro", id)
	mf, err := iceberg.WriteManifest("s3://b/"+manifest, &m, 2, *iceberg.UnpartitionedSpec, f.sch, id, entries)
	if err != nil {
		t.Fatal(err)
	}
	if err := iceberg.WriteManifestList(2, &l, id, nil, &id, 0, []iceberg.ManifestFile{mf}); err != nil {
		t.Fatal(err)
	}
	if s.bodies == nil {
		s.bodies, s.objects = map[string][]byte{}, map[string]int{}
	}
	s.bodies[manifest], s.bodies[list] = m.Bytes(), l.Bytes()
	s.objects[manifest], s.objects[list] = http.StatusOK, http.StatusOK
	return icebergtable.Snapshot{SnapshotID: id, SequenceNumber: id, TimestampMs: testNow, ManifestList: "s3://b/" + list,
		Summary: &icebergtable.Summary{Operation: icebergtable.OpAppend}}
}

// Two spellings of a path are one file: the expiry of one keeps the file that a
// retained snapshot has under the other. Without the name of a retained file
// nothing is deleted; an expired one without a name is only left itself.
func TestExpiryComparesObjects(t *testing.T) {
	const kept = "t/a.parquet"
	for name, tc := range map[string]struct {
		expired, retained string
		err               bool
		left              int
	}{
		"bucket/key expired":      {expired: "b/" + kept, retained: "s3://b/" + kept},
		"bare key expired":        {expired: kept, retained: "s3://b/" + kept},
		"another scheme expired":  {expired: "s3a://b/" + kept, retained: "s3://b/" + kept},
		"bucket/key retained":     {expired: "s3://b/" + kept, retained: "b/" + kept},
		"retained without a name": {expired: "s3://b/" + kept, retained: "s3://other/" + kept, err: true},
		"expired without a name":  {expired: "s3://other/" + kept, retained: "s3://b/" + kept, left: 1},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			s := &s3Answers{listStatus: 200, listed: []string{kept}}
			expired, retained := s3Snapshot(t, s, 1, tc.expired, "s3://b/t/old.parquet"), s3Snapshot(t, s, 2, tc.retained)
			s.objects[kept], s.objects["t/old.parquet"] = 200, 200
			fsys := s.open(t)
			paths, sizes, err := expireDeletionSet(ctx, fsys, []icebergtable.Snapshot{retained}, []icebergtable.Snapshot{expired})
			if (err != nil) != tc.err || tc.err && len(paths) != 0 {
				t.Fatalf("deletion set = %q, %v; want an error and no files: %v", paths, err, tc.err)
			}
			want := []string{"t/metadata/l1.avro", "t/metadata/m1.avro", "t/old.parquet"}
			if tc.err {
				want = nil
			}
			if deleted, left, _ := deleteFiles(ctx, fsys, paths, sizes); deleted != len(want) || left != tc.left {
				t.Errorf("deleted %d, left %d; want %d, %d", deleted, left, len(want), tc.left)
			}
			if slices.Sort(s.deletes); !slices.Equal(s.deletes, want) || len(s.foreign) != 0 {
				t.Errorf("DELETE of %q, want %q; requests for other buckets: %q", s.deletes, want, s.foreign)
			}
			if listed, err := isListed(ctx, fsys, "s3://b/"+kept); !listed || err != nil {
				t.Errorf("the kept file is listed = %v, %v", listed, err)
			}
		})
	}
}

// The same for an orphan cleanup, whose plan comes from a listing.
func TestOrphanCleanupComparesObjects(t *testing.T) {
	const kept = "t/a.parquet"
	for name, tc := range map[string]struct {
		referenced string
		refused    bool
	}{
		"bucket/key":     {"b/" + kept, true},
		"without a name": {"s3://other/t/b.parquet", false},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			s := &s3Answers{listStatus: 200, listed: []string{kept, "t/orphan.parquet"}}
			snap := s3Snapshot(t, s, 1, tc.referenced)
			// Not testNow: the table below is made now, and a snapshot may not
			// be a minute older than its table.
			snap.TimestampMs = time.Now().UnixMilli()
			s.objects[kept], s.objects["t/orphan.parquet"] = 200, 200
			fsys := s.open(t)
			b, err := icebergtable.MetadataBuilderFromBase(deniedTable(t, fsys).Metadata(), "s3://b/t/m.json")
			if err != nil {
				t.Fatal(err)
			}
			if err := b.AddSnapshot(&snap); err != nil {
				t.Fatal(err)
			}
			md, err := b.Build()
			if err != nil {
				t.Fatal(err)
			}
			tbl := icebergtable.New(icebergtable.Identifier{"ns", "t"}, md, "s3://b/t/m.json",
				func(context.Context) (iceio.IO, error) { return fsys, nil }, nil)
			res, err := DeleteOrphansOnTable(ctx, tbl, OrphanOpts{OlderThan: time.Hour, MaxFiles: 10})
			if err == nil || errors.Is(err, ErrRefused) != tc.refused {
				t.Errorf("orphan cleanup = %+v, %v; want an error, refused = %v", res, err, tc.refused)
			}
			if len(s.deletes) != 0 || len(s.foreign) != 0 {
				t.Errorf("DELETE of %q, requests for other buckets: %q; want none", s.deletes, s.foreign)
			}
			if listed, err := isListed(ctx, fsys, "s3://b/"+kept); !listed || err != nil {
				t.Errorf("the kept file is listed = %v, %v", listed, err)
			}
		})
	}
}

// A key that S3 resolved is not reduced again: "t/http://host/t/a" and "t/a"
// are two objects.
func TestOrphanNamesKeepS3Keys(t *testing.T) {
	s := &s3Answers{listStatus: 200}
	nameOf := orphanNames(context.Background(), s.open(t))
	odd, err := nameOf("s3://b/t/http://host/t/a")
	if err != nil {
		t.Fatal(err)
	}
	plain, err := nameOf("s3://b/t/a")
	if err != nil {
		t.Fatal(err)
	}
	if odd != "t/http://host/t/a" || plain != "t/a" {
		t.Errorf("names = %q, %q", odd, plain)
	}
	if err := liveFileGuard([]string{plain}, map[string]struct{}{odd: {}}); err != nil {
		t.Errorf("guard = %v, want nil: they are two objects", err)
	}
}

// tableCatalog has only the table tbl.
type tableCatalog struct {
	catalog.Catalog
	tbl *icebergtable.Table
}

func (c tableCatalog) LoadTable(context.Context, icebergtable.Identifier) (*icebergtable.Table, error) {
	return c.tbl, nil
}

// A files.json that is there but cannot be read fails the commit, also when its
// error is misread as "not found". One that is gone means that there is nothing
// to commit.
func TestCommitTableMisreadManifest(t *testing.T) {
	t.Setenv("AWS_MAX_ATTEMPTS", "1")
	ctx := context.Background()
	const path = "s3://b/t/files.json"
	for name, tc := range map[string]struct {
		s    *s3Answers
		gone bool
	}{
		"500, id has 301": {&s3Answers{objects: map[string]int{"t/files.json": 500}, listStatus: 200, listed: []string{"t/files.json"}, requestID: "7301A"}, false},
		"404, not listed": {&s3Answers{listStatus: 200}, true},
	} {
		t.Run(name, func(t *testing.T) {
			fsys := tc.s.open(t)
			if _, err := fsys.Open(path); !isNotFoundErr(err) {
				t.Fatalf("open = %v, which is not taken for not found", err)
			}
			tbl := deniedTable(t, fsys)
			if _, err := readManifestFromTableFS(ctx, tbl, path); err == nil || errors.Is(err, ErrManifestMissing) != tc.gone {
				t.Errorf("read = %v, want ErrManifestMissing = %v", err, tc.gone)
			}
			res, err := CommitTable(ctx, tableCatalog{tbl: tbl}, tbl.Identifier(), path, WriteModeAppend, nil)
			if (err == nil) != tc.gone || (res != nil) != tc.gone {
				t.Errorf("CommitTable = %+v, %v; want success without files = %v", res, err, tc.gone)
			}
		})
	}
}
