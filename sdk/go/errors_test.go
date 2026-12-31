package sdk

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestIsUserError(t *testing.T) {
	for code, want := range map[codes.Code]bool{
		codes.InvalidArgument: true, codes.PermissionDenied: true, codes.FailedPrecondition: true,
		codes.Internal: false, codes.Unavailable: false, codes.Unknown: false,
	} {
		// Wrapped as OpenReader/OpenWriter and then a component wrap it.
		err := fmt.Errorf("register input: %w", fmt.Errorf("failed to open reader: %w", status.Error(code, "x")))
		if got := IsUserError(err); got != want {
			t.Errorf("IsUserError(%s) = %v, want %v", code, got, want)
		}
	}
	if IsUserError(nil) || IsUserError(errors.New("x")) {
		t.Error("an error without a gRPC status is a user error")
	}
}

// A chunk the gateway refuses with HTTP 400 is a user error, as it is with the
// matching gRPC status; an upload that was cut off is not.
func TestHTTPWriteUserError(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		want   bool
	}{
		{http.StatusBadRequest, `{"error":"column \"id\": want int64","code":"INVALID_ARGUMENT"}`, true},
		{http.StatusBadRequest, `{"error":"layout","code":"FAILED_PRECONDITION"}`, true},
		{http.StatusBadRequest, "bad", false},
		{http.StatusBadRequest, `{"error":"x"}`, false},
		{http.StatusBadRequest, `{"error":"failed to read body","code":"READ_ERROR"}`, false},
		{http.StatusInternalServerError, `{"error":"x","code":"PROCESS_ERROR"}`, false},
		{http.StatusNotFound, `{"error":"x","code":"WRITER_NOT_FOUND"}`, false},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(tc.status)
			fmt.Fprint(w, tc.body)
		}))
		_, err := newTestWriter(srv, 0).WriteChunk(context.Background(), []byte("x"))
		srv.Close()
		if got := IsUserError(fmt.Errorf("table t: %w", err)); err == nil || got != tc.want {
			t.Errorf("IsUserError(%v) = %v, want %v", err, got, tc.want)
		}
		if !strings.Contains(fmt.Sprint(err), tc.body) {
			t.Errorf("error %v does not have the answer %s", err, tc.body)
		}
	}
}

// An answer cut off before its end is a transport failure, not the user's.
func TestTruncatedRefusalIsNotUserError(t *testing.T) {
	for _, body := range []string{`{"error":"x","co`, `{"error":"x","code":"INVALID_ARGUMENT"}`} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", "1000")
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprint(w, body)
		}))
		_, err := newTestWriter(srv, 0).WriteChunk(context.Background(), []byte("x"))
		srv.Close()
		if !errors.Is(err, io.ErrUnexpectedEOF) || IsUserError(err) {
			t.Errorf("%s: error %v, user error %v", body, err, IsUserError(err))
		}
	}
}
