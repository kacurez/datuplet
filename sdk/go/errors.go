package sdk

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ErrAlreadyCommitted is wrapped by the error of New when an earlier attempt of
// this run already committed the component. The gateway refuses to read and write
// then. See ExitStartError.
var ErrAlreadyCommitted = errors.New("already committed")

// refusedChunk is an answer other than 200 of the HTTP write endpoint.
type refusedChunk struct {
	status int
	text   string // the status line's
	body   []byte
}

func (e *refusedChunk) Error() string { return fmt.Sprintf("%s - %s", e.text, e.body) }

// GRPCStatus gives a chunk refused with HTTP 400 the status that the gRPC
// endpoint refuses it with. READ_ERROR is an upload that was cut off, and a
// body without a code is not the gateway's answer: neither is about the data.
func (e *refusedChunk) GRPCStatus() *status.Status {
	var answer struct {
		Code string `json:"code"`
	}
	json.Unmarshal(e.body, &answer) //nolint:errcheck // no code then
	code := codes.Unknown
	switch {
	case e.status != http.StatusBadRequest || answer.Code == "" || answer.Code == "READ_ERROR":
	case answer.Code == "FAILED_PRECONDITION":
		code = codes.FailedPrecondition
	default:
		code = codes.InvalidArgument
	}
	return status.New(code, e.Error())
}

// IsUserError reports whether err wraps a gateway rejection that the user has
// to fix (InvalidArgument, PermissionDenied or FailedPrecondition), such as
// an OpenReader or OpenWriter refused for the declared tables or column types,
// or a chunk whose columns, types or values the table does not take.
// Exit with ExitUserError for it, and with ExitAppError otherwise.
func IsUserError(err error) bool {
	switch status.Code(err) {
	case codes.InvalidArgument, codes.PermissionDenied, codes.FailedPrecondition:
		return true
	}
	return false
}
