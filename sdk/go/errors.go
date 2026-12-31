package sdk

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// IsUserError reports whether err wraps a gateway rejection that the user has
// to fix (InvalidArgument, PermissionDenied or FailedPrecondition), such as
// an OpenReader or OpenWriter refused for the declared tables or column types.
// Exit with ExitUserError for it, and with ExitAppError otherwise.
func IsUserError(err error) bool {
	switch status.Code(err) {
	case codes.InvalidArgument, codes.PermissionDenied, codes.FailedPrecondition:
		return true
	}
	return false
}
