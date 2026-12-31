package sdk

import (
	"errors"
	"fmt"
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
