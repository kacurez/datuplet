package sdk

import (
	"context"
	"encoding/json"
	"fmt"

	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
)

// State returns the component's state: what the last committed run stored, with
// what SetState changed since. It is empty on the first run and in a full
// refresh.
func (c *Client) State(ctx context.Context) (map[string]json.RawMessage, error) {
	resp, err := c.client.GetState(ctx, &pb.GetStateRequest{})
	if err != nil {
		return nil, fmt.Errorf("get state: %w", err)
	}
	state := map[string]json.RawMessage{}
	if len(resp.State) > 0 {
		if err := json.Unmarshal(resp.State, &state); err != nil {
			return nil, fmt.Errorf("get state: %w", err)
		}
	}
	return state, nil
}

// SetState stores value, as JSON, under key; the latest set of a key wins. Call
// it before Commit: the state is stored only together with what Commit commits,
// so a run that fails keeps the state it started with. A preview stores nothing.
//
// The whole state is limited to 64 KiB, and every output of the component needs
// an explicit write.mode; a refusal is a user error (IsUserError) and also fails
// the Commit.
func (c *Client) SetState(ctx context.Context, key string, value any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("set state %q: %w", key, err)
	}
	if _, err := c.client.SetState(ctx, &pb.SetStateRequest{Key: key, Value: raw}); err != nil {
		return fmt.Errorf("set state %q: %w", key, err)
	}
	return nil
}
