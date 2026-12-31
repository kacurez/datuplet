package datagateway

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datuplet/datuplet/pkg/commitproto"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
)

// componentState is the component's state in this session: what begin answered,
// with what SetState changed. The session's Commit puts it into the intent, so
// it is stored together with the outputs and the checkpoints. A preview never
// prepares, so what it sets is not stored.
type componentState struct {
	values  map[string]json.RawMessage // nil until first used
	changed bool
	refused map[string]error // by key: a SetState that Commit must not pass over
}

// GetState returns the state as a JSON object, {} when there is none. A full
// refresh starts from no state.
func (s *ServerV2) GetState(context.Context, *pb.GetStateRequest) (*pb.GetStateResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	values, err := s.stateValues()
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(values)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "component state: %v", err)
	}
	return &pb.GetStateResponse{State: raw}, nil
}

// SetState sets one key of the state; the latest set wins. A refused set also
// fails the Commit, unless the key is set successfully afterwards: a component
// that ignored the error would commit its rows without its state.
func (s *ServerV2) SetState(_ context.Context, req *pb.SetStateRequest) (*pb.SetStateResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.openRefusal(); err != nil {
		return nil, err
	}
	if err := s.setState(req.Key, req.Value); err != nil {
		if s.state.refused == nil {
			s.state.refused = map[string]error{}
		}
		s.state.refused[req.Key] = err
		return nil, err
	}
	delete(s.state.refused, req.Key)
	return &pb.SetStateResponse{}, nil
}

// setState does the work of SetState. The caller holds s.mu.
func (s *ServerV2) setState(key string, value []byte) error {
	if defaulted := s.config.defaultedModeOutputs(); len(defaulted) > 0 {
		return status.Errorf(codes.FailedPrecondition,
			"the component keeps state, so every output needs an explicit write.mode, because the default replace would wipe what earlier runs wrote: set write: {mode: append} (or another mode) on %s",
			strings.Join(defaulted, ", "))
	}
	if key == "" {
		return status.Error(codes.InvalidArgument, "state: a key is required")
	}
	if !json.Valid(value) {
		return status.Errorf(codes.InvalidArgument, "state %q: the value is not JSON", key)
	}
	current, err := s.stateValues()
	if err != nil {
		return err
	}
	next := maps.Clone(current)
	next[key] = value
	raw, err := json.Marshal(next)
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "state %q: %v", key, err)
	}
	// The limit of MaxStateBytes and the nesting limit of the protocol.
	if err := (&commitproto.Intent{State: raw}).Validate(); err != nil {
		return status.Errorf(codes.FailedPrecondition, "%v", err)
	}
	s.state.values, s.state.changed = next, true
	return nil
}

// stateValues loads the state on first use. The caller holds s.mu.
func (s *ServerV2) stateValues() (map[string]json.RawMessage, error) {
	if s.state.values != nil {
		return s.state.values, nil
	}
	values := map[string]json.RawMessage{}
	if b := s.begun; b != nil && !b.FullRefresh && len(b.State) > 0 {
		if err := json.Unmarshal(b.State, &values); err != nil {
			return nil, status.Errorf(codes.Internal, "component state: %v", err)
		}
	}
	s.state.values = values
	return values, nil
}

// intentState returns the state the commit stores, empty to keep the stored one.
// The caller holds s.mu.
func (s *ServerV2) intentState() (json.RawMessage, error) {
	for _, key := range slices.Sorted(maps.Keys(s.state.refused)) {
		return nil, status.Errorf(codes.FailedPrecondition, "nothing was committed: SetState was refused: %s", status.Convert(s.state.refused[key]).Message())
	}
	if !s.state.changed {
		return nil, nil
	}
	raw, err := json.Marshal(s.state.values)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "component state: %v", err)
	}
	return raw, nil
}

// defaultedModeOutputs names the output entries that leave write.mode to the
// default.
func (c *Config) defaultedModeOutputs() []string {
	var names []string
	for i := range c.Outputs {
		if out := &c.Outputs[i]; !out.ModeExplicit() {
			bucket, table := out.BucketAndTable()
			name := bucket
			if !out.IsBucket() {
				name += "." + table
			}
			names = append(names, name)
		}
	}
	return names
}
