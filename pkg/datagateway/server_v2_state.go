package datagateway

import (
	"context"
	"encoding/json"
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
	refused error // the first refused SetState, which Commit must not pass over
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
// fails the Commit: a component that ignored the error would commit its rows
// without its state.
func (s *ServerV2) SetState(_ context.Context, req *pb.SetStateRequest) (*pb.SetStateResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.openRefusal(); err != nil {
		return nil, err
	}
	if err := s.setState(req.Key, req.Value); err != nil {
		if s.state.refused == nil {
			s.state.refused = err
		}
		return nil, err
	}
	return &pb.SetStateResponse{}, nil
}

// setState does the work of SetState. The caller holds s.mu.
func (s *ServerV2) setState(key string, value []byte) error {
	if defaulted := s.config.defaultedModeOutputs(); len(defaulted) > 0 {
		return status.Errorf(codes.FailedPrecondition,
			"the component keeps state, so every output needs an explicit write.mode, because the default replace would wipe what earlier runs wrote: set write: {mode: append} (or another mode) on %s",
			strings.Join(defaulted, ", "))
	}
	current, err := s.stateValues()
	if err != nil {
		return err
	}
	next, err := commitproto.WithStateKey(current, key, value)
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	s.state.values, s.state.changed = next, true
	return nil
}

// refreshesState reports whether the run is a full refresh and the component had
// state: its append outputs were built from that state, which it now ignores.
func (s *ServerV2) refreshesState() bool {
	b := s.begun
	if b == nil || !b.FullRefresh {
		return false
	}
	var stored map[string]json.RawMessage
	return json.Unmarshal(b.State, &stored) == nil && len(stored) > 0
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
// Call it after commitIncrements: when a full refresh replaces an output, the
// old state no longer describes it and goes, even if the component set none. The
// caller holds s.mu.
func (s *ServerV2) intentState() (json.RawMessage, error) {
	if err := s.state.refused; err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "nothing was committed: SetState was refused: %s", status.Convert(err).Message())
	}
	replaced := func(t *outputTable) bool { return t.rebuilt }
	if !s.state.changed && !(s.refreshesState() && slices.ContainsFunc(s.outputs, replaced)) {
		return nil, nil
	}
	values, err := s.stateValues()
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(values)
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
