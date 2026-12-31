package main

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/commitproto/memproto"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
)

// The component state of the mock: what the in-memory protocol stores, kept
// between processes in -state-file.

func (g *mockGateway) GetState(context.Context, *pb.GetStateRequest) (*pb.GetStateResponse, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	raw, err := json.Marshal(g.state)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &pb.GetStateResponse{State: raw}, nil
}

// SetState, as in the real gateway, also fails the Commit when it is refused.
func (g *mockGateway) SetState(_ context.Context, req *pb.SetStateRequest) (*pb.SetStateResponse, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.setState(req.Key, req.Value); err != nil {
		if g.stateRefused == nil {
			g.stateRefused = err
		}
		return nil, err
	}
	return &pb.SetStateResponse{}, nil
}

// setState does the work of SetState. The caller holds g.mu.
func (g *mockGateway) setState(key string, value []byte) error {
	if len(g.defaultedModes()) > 0 {
		return status.Error(codes.FailedPrecondition, "the component keeps state, so every output needs an explicit write.mode: run the mock with -write-mode append")
	}
	next, err := commitproto.WithStateKey(g.state, key, value)
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	g.state, g.stateChanged = next, true
	return nil
}

// defaultedModes names the outputs when the write mode was not chosen.
func (g *mockGateway) defaultedModes() []string {
	if !g.modeDefaulted {
		return nil
	}
	return []string{g.bucket}
}

// intentState is the state of the next commit, nil to keep the stored one.
// The caller holds g.mu.
func (g *mockGateway) intentState() (json.RawMessage, error) {
	if err := g.stateRefused; err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "nothing was committed: SetState was refused: %s", status.Convert(err).Message())
	}
	if !g.stateChanged {
		return nil, nil
	}
	raw, err := json.Marshal(g.state)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "component state: %v", err)
	}
	return raw, nil
}

const mockComponent = "http-json-extractor"

// loadStateFile puts the state of an earlier process into the store. A missing
// file is the first run.
func loadStateFile(store *memproto.Store, path string) error {
	if path == "" {
		return nil
	}
	raw, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := (&commitproto.Intent{State: raw}).Validate(); err != nil {
		return err
	}
	store.SetState(mockComponent, raw)
	return nil
}
