package main

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"maps"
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

func (g *mockGateway) SetState(_ context.Context, req *pb.SetStateRequest) (*pb.SetStateResponse, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.defaultedModes()) > 0 {
		return nil, status.Error(codes.FailedPrecondition, "the component keeps state, so every output needs an explicit write.mode: run the mock with -write-mode append")
	}
	if req.Key == "" || !json.Valid(req.Value) {
		return nil, status.Error(codes.InvalidArgument, "state: a key and a JSON value are required")
	}
	next := maps.Clone(g.state)
	next[req.Key] = req.Value
	raw, err := json.Marshal(next)
	if err == nil {
		err = (&commitproto.Intent{State: raw}).Validate()
	}
	if err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	g.state, g.stateChanged = next, true
	return &pb.SetStateResponse{}, nil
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
	if !g.stateChanged {
		return nil, nil
	}
	return json.Marshal(g.state)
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
