package authz_test

import (
	"bytes"
	"context"
	"errors"
	"log"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/datuplet/datuplet/pkg/pipelineapi/authz"
	"github.com/datuplet/datuplet/pkg/pipelineapi/authz/authztest"
)

func TestDeferred_FailsClosedUntilConnected(t *testing.T) {
	ctx := context.Background()
	d := authz.NewDeferred()
	obj := authz.ProjectObject("p")
	calls := map[string]func() error{
		"Check": func() error {
			ok, err := d.Check(ctx, "u", "r", obj)
			if ok {
				t.Error("Check allowed")
			}
			return err
		},
		"BatchCheck": func() error {
			ok, errs := d.BatchCheck(ctx, []authz.CheckQuery{{Object: obj}})
			if len(ok) != 1 || ok[0] || len(errs) != 1 {
				t.Fatalf("BatchCheck = %v, %v", ok, errs)
			}
			return errs[0]
		},
		"ListObjects":   func() error { _, err := d.ListObjects(ctx, "u", "r", "project"); return err },
		"WriteTuples":   func() error { return d.WriteTuples(ctx, nil) },
		"DeleteTuples":  func() error { return d.DeleteTuples(ctx, nil) },
		"SweepSubject":  func() error { _, err := d.SweepSubject(ctx, "u"); return err },
		"ServerObject":  func() error { _, err := d.ServerObject(ctx); return err },
		"IsServerAdmin": func() error { _, err := d.IsServerAdmin(ctx, "u"); return err },
	}
	for name, call := range calls {
		if err := call(); !errors.Is(err, authz.ErrAuthzNotReady) || !errors.Is(err, authz.ErrAuthzUnavailable) {
			t.Errorf("%s: err = %v, want ErrAuthzNotReady wrapping ErrAuthzUnavailable", name, err)
		}
	}
}

func TestDeferred_RunRetriesUntilPinned(t *testing.T) {
	var logs bytes.Buffer
	log.SetOutput(&logs)
	defer log.SetOutput(os.Stderr)

	fga := authztest.NewOpenFGA(t)
	d := authz.NewDeferred()
	attempts := 0
	d.Run(context.Background(), func(ctx context.Context) (*authz.OpenFGAAuthorizer, error) {
		attempts++
		if attempts == 4 {
			fga.Pinned.Store(true)
		}
		return authz.Connect(ctx, fga.URL, "", authztest.StoreName, authztest.ModelVersion, time.Second)
	}, time.Millisecond, 2*time.Millisecond)

	select {
	case <-d.Ready():
	default:
		t.Fatal("not ready after Run returned")
	}
	if attempts != 4 {
		t.Errorf("attempts = %d, want 4", attempts)
	}
	if ok, err := d.Check(context.Background(), "user:a", authz.RelationSelect, authz.ProjectObject("p")); ok || err != nil {
		t.Errorf("Check = %v, %v, want a plain denial", ok, err)
	}
	if n := strings.Count(logs.String(), "not ready, retrying"); n != 1 {
		t.Errorf("an unchanged reason was logged %d times, want 1:\n%s", n, logs.String())
	}
	if n := strings.Count(logs.String(), "authz: ready"); n != 1 {
		t.Errorf("ready logged %d times, want 1", n)
	}
}

func TestDeferred_RunStopsOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	d := authz.NewDeferred()
	done := make(chan struct{})
	go func() {
		defer close(done)
		d.Run(ctx, func(context.Context) (*authz.OpenFGAAuthorizer, error) {
			return nil, errors.New("down")
		}, time.Hour, time.Hour)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop")
	}
	select {
	case <-d.Ready():
		t.Fatal("ready without a connection")
	default:
	}
}
