package framework

import (
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A scenario that reads tables needs a query target, one that checks only how
// the run ended does not.
func TestReadsData(t *testing.T) {
	for typ, want := range map[string]bool{
		"exit_code": false, "failure_type": false,
		"table_exists": true, "browse_table_succeeds": true, "row_count": true, "schema": true,
	} {
		if got := readsData([]Assertion{{Type: "exit_code"}, {Type: typ}}); got != want {
			t.Errorf("readsData(exit_code, %s) = %v, want %v", typ, got, want)
		}
	}
}

// An object store that cannot be reached is an error that says so, not an empty
// target.
func TestReachStore(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	stop, err := reachStore(addr, "ns", time.Second)
	if err != nil {
		t.Fatalf("a listening store: %v", err)
	}
	stop()
	l.Close()

	bin := t.TempDir()
	t.Setenv("PATH", bin)
	if _, err := reachStore(addr, "ns", time.Second); err == nil || !strings.Contains(err.Error(), "port-forward") {
		t.Errorf("without kubectl: %v, want an error that names the port-forward", err)
	}
	if err := os.WriteFile(filepath.Join(bin, "kubectl"), []byte("#!/bin/sh\necho no such service >&2\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	_, err = reachStore(addr, "ns", time.Second)
	if err == nil {
		t.Fatal("no error when the port-forward fails")
	}
	for _, want := range []string{addr, "port-forward", "svc/datuplet-dev-object-store", "no such service"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %q", err, want)
		}
	}
}
