package main

import (
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A retry of a run that already committed exits 0 without doing the work again.
// The gateway is cmd/mock-datagateway, which follows the commit protocol.
func TestAlreadyCommitted(t *testing.T) {
	if os.Getenv("DATUPLET_TEST_MAIN") != "" {
		main()
		return
	}
	dir := t.TempDir()
	mock := filepath.Join(dir, "mock-datagateway")
	build := exec.Command("go", "build", "-o", mock, "./cmd/mock-datagateway")
	build.Dir = "../.."
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build the mock gateway: %v\n%s", err, out)
	}
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `[{"id": 1}]`)
	}))
	defer api.Close()
	config := fmt.Sprintf(`{"url": %q, "table_name": "t"}`, api.URL)
	configPath := filepath.Join(dir, "config.json")
	if err := os.WriteFile(configPath, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	addrs := [2]string{}
	for i := range addrs {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addrs[i] = lis.Addr().String()
		lis.Close()
	}
	gateway := exec.Command(mock, "-config", configPath, "-grpc-addr", addrs[0], "-http-addr", addrs[1])
	log := &strings.Builder{}
	gateway.Stderr = log
	if err := gateway.Start(); err != nil {
		t.Fatal(err)
	}
	stop := func() {
		gateway.Process.Kill() //nolint:errcheck
		gateway.Wait()         //nolint:errcheck
	}
	defer stop()
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if conn, err := net.Dial("tcp", addrs[1]); err == nil {
			conn.Close()
			break
		} else if time.Now().After(deadline) {
			t.Fatal(err)
		}
	}

	for attempt := 1; attempt <= 2; attempt++ {
		cmd := exec.Command(os.Args[0], "-test.run=^TestAlreadyCommitted$")
		cmd.Env = append(os.Environ(), "DATUPLET_TEST_MAIN=1", "DATUPLET_GATEWAY_ADDR="+addrs[0])
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("attempt %d: %v\n%s", attempt, err, out)
		}
		if got := strings.Contains(string(out), "DUPLET_STATUS_MESSAGE:already committed"); got != (attempt == 2) {
			t.Errorf("attempt %d: %s", attempt, out)
		}
	}
	stop()
	if n := strings.Count(log.String(), "OpenWriter"); n != 1 {
		t.Errorf("%d writers opened, want 1\n%s", n, log)
	}
}
