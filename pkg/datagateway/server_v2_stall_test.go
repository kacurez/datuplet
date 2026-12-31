package datagateway

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
)

// stalledReader serves a gateway whose raw.orders is one chunk larger than what
// the connection buffers. cancel sets the cancel annotation.
func stalledReader(t *testing.T, grpcWait, httpWait time.Duration) (h *gateHarness, rs *readerState, id string, cancel func()) {
	t.Helper()
	h = newGateHarness(t)
	annotations := filepath.Join(t.TempDir(), "annotations")
	s, p := newWriteTestServer(t, &Config{HTTPAddr: h.httpAddr, PodAnnotationsPath: annotations, CancelPollInterval: 5 * time.Millisecond})
	s.grpcStopWait, s.httpStopWait = grpcWait, httpWait
	sch, rows := idNameBatch(t, s.allocator, 1, 1)
	rows.Release()
	p.setTableParts("raw", "orders", sch, rawFakePart(bytes.Repeat([]byte{1}, 64<<20), 2))
	h.gate.Ready(s)
	resp, err := s.OpenReader(context.Background(), &pb.OpenReaderRequest{Bucket: "raw", Table: "orders", OutputFormat: pb.DataFormat_FORMAT_PARQUET})
	if err != nil {
		t.Fatal(err)
	}
	rs, _ = s.lookupReader(resp.ReaderId)
	return h, rs, resp.ReaderId, func() {
		if err := os.WriteFile(annotations, []byte("datuplet.io/cancel=\"true\"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// stallHTTP requests a chunk and receives only the start of the response.
func stallHTTP(t *testing.T, h *gateHarness, id string) {
	t.Helper()
	conn, err := net.Dial("tcp", h.httpAddr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	fmt.Fprintf(conn, "GET /data/read/%s HTTP/1.1\r\nHost: gateway\r\n\r\n", id)
	if line, err := bufio.NewReaderSize(conn, 16).ReadString('\n'); err != nil {
		t.Fatalf("%q, %v", line, err)
	}
}

// stopped checks that both servers ended, and the delivery with them.
func stopped(t *testing.T, h *gateHarness, rs *readerState) {
	t.Helper()
	deadline := time.After(20 * time.Second)
	for range 2 {
		select {
		case err := <-h.served:
			if err != nil {
				t.Errorf("serve after cancel: %v", err)
			}
		case <-deadline:
			t.Fatal("servers still running after the cancel annotation")
		}
	}
	select {
	case rs.serving <- struct{}{}:
	case <-deadline:
		t.Fatal("the delivery is still in progress")
	}
	if rs.acked {
		t.Error("the acknowledgement was recorded")
	}
}

// A client that stopped receiving a chunk and acknowledges the read does not
// keep a cancelled gateway from ending.
func TestCancelWhileDeliveryStalled(t *testing.T) {
	t.Run("ack waits", func(t *testing.T) {
		// The gRPC server must not need to be forced.
		h, rs, id, cancel := stalledReader(t, time.Minute, 50*time.Millisecond)
		waiting := make(chan struct{})
		rs.waiting = func() { close(waiting) }
		stallHTTP(t, h, id)
		acked := make(chan error, 1)
		go func() {
			_, err := h.client.AckReader(context.Background(), &pb.AckReaderRequest{ReaderId: id, Rows: 2})
			acked <- err
		}()
		<-waiting
		cancel()
		select {
		case err := <-acked:
			if status.Code(err) != codes.Canceled {
				t.Errorf("ack = %v, want Canceled", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("the acknowledgement still waits")
		}
		stopped(t, h, rs)
	})
	t.Run("gRPC stream", func(t *testing.T) {
		h, rs, id, cancel := stalledReader(t, 50*time.Millisecond, 50*time.Millisecond)
		stream, err := h.client.ReadChunk(context.Background(), &pb.ReadChunkRequest{ReaderId: id})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := stream.Header(); err != nil { // the chunk is being sent
			t.Fatal(err)
		}
		cancel()
		stopped(t, h, rs)
	})
}

// An acknowledgement that waits for a delivery ends with its call and with the
// reader, and is not recorded.
func TestAckReaderWaitEnds(t *testing.T) {
	for name, want := range map[string]codes.Code{"call cancelled": codes.Canceled, "reader closed": codes.NotFound} {
		t.Run(name, func(t *testing.T) {
			s, _, _ := newReadTestServer(t, 0, memory.NewGoAllocator())
			resp, err := s.OpenReader(context.Background(), &pb.OpenReaderRequest{Bucket: "raw", Table: "orders", OutputFormat: pb.DataFormat_FORMAT_CSV})
			if err != nil {
				t.Fatal(err)
			}
			drainHTTP(t, s, resp.ReaderId)
			rs, _ := s.lookupReader(resp.ReaderId)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			rs.waiting = func() {
				if want == codes.Canceled {
					cancel()
				} else if _, err := s.CloseReader(context.Background(), &pb.CloseReaderRequest{ReaderId: resp.ReaderId}); err != nil {
					t.Error(err)
				}
			}
			ack := func() {
				t.Helper()
				if _, err := s.AckReader(ctx, &pb.AckReaderRequest{ReaderId: resp.ReaderId, Rows: 6}); status.Code(err) != want {
					t.Errorf("ack = %v, want %s", err, want)
				}
			}
			rs.serving <- struct{}{} // a delivery that does not end
			ack()
			rs.unlockServe()
			ack() // without a delivery to wait for
			if rs.acked {
				t.Error("the acknowledgement was recorded")
			}
		})
	}
}
