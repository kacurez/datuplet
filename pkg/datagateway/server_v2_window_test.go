package datagateway

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

func windowInput(ref, alias string) iospec.Input {
	return iospec.Input{Table: ref, Alias: alias, Read: &iospec.Read{Mode: iospec.ReadModeWindow, Column: "ts", Last: "7d"}}
}

func TestOpenReaderPassesWindow(t *testing.T) {
	s, p := newWriteTestServer(t, &Config{
		RunTime: time.Date(2026, 1, 10, 15, 4, 5, 0, time.UTC),
		Inputs:  []iospec.Input{windowInput("raw.orders", "recent"), {Table: "raw.orders", Alias: "every"}, {Bucket: "raw"}},
	})
	sch, rec := fakeTestBatch(t, 1)
	defer rec.Release()
	p.setTable("raw", "orders", sch, rec)
	p.setTable("raw", "other", sch, rec)

	window := &ReadWindow{Column: "ts", From: time.Date(2026, 1, 3, 0, 0, 0, 0, time.UTC)}
	for i, tc := range []struct {
		name string
		want *ReadWindow
	}{{"recent", window}, {"every", nil}, {"other", nil}} {
		if _, err := s.OpenReader(context.Background(), &pb.OpenReaderRequest{Table: tc.name, OutputFormat: pb.DataFormat_FORMAT_PARQUET}); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if got := p.readerSpecs[i].Window; !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: window = %+v, want %+v", tc.name, got, tc.want)
		}
	}

	p.failOpenReader(fmt.Errorf("plane: %w: column \"ts\" has type long", ErrInvalidWindow))
	_, err := s.OpenReader(context.Background(), &pb.OpenReaderRequest{Table: "recent"})
	if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), `table raw.orders: plane: invalid read window: column "ts" has type long`) {
		t.Errorf("err = %v, want InvalidArgument", err)
	}
}

func TestWindowNeedsRunTime(t *testing.T) {
	cfg := &Config{RunID: "r", Inputs: []iospec.Input{windowInput("raw.orders", "")}, LocalDataDir: t.TempDir()}
	if _, err := NewServerV2(cfg, fakeFactory(newFakeDataPlane())); err == nil || !strings.Contains(err.Error(), "run_time_ms") {
		t.Fatalf("NewServerV2 err = %v, want one naming run_time_ms", err)
	}
}

func TestWindowCondition(t *testing.T) {
	sch := arrow.NewSchema([]arrow.Field{
		{Name: "d", Type: arrow.FixedWidthTypes.Date32},
		{Name: "ts", Type: arrow.FixedWidthTypes.Timestamp_us},
	}, nil)
	from := time.Date(2026, 1, 3, 1, 30, 0, 0, time.FixedZone("", 2*3600))
	for column, want := range map[string]string{"d": "d >= 2026-01-02", "ts": "ts >= 2026-01-02T23:30:00Z"} {
		if got := windowCondition(&ReadWindow{Column: column, From: from}, sch); got != want {
			t.Errorf("windowCondition = %q, want %q", got, want)
		}
	}
}
