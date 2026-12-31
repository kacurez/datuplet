package goplane

import (
	"context"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"

	"github.com/datuplet/datuplet/pkg/datagateway"
)

// Run one case per process, so that peak RSS is that case's:
//
//	go test ./pkg/datagateway/goplane/ -run '^$' -bench 'ClusterBy/clustered$' -benchtime 1x
const (
	benchRows      = 2_000_000
	benchBatchRows = 10_000
)

var benchArrow = arrow.NewSchema([]arrow.Field{
	{Name: "key", Type: arrow.PrimitiveTypes.Int64},
	{Name: "s", Type: arrow.BinaryTypes.String},
	{Name: "ts", Type: arrow.FixedWidthTypes.Timestamp_us},
	{Name: "part", Type: arrow.PrimitiveTypes.Int64},
}, nil)

var benchIceberg = iceberg.NewSchema(0,
	iceberg.NestedField{ID: 1, Name: "key", Type: iceberg.PrimitiveTypes.Int64},
	iceberg.NestedField{ID: 2, Name: "s", Type: iceberg.PrimitiveTypes.String},
	iceberg.NestedField{ID: 3, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTz},
	iceberg.NestedField{ID: 4, Name: "part", Type: iceberg.PrimitiveTypes.Int64},
)

// benchBatch is batch n: random keys, 20-byte random strings, increasing
// timestamps and 8 partition values in random order.
func benchBatch(n int) arrow.RecordBatch {
	const letters = "abcdefghijklmnopqrstuvwxyz"
	rng := rand.New(rand.NewSource(int64(n)))
	b := array.NewRecordBuilder(memory.DefaultAllocator, benchArrow)
	defer b.Release()
	s := make([]byte, 20)
	for i := range benchBatchRows {
		for j := range s {
			s[j] = letters[rng.Intn(len(letters))]
		}
		b.Field(0).(*array.Int64Builder).Append(rng.Int63())
		b.Field(1).(*array.StringBuilder).Append(string(s))
		b.Field(2).(*array.TimestampBuilder).Append(arrow.Timestamp(1_700_000_000_000_000 + int64(n*benchBatchRows+i)*1000))
		b.Field(3).(*array.Int64Builder).Append(rng.Int63n(8))
	}
	return b.NewRecordBatch()
}

// BenchmarkClusterBy writes benchRows rows to local files with the writer's
// defaults. Batches are built as they are written, so that the input is not all
// in memory; the time includes building them, which "generate" measures alone.
func BenchmarkClusterBy(b *testing.B) {
	b.Run("generate", func(b *testing.B) {
		for b.Loop() {
			for n := range benchRows / benchBatchRows {
				benchBatch(n).Release()
			}
		}
		b.ReportMetric(peakRSSMiB(), "peak-RSS-MiB")
	})
	spec, err := iceberg.NewPartitionSpecOpts(iceberg.AddPartitionFieldBySourceID(4, "part", iceberg.IdentityTransform{}, benchIceberg, nil))
	if err != nil {
		b.Fatal(err)
	}
	for _, tc := range []struct {
		name      string
		clusterBy []string
		partition *iceberg.PartitionSpec
	}{
		{name: "unclustered"},
		{name: "clustered", clusterBy: []string{"key"}},
		{name: "partitioned", partition: &spec},
		{name: "clustered-partitioned", clusterBy: []string{"key"}, partition: &spec},
	} {
		b.Run(tc.name, func(b *testing.B) {
			p := New(Config{})
			defer p.Close()
			var written int64
			for b.Loop() {
				dir := b.TempDir()
				w, err := p.OpenTableWriter(context.Background(), datagateway.WriterSpec{
					DataPrefix: "file://" + dir + "/data/", FilePrefix: "part-bench", Schema: benchArrow,
					TableSchema: benchIceberg, PartitionSpec: tc.partition, ClusterBy: tc.clusterBy, SortOrderID: 1,
				})
				if err != nil {
					b.Fatal(err)
				}
				for n := range benchRows / benchBatchRows {
					rec := benchBatch(n)
					err := w.Write(context.Background(), rec)
					rec.Release()
					if err != nil {
						b.Fatal(err)
					}
				}
				files, err := w.Close(context.Background())
				if err != nil {
					b.Fatal(err)
				}
				written = 0
				for _, f := range files {
					written += f.Bytes
				}
				b.ReportMetric(float64(len(files)), "files")
			}
			b.ReportMetric(float64(benchRows)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
			b.ReportMetric(float64(written)/(1<<20), "MiB-written")
			b.ReportMetric(peakRSSMiB(), "peak-RSS-MiB")
		})
	}
}

// peakRSSMiB is VmHWM of this process, 0 where /proc has none.
func peakRSSMiB() float64 {
	status, _ := os.ReadFile("/proc/self/status")
	for line := range strings.Lines(string(status)) {
		if f := strings.Fields(line); len(f) > 1 && f[0] == "VmHWM:" {
			kb, _ := strconv.ParseFloat(f[1], 64)
			return kb / 1024
		}
	}
	return 0
}
