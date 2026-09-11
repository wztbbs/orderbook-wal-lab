//go:build bench

package matching_test

import (
	"orderbook-wal-lab/internal/benchrun"
	"testing"
	"time"
)

// Legacy enqueue-only, duplicate-command and read-only-recovery benchmarks
// were removed. This convenience microbenchmark uses the verified harness;
// cmd/bench is the canonical multi-run report entry point. Go's setup-inclusive
// ns/op is suppressed; cmd/s and p99 come from the internally timed workload.
func BenchmarkVerifiedMatching(b *testing.B) {
	for _, wal := range []bool{false, true} {
		name := "no_wal"
		if wal {
			name = "durable_wal"
		}
		b.Run(name, func(b *testing.B) {
			o := benchrun.Options{Mode: "match", DataDir: b.TempDir(), Duration: time.Second, Commands: b.N, BookOrders: 1000, Scenario: "mixed", Window: 1024, WAL: wal}
			r, err := benchrun.RunMatch(o)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(0, "ns/op")
			b.ReportMetric(r.CommandsPerSecond, "completed_cmd/s")
			b.ReportMetric(r.SubmissionLatency.P99US, "p99_us")
		})
	}
}
