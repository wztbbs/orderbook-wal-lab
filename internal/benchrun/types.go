// Package benchrun implements verified, bounded-memory performance scenarios.
// All throughput denominators include submission and final draining. It is a
// same-process load generator, not a network/OMS/account settlement benchmark.
package benchrun

import (
	"fmt"
	"os"
	"runtime"
	"runtime/debug"
	"time"
)

type Options struct {
	Mode        string        `json:"mode"`
	DataDir     string        `json:"data_dir"`
	Duration    time.Duration `json:"duration_ns"`
	Warmup      time.Duration `json:"warmup_ns"`
	Commands    int           `json:"fixed_commands"`
	BookOrders  int           `json:"book_orders"`
	Scenario    string        `json:"scenario"`
	WAL         bool          `json:"wal"`
	Rate        int           `json:"offered_cmd_per_second"`
	Window      int           `json:"drain_window_commands"`
	Batch       int           `json:"wal_records_per_batch"`
	Workers     int           `json:"wal_writers"`
	RecordBytes int           `json:"wal_record_bytes"`
	Tail        int           `json:"replay_commands"`
}

func (o Options) Validate() error {
	if o.DataDir == "" {
		return fmt.Errorf("data-dir is required: choose a real disk, not tmpfs")
	}
	if o.Duration <= 0 || o.Warmup < 0 || o.Commands < 0 {
		return fmt.Errorf("invalid duration/warmup/commands")
	}
	switch o.Mode {
	case "match":
		if o.Scenario != "cross" && o.Scenario != "mixed" {
			return fmt.Errorf("scenario must be cross or mixed")
		}
		if o.BookOrders < 2 || o.BookOrders > 1_000_000 || o.Window < 4 || o.Window > 16384 || o.Rate < 0 || o.Rate > 10_000_000 {
			return fmt.Errorf("invalid book-orders/window/rate")
		}
	case "wal":
		if o.Batch < 1 || o.Batch > 4096 || o.Workers < 1 || o.Workers > 64 || o.RecordBytes < 16 || o.RecordBytes > 65536 {
			return fmt.Errorf("invalid WAL batch/workers/record-bytes")
		}
		if o.Commands != 0 {
			return fmt.Errorf("WAL uses duration, not commands")
		}
	case "recovery":
		if o.BookOrders < 2 || o.BookOrders > 1_000_000 || o.Tail < 0 || o.Tail%4 != 0 {
			return fmt.Errorf("recovery needs book-orders 2..1000000 and tail >=0 divisible by 4")
		}
	default:
		return fmt.Errorf("unknown mode %q", o.Mode)
	}
	return nil
}

type Events struct{ Open, Match, Cancel, Amend, Reject int64 }
type Run struct {
	Seconds           float64 `json:"seconds"`
	Completed         int64   `json:"completed_commands"`
	CommandsPerSecond float64 `json:"commands_per_second"`
	SubmissionLatency Latency `json:"submit_to_complete"`
	ScheduledLatency  Latency `json:"scheduled_to_complete"`
	BatchLatency      Latency `json:"batch_durable_latency"`
	Events            Events  `json:"events"`
	FinalBookOrders   int64   `json:"final_book_orders"`
	WALFlushes        int64   `json:"wal_flushes"`
	CommandsPerFlush  float64 `json:"commands_per_flush"`
	MBPerSecond       float64 `json:"payload_mib_per_second"`
	SnapshotBytes     int64   `json:"snapshot_bytes"`
	OpenMS            float64 `json:"wal_open_ms"`
	RestoreMS         float64 `json:"snapshot_and_replay_ms"`
	StateSHA256       string  `json:"state_sha256,omitempty"`
	Verified          bool    `json:"verified"`
}
type Report struct {
	Schema     string  `json:"schema"`
	CreatedUTC string  `json:"created_utc"`
	GoVersion  string  `json:"go_version"`
	OS         string  `json:"os"`
	Arch       string  `json:"arch"`
	CPUs       int     `json:"logical_cpus"`
	GOMAXPROCS int     `json:"gomaxprocs"`
	Build      string  `json:"build"`
	Instance   string  `json:"instance_label"`
	Disk       string  `json:"disk_label"`
	Scope      string  `json:"scope"`
	Cache      string  `json:"recovery_cache"`
	Histogram  string  `json:"histogram"`
	Options    Options `json:"options"`
	Runs       []Run   `json:"runs"`
}

func NewReport(o Options) Report {
	build := "unknown"
	if b, ok := debug.ReadBuildInfo(); ok {
		build = b.String()
	}
	return Report{Schema: "verified-bench-v1", CreatedUTC: time.Now().UTC().Format(time.RFC3339), GoVersion: runtime.Version(), OS: runtime.GOOS, Arch: runtime.GOARCH, CPUs: runtime.NumCPU(), GOMAXPROCS: runtime.GOMAXPROCS(0), Build: build, Instance: os.Getenv("BENCH_INSTANCE"), Disk: os.Getenv("BENCH_DISK"), Scope: "same-process generator + single-market engine; synchronous event counter; excludes network, account ledger and downstream stores; throughput includes command generation/serialization and barriers; submit latency starts after serialization", Cache: "not cleared; recovery reopens DB in same process, OS page cache may be warm", Histogram: "nearest-rank upper bucket bound; <=0.8% bucket width above 256ns", Options: o}
}
func tempDir(parent, kind string) (string, error) {
	if err := os.MkdirAll(parent, 0755); err != nil {
		return "", err
	}
	return os.MkdirTemp(parent, "verified-bench-"+kind+"-")
}
