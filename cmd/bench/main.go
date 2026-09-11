// bench produces versioned JSON plus human-readable, same-run resume metrics.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"orderbook-wal-lab/common"
	"orderbook-wal-lab/internal/benchrun"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "BENCH FAILED:", err)
		os.Exit(1)
	}
}
func run() error {
	if len(os.Args) < 2 {
		return fmt.Errorf("usage: bench match|wal|recovery [flags], or bench report -dir REPORT_DIR")
	}
	common.SetLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
	log.SetOutput(io.Discard)
	mode := os.Args[1]
	if mode == "report" {
		return reportCommand(os.Args[2:])
	}
	f := flag.NewFlagSet(mode, flag.ContinueOnError)
	o := benchrun.Options{Mode: mode}
	f.StringVar(&o.DataDir, "data-dir", "", "parent directory on real disk for disposable benchmark fixtures")
	f.DurationVar(&o.Duration, "duration", 60*time.Second, "measurement duration (recovery uses fixture size)")
	f.DurationVar(&o.Warmup, "warmup", 5*time.Second, "unreported warmup duration (not used by recovery)")
	f.IntVar(&o.Commands, "commands", 0, "match only: fixed command count instead of duration, rounded up to whole cycles")
	f.IntVar(&o.BookOrders, "book-orders", 10000, "preloaded orders, evenly spread over up to 100 price levels")
	f.StringVar(&o.Scenario, "scenario", "mixed", "cross: sell+full fill; mixed: sell+partial fill+amend+cancel")
	f.BoolVar(&o.WAL, "wal", true, "enable durable WAL for matching")
	f.IntVar(&o.Rate, "rate", 0, "match target cmd/s; 0=saturating; reports scheduled latency when >0")
	f.IntVar(&o.Window, "window", 1024, "max commands before drain barrier; bounded memory, affects batch size")
	f.IntVar(&o.Batch, "batch", 64, "WAL records per AppendBatch")
	f.IntVar(&o.Workers, "workers", 4, "concurrent WAL submitters")
	f.IntVar(&o.RecordBytes, "record-bytes", 256, "WAL synthetic payload bytes")
	f.IntVar(&o.Tail, "tail", 100000, "recovery tail commands (multiple of four)")
	runs := f.Int("runs", 5, "independent measured runs")
	out := f.String("out", "", "write JSON report (required, existing file refused)")
	timeout := f.Duration("timeout", 30*time.Minute, "whole invocation watchdog, including validation/setup")
	if err := f.Parse(os.Args[2:]); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %v", f.Args())
	}
	if *runs < 1 || *runs > 100 || *out == "" || *timeout <= 0 {
		return fmt.Errorf("runs must be 1..100, out required, timeout positive")
	}
	if _, err := os.Stat(*out); err == nil {
		return fmt.Errorf("refusing to overwrite %s", *out)
	} else if !os.IsNotExist(err) {
		return err
	}
	if err := o.Validate(); err != nil {
		return err
	}
	timer := time.AfterFunc(*timeout, func() {
		fmt.Fprintln(os.Stderr, "BENCH FAILED: watchdog timeout; no valid final report. Fixture may remain under data-dir.")
		os.Exit(2)
	})
	defer timer.Stop()
	r := benchrun.NewReport(o)
	if mode == "wal" {
		r.Scope = "same-process WAL producers + durable AppendBatch; throughput includes record generation and submission; latency is PER BATCH, not per command; payload bytes exclude RocksDB overhead"
	}
	if mode == "recovery" {
		r.Scope = "WAL database reopen + actual RestoreFromSnapshot through replay barrier; no network/ledger/downstream DB; full order state, sequence, event chain and event counts verified outside timer"
	}
	for i := 0; i < *runs; i++ {
		fmt.Fprintf(os.Stderr, "[%s] run %d/%d: setup / warmup / measure / verify\n", mode, i+1, *runs)
		var result benchrun.Run
		var err error
		switch mode {
		case "match":
			result, err = benchrun.RunMatch(o)
		case "wal":
			result, err = benchrun.RunWAL(o)
		case "recovery":
			result, err = benchrun.RunRecovery(o)
		}
		if err != nil {
			return fmt.Errorf("run %d: %w", i+1, err)
		}
		if !result.Verified {
			return fmt.Errorf("unverified run")
		}
		r.Runs = append(r.Runs, result)
	}
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(*out), 0755); err != nil {
		return err
	}
	file, err := os.OpenFile(*out, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	_, err = file.Write(append(data, '\n'))
	closeErr := file.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	printReport(os.Stdout, filepath.Base(*out), r)
	fmt.Printf("JSON: %s\n", *out)
	return nil
}
func printReport(w io.Writer, name string, r benchrun.Report) {
	o := r.Options
	fmt.Fprintf(w, "\n## %s\n\n", name)
	fmt.Fprintf(w, "环境：%s/%s，%d logical CPU，GOMAXPROCS=%d，%s；实例=%q；磁盘=%q\n\n", r.OS, r.Arch, r.CPUs, r.GOMAXPROCS, r.GoVersion, r.Instance, r.Disk)
	fmt.Fprintf(w, "口径：%s\n\n", r.Scope)
	short := len(r.Runs) < 3 || (o.Mode != "recovery" && (o.Duration < 10*time.Second || o.Commands > 0))
	if short {
		fmt.Fprintln(w, "注意：这是短测/冒烟报告，只验证工具，不作为正式简历性能数据。")
	}
	switch o.Mode {
	case "match":
		fmt.Fprintf(w, "单市场；预置订单=%d；价位至多100档；scenario=%s；WAL=%t；window=%d；目标速率=%d cmd/s（0=饱和提交）；warmup=%s。\n\n", o.BookOrders, o.Scenario, o.WAL, o.Window, o.Rate, o.Warmup)
		fmt.Fprintln(w, "|轮次|实际完成|cmd/s|提交至完成 P50/P95/P99 (μs)|计划到达至完成 P99 (μs)|拒单|校验|")
		fmt.Fprintln(w, "|---|---:|---:|---|---:|---:|---|")
		for i, x := range r.Runs {
			fmt.Fprintf(w, "|%d|%d|%.2f|%.2f / %.2f / %.2f|%.2f|%d|%t|\n", i+1, x.Completed, x.CommandsPerSecond, x.SubmissionLatency.P50US, x.SubmissionLatency.P95US, x.SubmissionLatency.P99US, x.ScheduledLatency.P99US, x.Events.Reject, x.Verified)
		}
	case "wal":
		fmt.Fprintf(w, "writers=%d；batch=%d records；payload=%d bytes/record；warmup=%s。\n\n", o.Workers, o.Batch, o.RecordBytes, o.Warmup)
		fmt.Fprintln(w, "|轮次|durable cmd/s|payload MiB/s|批次提交 P99 (μs)|平均命令/刷盘|校验|")
		fmt.Fprintln(w, "|---|---:|---:|---:|---:|---|")
		for i, x := range r.Runs {
			fmt.Fprintf(w, "|%d|%.2f|%.2f|%.2f|%.2f|%t|\n", i+1, x.CommandsPerSecond, x.MBPerSecond, x.BatchLatency.P99US, x.CommandsPerFlush, x.Verified)
		}
	case "recovery":
		fmt.Fprintf(w, "快照订单=%d；重放命令=%d；缓存：%s。\n\n", o.BookOrders, o.Tail, r.Cache)
		fmt.Fprintln(w, "|轮次|快照 bytes|DB 打开 ms|快照+重放 ms|总恢复 ms|校验|")
		fmt.Fprintln(w, "|---|---:|---:|---:|---:|---|")
		for i, x := range r.Runs {
			fmt.Fprintf(w, "|%d|%d|%.2f|%.2f|%.2f|%t|\n", i+1, x.SnapshotBytes, x.OpenMS, x.RestoreMS, x.Seconds*1000, x.Verified)
		}
	}
	indices := make([]int, len(r.Runs))
	for i := range indices {
		indices[i] = i
	}
	metric := func(i int) float64 {
		if o.Mode == "recovery" {
			return r.Runs[i].Seconds * 1000
		}
		return r.Runs[i].CommandsPerSecond
	}
	sort.Slice(indices, func(i, j int) bool { return metric(indices[i]) < metric(indices[j]) })
	i := indices[(len(indices)-1)/2]
	x := r.Runs[i]
	fmt.Fprintf(w, "\n代表轮次=%d（按主指标排序的中间一轮；偶数轮取较低中位轮），主指标范围=%.2f..%.2f。所有引用指标取自同一轮。\n\n", i+1, metric(indices[0]), metric(indices[len(indices)-1]))
	if short {
		return
	}
	switch o.Mode {
	case "match":
		fmt.Fprintf(w, "简历参考：单市场 %s 负载（%d 个预置订单，WAL=%t），完成吞吐 %.0f cmd/s，同轮提交至处理完成 P99 %.2f ms；不含网络、账户结算与下游存储。\n", o.Scenario, o.BookOrders, o.WAL, x.CommandsPerSecond, x.SubmissionLatency.P99US/1000)
		if o.Rate > 0 {
			fmt.Fprintf(w, "计划发压=%d cmd/s，计划到达至完成 P99=%.2f ms；实际达到目标95%%=%t。未达目标时不能声称在该目标吞吐下满足延迟。\n", o.Rate, x.ScheduledLatency.P99US/1000, x.CommandsPerSecond >= .95*float64(o.Rate))
		}
	case "wal":
		fmt.Fprintf(w, "简历参考：%d writers × %d records/batch，%d bytes/record，WAL 持久化吞吐 %.0f cmd/s，平均 %.2f 条命令/刷盘。\n", o.Workers, o.Batch, o.RecordBytes, x.CommandsPerSecond, x.CommandsPerFlush)
	case "recovery":
		fmt.Fprintf(w, "简历参考：加载含 %d 个订单的快照（%d bytes）并重放 %d 条命令，总恢复耗时 %.2f ms（含 WAL DB 打开，未清理 OS 缓存），全量状态校验通过。\n", o.BookOrders, x.SnapshotBytes, o.Tail, x.Seconds*1000)
	}
}
func reportCommand(args []string) error {
	f := flag.NewFlagSet("report", flag.ContinueOnError)
	dir := f.String("dir", "", "report directory")
	if err := f.Parse(args); err != nil {
		return err
	}
	if *dir == "" {
		return fmt.Errorf("dir required")
	}
	paths, err := filepath.Glob(filepath.Join(*dir, "*.json"))
	if err != nil {
		return err
	}
	if len(paths) == 0 {
		return fmt.Errorf("no JSON reports under %s", *dir)
	}
	fmt.Print("# Verified benchmark results\n\n只能引用校验通过的结果；不得拼接不同场景的吞吐和延迟。\n\n")
	for _, p := range paths {
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		var r benchrun.Report
		if err := json.Unmarshal(data, &r); err != nil {
			return err
		}
		if r.Schema != "verified-bench-v1" || len(r.Runs) == 0 {
			return fmt.Errorf("invalid report %s", p)
		}
		if !strings.Contains(" match wal recovery ", " "+r.Options.Mode+" ") {
			return fmt.Errorf("invalid mode in %s", p)
		}
		for _, x := range r.Runs {
			if !x.Verified {
				return fmt.Errorf("unverified result %s", p)
			}
		}
		printReport(os.Stdout, filepath.Base(p), r)
	}
	return nil
}
