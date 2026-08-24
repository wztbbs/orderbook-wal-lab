//go:build bench

package matching

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/quagmt/udecimal"
	"orderbook-wal-lab/common"
	"orderbook-wal-lab/matching/protocol"
	"orderbook-wal-lab/orderlog"
	"orderbook-wal-lab/persistence"
)

// BenchmarkPlaceOrdersWithoutWAL 测试无 WAL 的性能基准
func BenchmarkPlaceOrdersWithoutWAL(b *testing.B) {
	oldProcs := runtime.GOMAXPROCS(runtime.NumCPU())
	defer runtime.GOMAXPROCS(oldProcs)

	publishTrader := orderlog.NewDiscardPublishLog()
	engine := NewMatchingEngine(publishTrader)

	marketID := "BTC-USDT"
	_, _ = engine.AddOrderBook("admin", marketID)

	rng := rand.New(rand.NewSource(42))
	midPrice := int64(10000)

	priceCache := make([]udecimal.Decimal, 1001)
	for i := int64(0); i <= 1000; i++ {
		priceCache[i] = udecimal.MustFromInt64(midPrice-500+i, 0)
	}
	sizeOne := udecimal.MustFromInt64(1, 0)

	const poolSize = 65536
	serializer := &protocol.DefaultJSONSerializer{}
	cmdPool := make([]*protocol.Command, poolSize)

	for i := 0; i < poolSize; i++ {
		var side common.Side
		var priceIdx int

		r := rng.Intn(100)
		if r < 80 {
			sideR := rng.Intn(2)
			offset := rng.Intn(10) + 1
			if sideR == 0 {
				side = common.Buy
				priceIdx = 500 - offset
			} else {
				side = common.Sell
				priceIdx = 500 + offset
			}
		} else {
			sideR := rng.Intn(2)
			offset := rng.Intn(490) + 11
			if sideR == 0 {
				side = common.Buy
				priceIdx = 500 - offset
			} else {
				side = common.Sell
				priceIdx = 500 + offset
			}
		}

		placeCmd := &protocol.PlaceOrderCommand{
			OrderID:   strconv.Itoa(i),
			OrderType: common.Limit,
			Side:      side,
			Price:     priceCache[priceIdx].String(),
			Size:      sizeOne.String(),
			UserID:    uint64(rng.Intn(1000) + 1),
			Timestamp: time.Now().UnixNano(),
		}

		payload, _ := serializer.Marshal(placeCmd)
		cmdPool[i] = &protocol.Command{
			// SeqID 由 Engine 自动分配，避免循环复用时重复
			MarketID: marketID,
			Type:     protocol.CmdPlaceOrder,
			Payload:  payload,
		}
	}

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		cmd := cmdPool[i%poolSize]
		cmd.SeqID = 0 // 重置 SeqID，让 Engine 重新分配
		if err := engine.EnqueueCommand(cmd); err != nil {
			b.Fatalf("EnqueueCommand failed: %v", err)
		}
	}

	b.StopTimer()

	if ob := engine.OrderBook(marketID); ob != nil {
		if stats, err := ob.GetStats(); err == nil {
			fmt.Printf("\n[No WAL] Final State: Bids=%d levels, Asks=%d levels\n", stats.BidDepthCount, stats.AskDepthCount)
		}
	}

	totalSeconds := b.Elapsed().Seconds()
	if totalSeconds > 0 {
		ordersPerSec := float64(b.N) / totalSeconds
		b.ReportMetric(ordersPerSec, "orders/sec")
	}

	_ = engine.Shutdown(context.Background())
}

// BenchmarkPlaceOrdersWithWAL 测试带 WAL 的引擎性能（单线程版本，保留用于对比）
func BenchmarkPlaceOrdersWithWAL(b *testing.B) {
	oldProcs := runtime.GOMAXPROCS(runtime.NumCPU())
	defer runtime.GOMAXPROCS(oldProcs)

	// 创建临时 WAL 目录
	walDir := filepath.Join(os.TempDir(), fmt.Sprintf("engine_bench_wal_%d", time.Now().UnixNano()))
	_ = os.RemoveAll(walDir)
	_ = os.MkdirAll(walDir, 0755)
	defer os.RemoveAll(walDir)

	// 创建 WAL 引擎
	walEngine, err := persistence.NewWALEngine(walDir)
	if err != nil {
		b.Fatalf("failed to create WAL engine: %v", err)
	}
	defer walEngine.Close()

	publishTrader := orderlog.NewDiscardPublishLog()
	engine := NewMatchingEngine(publishTrader)
	engine.SetWALEngine(walEngine)

	marketID := "BTC-USDT"
	_, _ = engine.AddOrderBook("admin", marketID)

	rng := rand.New(rand.NewSource(42))
	midPrice := int64(10000)

	priceCache := make([]udecimal.Decimal, 1001)
	for i := int64(0); i <= 1000; i++ {
		priceCache[i] = udecimal.MustFromInt64(midPrice-500+i, 0)
	}
	sizeOne := udecimal.MustFromInt64(1, 0)

	const poolSize = 65536
	serializer := &protocol.DefaultJSONSerializer{}
	cmdPool := make([]*protocol.Command, poolSize)

	for i := 0; i < poolSize; i++ {
		var side common.Side
		var priceIdx int

		r := rng.Intn(100)
		if r < 80 {
			sideR := rng.Intn(2)
			offset := rng.Intn(10) + 1
			if sideR == 0 {
				side = common.Buy
				priceIdx = 500 - offset
			} else {
				side = common.Sell
				priceIdx = 500 + offset
			}
		} else {
			sideR := rng.Intn(2)
			offset := rng.Intn(490) + 11
			if sideR == 0 {
				side = common.Buy
				priceIdx = 500 - offset
			} else {
				side = common.Sell
				priceIdx = 500 + offset
			}
		}

		placeCmd := &protocol.PlaceOrderCommand{
			OrderID:   strconv.Itoa(i),
			OrderType: common.Limit,
			Side:      side,
			Price:     priceCache[priceIdx].String(),
			Size:      sizeOne.String(),
			UserID:    uint64(rng.Intn(1000) + 1),
			Timestamp: time.Now().UnixNano(),
		}

		payload, _ := serializer.Marshal(placeCmd)
		cmdPool[i] = &protocol.Command{
			// SeqID 由 Engine 自动分配
			MarketID: marketID,
			Type:     protocol.CmdPlaceOrder,
			Payload:  payload,
		}
	}

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		cmd := cmdPool[i%poolSize]
		cmd.SeqID = 0 // 重置 SeqID，让 Engine 重新分配
		if err := engine.EnqueueCommand(cmd); err != nil {
			b.Fatalf("EnqueueCommand failed: %v", err)
		}
	}

	b.StopTimer()

	// 等待 WAL 异步写入完成
	if err := walEngine.Flush(); err != nil {
		b.Fatalf("WAL flush failed: %v", err)
	}

	if ob := engine.OrderBook(marketID); ob != nil {
		if stats, err := ob.GetStats(); err == nil {
			fmt.Printf("\n[With WAL] Final State: Bids=%d levels, Asks=%d levels\n", stats.BidDepthCount, stats.AskDepthCount)
		}
	}

	totalSeconds := b.Elapsed().Seconds()
	if totalSeconds > 0 {
		ordersPerSec := float64(b.N) / totalSeconds
		b.ReportMetric(ordersPerSec, "orders/sec")
	}

	_ = engine.Shutdown(context.Background())
}

// BenchmarkPlaceOrdersWithWALConcurrent 模拟真实交易所并发场景
// 多 goroutine 并发下单
// 用法: BENCH_WORKERS=48 go test -bench=BenchmarkPlaceOrdersWithWALConcurrent -benchtime=10s ./internal/matching/
func BenchmarkPlaceOrdersWithWALConcurrent(b *testing.B) {
	oldProcs := runtime.GOMAXPROCS(runtime.NumCPU())
	defer runtime.GOMAXPROCS(oldProcs)

	// 创建临时 WAL 目录
	walDir := filepath.Join(os.TempDir(), fmt.Sprintf("engine_bench_wal_concurrent_%d", time.Now().UnixNano()))
	_ = os.RemoveAll(walDir)
	_ = os.MkdirAll(walDir, 0755)
	defer os.RemoveAll(walDir)

	// 创建 WAL 引擎
	walEngine, err := persistence.NewWALEngine(walDir)
	if err != nil {
		b.Fatalf("failed to create WAL engine: %v", err)
	}
	defer walEngine.Close()

	publishTrader := orderlog.NewDiscardPublishLog()
	engine := NewMatchingEngine(publishTrader)
	engine.SetWALEngine(walEngine)

	marketID := "BTC-USDT"
	_, _ = engine.AddOrderBook("admin", marketID)

	// 模拟真实交易所的并发度
	// 异步 WAL 场景下，控制并发数避免回调乱序导致的缓存膨胀
	numWorkers := runtime.NumCPU()
	if workers := os.Getenv("BENCH_WORKERS"); workers != "" {
		if w, err := strconv.Atoi(workers); err == nil && w > 0 {
			numWorkers = w
		}
	}

	// 预生成订单池（每个 worker 有自己的随机序列）
	const poolSizePerWorker = 10000
	sizeOne := udecimal.MustFromInt64(1, 0)
	serializer := &protocol.DefaultJSONSerializer{}

	// 为每个 worker 预生成命令池
	cmdPools := make([][]*protocol.Command, numWorkers)
	for w := 0; w < numWorkers; w++ {
		rng := rand.New(rand.NewSource(int64(42 + w)))
		midPrice := int64(10000)

		priceCache := make([]udecimal.Decimal, 1001)
		for i := int64(0); i <= 1000; i++ {
			priceCache[i] = udecimal.MustFromInt64(midPrice-500+i, 0)
		}

		cmdPool := make([]*protocol.Command, poolSizePerWorker)
		for i := 0; i < poolSizePerWorker; i++ {
			var side common.Side
			var priceIdx int

			r := rng.Intn(100)
			if r < 80 {
				sideR := rng.Intn(2)
				offset := rng.Intn(10) + 1
				if sideR == 0 {
					side = common.Buy
					priceIdx = 500 - offset
				} else {
					side = common.Sell
					priceIdx = 500 + offset
				}
			} else {
				sideR := rng.Intn(2)
				offset := rng.Intn(490) + 11
				if sideR == 0 {
					side = common.Buy
					priceIdx = 500 - offset
				} else {
					side = common.Sell
					priceIdx = 500 + offset
				}
			}

			placeCmd := &protocol.PlaceOrderCommand{
				OrderID:   fmt.Sprintf("w%d-%d", w, i),
				OrderType: common.Limit,
				Side:      side,
				Price:     priceCache[priceIdx].String(),
				Size:      sizeOne.String(),
				UserID:    uint64(rng.Intn(1000) + 1),
				Timestamp: time.Now().UnixNano(),
			}

			payload, _ := serializer.Marshal(placeCmd)
			cmdPool[i] = &protocol.Command{
				// SeqID 由 Engine 自动分配，避免多 worker 冲突
				MarketID: marketID,
				Type:     protocol.CmdPlaceOrder,
				Payload:  payload,
			}
		}
		cmdPools[w] = cmdPool
	}

	// 计算每个 worker 需要发送的订单数
	ordersPerWorker := b.N / numWorkers
	if ordersPerWorker < 1 {
		ordersPerWorker = 1
	}

	b.ResetTimer()

	var wg sync.WaitGroup
	totalSuccess := make([]int64, numWorkers)
	errChan := make(chan error, numWorkers*10)

	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			cmdPool := cmdPools[workerID]
			poolSize := len(cmdPool)
			var success int64

			for i := 0; i < ordersPerWorker; i++ {
				cmd := cmdPool[i%poolSize]
				cmd.SeqID = 0 // 重置 SeqID，让 Engine 重新分配
				if err := engine.EnqueueCommand(cmd); err != nil {
					select {
					case errChan <- fmt.Errorf("worker %d: EnqueueCommand failed: %w", workerID, err):
					default:
					}
					return
				}
				success++
			}
			totalSuccess[workerID] = success
		}(w)
	}

	wg.Wait()
	close(errChan)

	b.StopTimer()

	// 检查错误
	for err := range errChan {
		if err != nil {
			b.Fatalf("Worker error: %v", err)
		}
	}

	// 等待 WAL 异步写入完成
	if err := walEngine.Flush(); err != nil {
		b.Fatalf("WAL flush failed: %v", err)
	}

	// 统计总成功订单数
	var totalOrders int64
	for _, v := range totalSuccess {
		totalOrders += v
	}

	if ob := engine.OrderBook(marketID); ob != nil {
		if stats, err := ob.GetStats(); err == nil {
			fmt.Printf("\n[With WAL Concurrent] Workers=%d, Total Orders=%d, Bids=%d levels, Asks=%d levels\n",
				numWorkers, totalOrders, stats.BidDepthCount, stats.AskDepthCount)
		}
	}

	totalSeconds := b.Elapsed().Seconds()
	if totalSeconds > 0 {
		ordersPerSec := float64(totalOrders) / totalSeconds
		b.ReportMetric(ordersPerSec, "orders/sec")
	}

	_ = engine.Shutdown(context.Background())

	b.Logf("WAL Flush Stats: %s", walEngine.FlushStats.String())
}

// BenchmarkMatchingWithWAL 测试带 WAL 的撮合性能
func BenchmarkMatchingWithWAL(b *testing.B) {
	oldProcs := runtime.GOMAXPROCS(runtime.NumCPU())
	defer runtime.GOMAXPROCS(oldProcs)

	// 创建临时 WAL 目录
	walDir := filepath.Join(os.TempDir(), fmt.Sprintf("engine_bench_match_wal_%d", time.Now().UnixNano()))
	_ = os.RemoveAll(walDir)
	_ = os.MkdirAll(walDir, 0755)
	defer os.RemoveAll(walDir)

	// 创建 WAL 引擎
	walEngine, err := persistence.NewWALEngine(walDir)
	if err != nil {
		b.Fatalf("failed to create WAL engine: %v", err)
	}
	defer walEngine.Close()

	publishTrader := orderlog.NewDiscardPublishLog()
	engine := NewMatchingEngine(publishTrader)
	engine.SetWALEngine(walEngine)

	marketID := "MATCH-USDT"
	_, _ = engine.AddOrderBook("admin", marketID)

	price := udecimal.MustFromInt64(10000, 0)
	size := udecimal.MustFromInt64(1, 0)
	serializer := &protocol.DefaultJSONSerializer{}

	poolSize := 4096
	cmdPool := make([]*protocol.Command, poolSize)

	for i := 0; i < poolSize; i += 2 {
		sellCmd := &protocol.PlaceOrderCommand{
			OrderID:   "sell-" + strconv.Itoa(i),
			UserID:    1,
			Side:      common.Sell,
			Price:     price.String(),
			Size:      size.String(),
			OrderType: common.Limit,
		}
		sellPayload, _ := serializer.Marshal(sellCmd)
		cmdPool[i] = &protocol.Command{
			// SeqID 由 Engine 自动分配
			MarketID: marketID,
			Type:     protocol.CmdPlaceOrder,
			Payload:  sellPayload,
		}

		buyCmd := &protocol.PlaceOrderCommand{
			OrderID:   "buy-" + strconv.Itoa(i+1),
			UserID:    2,
			Side:      common.Buy,
			Price:     price.String(),
			Size:      size.String(),
			OrderType: common.Limit,
		}
		buyPayload, _ := serializer.Marshal(buyCmd)
		cmdPool[i+1] = &protocol.Command{
			// SeqID 由 Engine 自动分配
			MarketID: marketID,
			Type:     protocol.CmdPlaceOrder,
			Payload:  buyPayload,
		}
	}

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		idx := (i * 2) % poolSize

		// Place Sell (Resting)
		cmdPool[idx].SeqID = 0 // 重置 SeqID
		if err := engine.EnqueueCommand(cmdPool[idx]); err != nil {
			b.Fatalf("EnqueueCommand sell failed: %v", err)
		}

		// Place Buy (Matches immediately)
		cmdPool[idx+1].SeqID = 0 // 重置 SeqID
		if err := engine.EnqueueCommand(cmdPool[idx+1]); err != nil {
			b.Fatalf("EnqueueCommand buy failed: %v", err)
		}
	}

	b.StopTimer()

	// 等待 WAL 异步写入完成
	if err := walEngine.Flush(); err != nil {
		b.Fatalf("WAL flush failed: %v", err)
	}

	totalSeconds := b.Elapsed().Seconds()
	if totalSeconds > 0 {
		ops := float64(b.N) * 2
		b.ReportMetric(ops/totalSeconds, "orders/sec")
	}

	_ = engine.Shutdown(context.Background())
}

// BenchmarkWALWriteOnly 测试纯 WAL 写入性能（Group Commit 模式）
func BenchmarkWALWriteOnly(b *testing.B) {
	walDir := filepath.Join(os.TempDir(), fmt.Sprintf("wal_write_only_bench_%d", time.Now().UnixNano()))
	_ = os.RemoveAll(walDir)
	_ = os.MkdirAll(walDir, 0755)
	defer os.RemoveAll(walDir)

	walEngine, err := persistence.NewWALEngine(walDir)
	if err != nil {
		b.Fatalf("failed to create WAL engine: %v", err)
	}
	defer walEngine.Close()

	// 预生成数据
	dataSize := 256 // 模拟平均订单大小
	data := make([]byte, dataSize)
	for i := range data {
		data[i] = byte(i % 256)
	}

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		// 使用 AppendBatch 方法（同步等待 Group Commit）
		if err := walEngine.AppendBatch([]persistence.WALRecord{
			{MarketID: "bench", SeqID: uint64(i), Data: data},
		}); err != nil {
			b.Fatalf("WAL append failed: %v", err)
		}
	}

	b.StopTimer()

	totalSeconds := b.Elapsed().Seconds()
	if totalSeconds > 0 {
		writesPerSec := float64(b.N) / totalSeconds
		mbPerSec := (writesPerSec * float64(dataSize)) / (1024 * 1024)
		b.ReportMetric(writesPerSec, "writes/sec")
		b.ReportMetric(mbPerSec, "MB/sec")
	}
}

// BenchmarkWALSyncWrite 测试 WAL 同步写入性能（每次 fsync）
func BenchmarkWALSyncWrite(b *testing.B) {
	walDir := filepath.Join(os.TempDir(), fmt.Sprintf("wal_sync_write_bench_%d", time.Now().UnixNano()))
	_ = os.RemoveAll(walDir)
	_ = os.MkdirAll(walDir, 0755)
	defer os.RemoveAll(walDir)

	walEngine, err := persistence.NewWALEngine(walDir)
	if err != nil {
		b.Fatalf("failed to create WAL engine: %v", err)
	}
	defer walEngine.Close()

	dataSize := 256
	data := make([]byte, dataSize)
	for i := range data {
		data[i] = byte(i % 256)
	}

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		// 单条 AppendBatch：衡量 group commit 下单条记录的落盘延迟
		err := walEngine.AppendBatch([]persistence.WALRecord{
			{MarketID: "bench", SeqID: uint64(i), Data: data},
		})
		if err != nil {
			b.Fatalf("WAL sync write failed: %v", err)
		}
	}

	b.StopTimer()

	totalSeconds := b.Elapsed().Seconds()
	if totalSeconds > 0 {
		writesPerSec := float64(b.N) / totalSeconds
		b.ReportMetric(writesPerSec, "sync_writes/sec")
	}
}

// BenchmarkEngineRecovery 测试从 WAL 恢复的性能
func BenchmarkEngineRecovery(b *testing.B) {
	walDir := filepath.Join(os.TempDir(), fmt.Sprintf("engine_recovery_wal_%d", time.Now().UnixNano()))
	_ = os.RemoveAll(walDir)
	_ = os.MkdirAll(walDir, 0755)
	defer os.RemoveAll(walDir)

	const numCommands = 100000
	marketID := "RECOVER-USDT"

	// 第一阶段：创建 WAL 数据
	func() {
		walEngine, err := persistence.NewWALEngine(walDir)
		if err != nil {
			b.Fatalf("failed to create WAL engine: %v", err)
		}
		defer walEngine.Close()

		publishTrader := orderlog.NewDiscardPublishLog()
		engine := NewMatchingEngine(publishTrader)
		engine.SetWALEngine(walEngine)

		_, _ = engine.AddOrderBook("admin", marketID)

		price := udecimal.MustFromInt64(10000, 0)
		size := udecimal.MustFromInt64(1, 0)
		serializer := &protocol.DefaultJSONSerializer{}

		// 写入订单
		for i := 0; i < numCommands; i++ {
			side := common.Buy
			if i%2 == 1 {
				side = common.Sell
			}

			cmd := &protocol.PlaceOrderCommand{
				OrderID:   "order-" + strconv.Itoa(i),
				UserID:    uint64(i%1000 + 1),
				Side:      side,
				Price:     price.String(),
				Size:      size.String(),
				OrderType: common.Limit,
			}
			payload, _ := serializer.Marshal(cmd)
			protocolCmd := &protocol.Command{
				SeqID:    uint64(i + 1),
				MarketID: marketID,
				Type:     protocol.CmdPlaceOrder,
				Payload:  payload,
			}

			// 写入 WAL（模拟 EnqueueCommand 前写入）
			cmdData, _ := serializer.Marshal(protocolCmd)
			if err := walEngine.AppendBatch([]persistence.WALRecord{
				{MarketID: marketID, SeqID: uint64(i + 1), Data: cmdData},
			}); err != nil {
				b.Fatalf("failed to append to WAL: %v", err)
			}
		}

		// 确保所有数据落盘
		if err := walEngine.Flush(); err != nil {
			b.Fatalf("WAL flush failed: %v", err)
		}

		_ = engine.Shutdown(context.Background())
		b.Logf("Wrote %d commands to WAL", numCommands)
	}()

	// 第二阶段：测试恢复性能
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		// 重新创建 WAL 引擎用于读取
		walEngine, err := persistence.NewWALEngine(walDir)
		if err != nil {
			b.Fatalf("failed to create WAL engine: %v", err)
		}

		recoveredCount := 0

		// 从 WAL 读取命令
		err = walEngine.ReadLogs(marketID, 0, func(seqID uint64, value []byte) {
			// 这里只是读取，实际恢复需要解析并重放
			_ = seqID
			_ = value
			recoveredCount++
		})
		if err != nil {
			b.Fatalf("ReadLogs failed: %v", err)
		}

		walEngine.Close()

		if recoveredCount != numCommands {
			b.Fatalf("expected %d commands, got %d", numCommands, recoveredCount)
		}
	}

	b.ReportMetric(float64(numCommands), "commands_recovered")
}
