package main

import (
	"context"
	"log"
	"os"
	"time"

	"orderbook-wal-lab/accounts"
	"orderbook-wal-lab/analytics"
	analyticstore "orderbook-wal-lab/analytics/store"
	"orderbook-wal-lab/matching"
	"orderbook-wal-lab/orderlog"
	"orderbook-wal-lab/persistence"
)

// main.go
func main() {
	// 数据目录：账户库 data/ledger.db、事件库 data/order_book.db、WAL data/wal
	if err := os.MkdirAll("./data", 0o755); err != nil {
		log.Fatalf("create data dir error: %v", err)
	}

	// 事件日志（SQLite，订单簿域的事实源）
	store, err := persistence.NewEventStore("./data/order_book.db")
	if err != nil {
		log.Fatalf("create event store error: %v", err)
	}

	// 账户事件流 + 账本消费者
	stream := accounts.NewStream(4096)
	ledger, err := accounts.NewLedger("./data/ledger.db")
	if err != nil {
		log.Fatalf("create ledger error: %v", err)
	}
	go ledger.Run(stream)

	// 分析事件流 + 聚合消费者：与账户平级，同一份订单簿事件的第二个扇出。
	// 分析消费 fail-stop（断链即 halted），永不阻塞交易路径，恢复走
	// Aggregator.Reset 清影子表后重放。
	astream := analytics.NewStream(4096)
	agg, err := analyticstore.NewAggregator("./data/analytics.db")
	if err != nil {
		log.Fatalf("create analytics aggregator error: %v", err)
	}
	go agg.Run(astream)

	// 创建撮合引擎（无 HA，单机模式直接启动），事件经 relay 落库后扇出到各 sink
	engine := matching.NewMatchingEngine(orderlog.NewRelay(store,
		accounts.NewStreamSink(stream), analytics.NewStreamSink(astream)))

	// 创建 WAL 引擎并挂到撮合引擎上
	walEngine, err := persistence.NewWALEngine("./data/wal")
	if err != nil {
		log.Fatalf("create wal engine error: %v", err)
	}
	engine.SetWALEngine(walEngine)

	// 创建交易对并下单
	if err := engine.CreateMarket("admin", "BTC-USDT", ""); err != nil {
		log.Fatalf("create market error: %v", err)
	}

	// ... 这里可以继续 PlaceOrder 等操作

	// 退出前优雅关闭：先停引擎（不再产出事件），再关流（Ledger/Aggregator
	// 排尽尾部），最后关闭存储
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := engine.Shutdown(ctx); err != nil {
		log.Printf("shutdown engine error: %v", err)
	}
	stream.Close()
	astream.Close()
	walEngine.Close()
	store.Close()
	ledger.Close()
	agg.Close()
}
