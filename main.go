package main

import (
	"context"
	"log"
	"time"

	"orderbook-wal-lab/matching"
	"orderbook-wal-lab/persistence"
)

// main.go
func main() {
	// 订单状态流转落 SQLite（实现 orderlog.PublishLog 接口）
	store, err := persistence.NewOrderStore("./data/orders.db")
	if err != nil {
		log.Fatalf("create order store error: %v", err)
	}

	// 创建撮合引擎（无 HA，单机模式直接启动）
	engine := matching.NewMatchingEngine(store)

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

	// 退出前优雅关闭
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := engine.Shutdown(ctx); err != nil {
		log.Printf("shutdown engine error: %v", err)
	}
	walEngine.Close()
	store.Close()
}
