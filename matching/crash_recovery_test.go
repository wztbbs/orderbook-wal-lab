package matching

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	common2 "orderbook-wal-lab/common"
	"orderbook-wal-lab/matching/protocol"
	"orderbook-wal-lab/persistence"
)

// ---------------------------------------------------------------------------
// Crash-injection recovery harness
//
// 思路：恢复正确性取决于 crash 点与快照的相对位置、事件形态覆盖、重复 replay
// 的幂等，与订单数量无关。因此用一条覆盖全部事件形态的固定脚本（11 条命令、
// 13 条事件），在若干 crash/快照组合下运行，与无 crash 的 reference 对比。
//
// 命令逐条下发 + 屏障（GetStats 查询排空环形缓冲区），保证 crash 点处"已下发
// 的命令必已 WAL durable 且已撮合"。进程内无法真杀进程，只能在命令边界模拟
// crash；由于 AppendBatch 先于撮合提交，命令边界上的优雅停止与崩溃在数据面
// 上等价（崩溃额外丢失的只可能是尚未提交 WAL 的命令，那部分本就该由客户端重试）。
// ---------------------------------------------------------------------------

const crashBaseTS = int64(1_700_000_000_000_000_000)

// crashStep 是脚本里的一条命令（place / cancel / amend 三选一）。
type crashStep struct {
	place  *protocol.PlaceOrderCommand
	cancel *protocol.CancelOrderCommand
	amend  *protocol.AmendOrderCommand
}

// crashScript 构造覆盖所有事件形态的最小命令脚本（确定性时间戳）：
// 挂单 → 部分成交 → IOC 剩余拒单 → 撤单 → 改单重挂 → maker 价成交 → 市价按预算。
func crashScript(market string) []crashStep {
	place := func(i int, id string, side common2.Side, ot common2.OrderType, price, size, quote string, uid uint64) crashStep {
		return crashStep{place: &protocol.PlaceOrderCommand{
			OrderID: id, Side: side, OrderType: ot, Price: price, Size: size,
			QuoteSize: quote, UserID: uid, Timestamp: crashBaseTS + int64(i),
		}}
	}
	cancel := func(i int, id string, uid uint64) crashStep {
		return crashStep{cancel: &protocol.CancelOrderCommand{OrderID: id, UserID: uid, Timestamp: crashBaseTS + int64(i)}}
	}
	amend := func(i int, id string, uid uint64, price, size string) crashStep {
		return crashStep{amend: &protocol.AmendOrderCommand{OrderID: id, UserID: uid, NewPrice: price, NewSize: size, Timestamp: crashBaseTS + int64(i)}}
	}

	return []crashStep{
		place(0, "s1", common2.Sell, common2.Limit, "100", "5", "", 2), // 挂单
		place(1, "s2", common2.Sell, common2.Limit, "101", "5", "", 2), // 挂单
		place(2, "b1", common2.Buy, common2.Limit, "100", "3", "", 1),  // 部分成交 s1
		place(3, "b2", common2.Buy, common2.IOC, "101", "10", "", 1),   // 吃两档 + 剩余拒单
		place(4, "s3", common2.Sell, common2.Limit, "102", "2", "", 2), // 挂单
		cancel(5, "s3", 2), // 撤单
		place(6, "b3", common2.Buy, common2.Limit, "99", "1", "", 1),     // 挂单
		amend(7, "b3", 1, "100", "1"),                                    // 改价失优先级，重挂
		place(8, "s4", common2.Sell, common2.Limit, "100", "1", "", 2),   // maker 价成交 b3
		place(9, "s5", common2.Sell, common2.Limit, "105", "3", "", 2),   // 挂单
		place(10, "b4", common2.Buy, common2.Market, "0", "0", "210", 1), // 市价按预算吃 2，s5 剩 1
	}
}

// flowResult 是一次运行的最终观测面。
type flowResult struct {
	depth   string   // 最终深度（含 UpdateID=事件序号）
	lastSeq uint64   // 最后处理的命令序号
	events  []string // 事件日志逐行（seq|type|order|side|price|qty）
	head    uint64   // 事件哈希链头
}

// feed 顺序执行 steps，每条命令后用屏障查询排空（查询与命令共享同一环形
// 缓冲区，查询返回即此前命令全部 WAL durable 且撮合完毕）。
func feed(t *testing.T, engine *MatchingEngine, market string, steps []crashStep) {
	t.Helper()
	ctx := context.Background()
	for i, st := range steps {
		var err error
		switch {
		case st.place != nil:
			err = engine.PlaceOrder(ctx, market, st.place)
		case st.cancel != nil:
			err = engine.CancelOrder(ctx, market, st.cancel)
		case st.amend != nil:
			err = engine.AmendOrder(ctx, market, st.amend)
		}
		require.NoError(t, err, "step %d", i)
		_, err = engine.OrderBook(market).GetStats()
		require.NoError(t, err, "barrier after step %d", i)
	}
}

// shutdownStack 模拟 crash：不做新快照直接停。屏障保证已处理命令均已 durable，
// 因此这里优雅停止与真实崩溃在数据面上等价。
func shutdownStack(t *testing.T, engine *MatchingEngine, wal *persistence.WALEngine, store *persistence.EventStore) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, engine.Shutdown(ctx))
	wal.Close()
	require.NoError(t, store.Close())
}

// renderDepth 把深度响应按值渲染（指针地址不参与比较）。
func renderDepth(d *protocol.GetDepthResponse) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "update=%d asks=[", d.UpdateID)
	for _, a := range d.Asks {
		fmt.Fprintf(&sb, "%s@%s#%d ", a.Size, a.Price, a.Count)
	}
	sb.WriteString("] bids=[")
	for _, b := range d.Bids {
		fmt.Fprintf(&sb, "%s@%s#%d ", b.Size, b.Price, b.Count)
	}
	sb.WriteString("]")
	return sb.String()
}

// collect 采集最终观测面并关闭引擎/存储。
func collect(t *testing.T, engine *MatchingEngine, store *persistence.EventStore, wal *persistence.WALEngine, market, dbPath string) flowResult {
	t.Helper()

	depth, err := engine.OrderBook(market).Depth(10)
	require.NoError(t, err)
	res := flowResult{
		depth:   renderDepth(depth),
		lastSeq: engine.OrderBook(market).LastCmdSeqID(),
	}

	require.NoError(t, store.Flush())
	res.head, err = store.LastEventHash(market)
	require.NoError(t, err)

	shutdownStack(t, engine, wal, store)

	// 从落库的事件日志读回全部行
	raw, err := sql.Open("sqlite3", dbPath)
	require.NoError(t, err)
	defer raw.Close()
	rows, err := raw.Query(`SELECT seq_id, event_type, order_id, side, price, qty FROM order_book_events WHERE symbol = ? ORDER BY seq_id`, market)
	require.NoError(t, err)
	defer rows.Close()
	for rows.Next() {
		var seq uint64
		var typ, oid, price, qty string
		var side int8
		require.NoError(t, rows.Scan(&seq, &typ, &oid, &side, &price, &qty))
		res.events = append(res.events, fmt.Sprintf("%d|%s|%s|%d|%s|%s", seq, typ, oid, side, price, qty))
	}
	require.NoError(t, rows.Err())
	return res
}

// openStack 在 dir 上拉起一套 engine+WAL+EventStore。
func openStack(t *testing.T, dir string) (*MatchingEngine, *persistence.WALEngine, *persistence.EventStore, string) {
	t.Helper()
	wal, err := persistence.NewWALEngine(filepath.Join(dir, "wal"))
	require.NoError(t, err)
	dbPath := filepath.Join(dir, "events.db")
	store, err := persistence.NewEventStore(dbPath)
	require.NoError(t, err)
	engine := NewMatchingEngine(store)
	engine.SetWALEngine(wal)
	return engine, wal, store, dbPath
}

// runReference 运行无 crash 的基准流程，作为各恢复场景的对比锚。
func runReference(t *testing.T, script []crashStep) flowResult {
	t.Helper()
	dir := t.TempDir()
	market := "BTC-USDT"
	engine, wal, store, dbPath := openStack(t, dir)
	require.NoError(t, engine.CreateMarket("admin", market, ""))
	feed(t, engine, market, script)
	return collect(t, engine, store, wal, market, dbPath)
}

// runCrashScenario 在 snapAt 条命令后做快照、crashAt 条命令后模拟 crash，
// 恢复后继续跑完脚本，最后再纯恢复一次验证重复 replay 幂等。
// snapAt/crashAt 是已处理命令数（0 = 一条都没处理）。
func runCrashScenario(t *testing.T, script []crashStep, snapAt, crashAt int) flowResult {
	t.Helper()
	dir := t.TempDir()
	snapDir := filepath.Join(dir, "snap")
	market := "BTC-USDT"

	engine, wal, store, dbPath := openStack(t, dir)
	require.NoError(t, engine.CreateMarket("admin", market, ""))

	// 1. 喂到 crash 点，途中在 snapAt 处做快照
	feed(t, engine, market, script[:snapAt])
	_, err := engine.TakeSnapshot(snapDir)
	require.NoError(t, err)
	feed(t, engine, market, script[snapAt:crashAt])

	// 2. 模拟 crash
	shutdownStack(t, engine, wal, store)

	// 3. 重启 + 从快照/WAL 恢复，继续喂剩余命令
	engine2, wal2, store2, _ := openStack(t, dir)
	_, err = engine2.RestoreFromSnapshot(snapDir)
	require.NoError(t, err)
	feed(t, engine2, market, script[crashAt:])

	res := collect(t, engine2, store2, wal2, market, dbPath)

	// 4. 重复 replay 幂等：不喂新命令再恢复一次——事件不得重复、不得断链、
	// 链头与命令序号必须原地不变
	engine3, wal3, store3, _ := openStack(t, dir)
	_, err = engine3.RestoreFromSnapshot(snapDir)
	require.NoError(t, err)
	require.NoError(t, store3.Flush())
	head2, err := store3.LastEventHash(market)
	require.NoError(t, err)
	assert.Equal(t, res.head, head2, "second restore must reproduce the same chain head")
	assert.Equal(t, int64(0), store3.MismatchCount(), "replayed events must not diverge")
	assert.Equal(t, res.lastSeq, engine3.OrderBook(market).LastCmdSeqID())
	shutdownStack(t, engine3, wal3, store3)

	return res
}

// TestCrashRecovery 在多个 crash/快照组合下验证恢复结果与无 crash 基准一致。
func TestCrashRecovery(t *testing.T) {
	script := crashScript("BTC-USDT")
	reference := runReference(t, script)
	require.Len(t, reference.events, 14, "script should produce 14 events")

	scenarios := map[string]struct{ snapAt, crashAt int }{
		"空快照+中途crash（全量replay）": {snapAt: 0, crashAt: 5},
		"快照后crash（快照+尾部replay）": {snapAt: 7, crashAt: 9},
		"crash紧挨快照（尾部为空）":       {snapAt: 11, crashAt: 11},
		"中段快照+crash":            {snapAt: 3, crashAt: 8},
	}

	for name, sc := range scenarios {
		t.Run(name, func(t *testing.T) {
			got := runCrashScenario(t, script, sc.snapAt, sc.crashAt)
			assert.Equal(t, reference.depth, got.depth, "depth mismatch")
			assert.Equal(t, reference.lastSeq, got.lastSeq, "lastCmdSeqID mismatch")
			assert.Equal(t, reference.events, got.events, "event journal mismatch")
			assert.Equal(t, reference.head, got.head, "event chain head mismatch")
		})
	}
}
