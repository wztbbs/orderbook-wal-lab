package agent

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"orderbook-wal-lab/analytics/store"
	"orderbook-wal-lab/analytics/tools"
)

// 测试库与 analytics 其它测试同惯例：落在工程根 data/ 下，用例前整文件删除。
const testAgentDB = "../../data/analytics_agent_test.db"

// 种子窗口（Unix 秒）：W2 = [B, B+3600)，W1 = [B+3600, B+7200)。
const seedBase = int64(1_700_000_040)

func i2s(v int64) string { return strconv.FormatInt(v, 10) }

// newAgentTestDB 打开灌好种子数据的测试库，返回 (db, catalog)。
func newAgentTestDB(t *testing.T) (*sql.DB, *tools.Catalog) {
	t.Helper()
	dir := filepath.Dir(testAgentDB)
	require.NoError(t, os.MkdirAll(dir, 0o755))
	for _, p := range []string{testAgentDB, testAgentDB + "-journal", testAgentDB + "-wal", testAgentDB + "-shm"} {
		if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
			require.NoError(t, err)
		}
	}
	db, err := store.OpenDB(testAgentDB)
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })

	_, err = db.Exec(`INSERT INTO market_stats (market_id, bucket_start, trade_count, volume_quote, open_count, cancel_count)
		VALUES ('BTC-USDT', ?, 5, '1000', 10, 3)`, seedBase)
	require.NoError(t, err)
	_, err = db.Exec(`INSERT INTO market_stats (market_id, bucket_start, trade_count, volume_quote, open_count, cancel_count)
		VALUES ('BTC-USDT', ?, 10, '1500', 20, 6)`, seedBase+3600)
	require.NoError(t, err)

	return db, tools.NewCatalog(db)
}

// confirmPlan 是跑种子库的最小计划：S1 环比，S2 用引用拿 S1 的 market。
func confirmPlan() []PlanStep {
	return []PlanStep{
		{
			ID:   "S1",
			Tool: "confirm_metric_change",
			Params: map[string]string{
				"market": "BTC-USDT", "metric": "volume",
				"t1_start": i2s(seedBase + 3600), "t1_end": i2s(seedBase + 7200),
				"t2_start": i2s(seedBase), "t2_end": i2s(seedBase + 3600),
			},
		},
		{
			ID:   "S2",
			Tool: "book_quality_series",
			Params: map[string]string{
				"market":  "{{S1.market}}", // 引用先序步骤的输出
				"t_start": i2s(seedBase + 3600), "t_end": i2s(seedBase + 7200),
			},
			DependsOn: []string{"S1"},
		},
	}
}

// TestExecuteHappyPath：真实工具 + 种子库，断言输出与引用解析、step_run 留痕。
func TestExecuteHappyPath(t *testing.T) {
	db, cat := newAgentTestDB(t)
	tr := &tracer{db: db}
	runID, err := tr.startRun("测试执行")
	require.NoError(t, err)

	exec := NewExecutor(cat, tr)
	outputs, err := exec.Execute(context.Background(), runID, confirmPlan())
	require.NoError(t, err)

	// S1 真实查询结果
	assert.Equal(t, "1500", outputs["S1"]["volume_v1"])
	assert.Equal(t, "1000", outputs["S1"]["volume_v2"])
	assert.Equal(t, "50", outputs["S1"]["volume_pct_change"])
	// S2 引用 {{S1.market}} 解析成 BTC-USDT 后执行（窗口内无快照）
	assert.Equal(t, "0", outputs["S2"]["sample_count"])

	// step_run 两行，params_json 是解析后的实参
	rows, err := db.Query(`SELECT step_id, tool, params_json, status FROM step_run WHERE run_id = ? ORDER BY id`, runID)
	require.NoError(t, err)
	defer rows.Close()
	type stepRow struct{ id, tool, params, status string }
	var got []stepRow
	for rows.Next() {
		var r stepRow
		require.NoError(t, rows.Scan(&r.id, &r.tool, &r.params, &r.status))
		got = append(got, r)
	}
	require.Len(t, got, 2)
	assert.Equal(t, "S1", got[0].id)
	assert.Equal(t, "S2", got[1].id)
	assert.Equal(t, "ok", got[0].status)
	assert.Contains(t, got[1].params, `"market":"BTC-USDT"`, "引用必须已解析为实参")
	assert.NotContains(t, got[1].params, "{{S1.market}}")
}

// TestExecuteStepFailure：任一步失败即整 run 失败，失败步留痕 status=failed。
func TestExecuteStepFailure(t *testing.T) {
	db, cat := newAgentTestDB(t)
	tr := &tracer{db: db}
	runID, err := tr.startRun("失败场景")
	require.NoError(t, err)

	plan := confirmPlan()
	plan[0].Params["metric"] = "turnover" // 未知指标，工具报错

	exec := NewExecutor(cat, tr)
	_, err = exec.Execute(context.Background(), runID, plan)
	require.Error(t, err)
	assert.ErrorContains(t, err, "S1")

	// S1 失败留痕，S2 未执行
	var statuses []string
	rows, err := db.Query(`SELECT status FROM step_run WHERE run_id = ? ORDER BY id`, runID)
	require.NoError(t, err)
	defer rows.Close()
	for rows.Next() {
		var s string
		require.NoError(t, rows.Scan(&s))
		statuses = append(statuses, s)
	}
	assert.Equal(t, []string{"failed"}, statuses)
}

// TestExecuteBadReference：引用了不存在的字段 → 执行期错误。
func TestExecuteBadReference(t *testing.T) {
	db, cat := newAgentTestDB(t)
	tr := &tracer{db: db}
	runID, err := tr.startRun("坏引用")
	require.NoError(t, err)

	plan := confirmPlan()
	plan[1].Params["market"] = "{{S1.no_such_field}}"

	exec := NewExecutor(cat, tr)
	_, err = exec.Execute(context.Background(), runID, plan)
	assert.ErrorContains(t, err, "no field")
}
