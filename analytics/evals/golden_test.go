package evals

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"orderbook-wal-lab/analytics/agent"
	"orderbook-wal-lab/analytics/store"
	"orderbook-wal-lab/analytics/tools"
)

// 测试库与 analytics 其它测试同惯例：落在工程根 data/ 下，用例前整文件删除。
const testEvalsDB = "../../data/analytics_evals_test.db"

// newEvalsDB 开一个全新测试库（golden runner 的每个用例都要干净起点）。
func newEvalsDB(t *testing.T) *sql.DB {
	t.Helper()
	dir := filepath.Dir(testEvalsDB)
	require.NoError(t, os.MkdirAll(dir, 0o755))
	for _, p := range []string{testEvalsDB, testEvalsDB + "-journal", testEvalsDB + "-wal", testEvalsDB + "-shm"} {
		if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
			require.NoError(t, err)
		}
	}
	db, err := store.OpenDB(testEvalsDB)
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	return db
}

// TestGolden 是发版门禁：五个黄金用例离线、确定、全链路。
func TestGolden(t *testing.T) {
	RunGolden(t, goldenCases, func(t *testing.T) *sql.DB {
		db := newEvalsDB(t)
		seedGolden(t, db)
		return db
	})
}

// TestGoldenLive 是真实 LLM 冒烟（默认跳过）：只断言链路跑通且 trace
// 完整，不断言具体数字（真实模型的措辞与计划不保证逐字稳定）。
// ANALYTICS_EVAL_LIVE=1 且配置好 ANALYTICS_LLM_* 环境变量后启用。
func TestGoldenLive(t *testing.T) {
	if os.Getenv("ANALYTICS_EVAL_LIVE") != "1" {
		t.Skip("set ANALYTICS_EVAL_LIVE=1 to run live LLM smoke")
	}

	db := newEvalsDB(t)
	seedGolden(t, db)
	a := agent.NewAgent(db, tools.NewCatalog(db), agent.NewOpenAIClient())

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	_, runID, err := a.Ask(ctx, "BTC-USDT 昨天成交量为什么下降？")
	require.NoError(t, err)

	var status string
	require.NoError(t, db.QueryRow(`SELECT status FROM analysis_run WHERE id = ?`, runID).Scan(&status))
	assert.Equal(t, "ok", status)

	var steps int
	require.NoError(t, db.QueryRow(`SELECT COUNT(*) FROM step_run WHERE run_id = ?`, runID).Scan(&steps))
	assert.Greater(t, steps, 0, "live run must record step traces")
}
