package evals

import (
	"database/sql"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// insertRun 直接插一条 analysis_run，返回 runID（feedback 只依赖 run 存在，
// 不需要真跑 agent）。
func insertRun(t *testing.T, db *sql.DB, question, conclusion string) int64 {
	t.Helper()
	res, err := db.Exec(
		`INSERT INTO analysis_run (question, plan_json, conclusion, status, created_at)
		 VALUES (?, '', ?, 'ok', 1)`, question, conclusion)
	require.NoError(t, err)
	id, err := res.LastInsertId()
	require.NoError(t, err)
	return id
}

// TestFeedbackLifecycle：正常记录 → 查询 → 聚合。
func TestFeedbackLifecycle(t *testing.T) {
	db := newEvalsDB(t)

	run1 := insertRun(t, db, "成交量为什么降？", "结论1")
	run2 := insertRun(t, db, "撤单异常吗？", "结论2")
	run3 := insertRun(t, db, "价差呢？", "结论3")

	require.NoError(t, RecordFeedback(db, run1, -1, "plan_wrong"))
	require.NoError(t, RecordFeedback(db, run2, -1, "conclusion_overreach"))
	require.NoError(t, RecordFeedback(db, run2, 1, "other")) // 好评不入 bad case
	require.NoError(t, RecordFeedback(db, run3, -1, "plan_wrong"))

	bads, err := ListBadCases(db)
	require.NoError(t, err)
	require.Len(t, bads, 3)
	// 倒序：最新反馈在前
	assert.Equal(t, run3, bads[0].RunID)
	assert.Equal(t, run1, bads[2].RunID)
	assert.Equal(t, "撤单异常吗？", bads[1].Question)
	assert.Equal(t, "结论2", bads[1].Conclusion)
	assert.Equal(t, "conclusion_overreach", bads[1].Reason)

	summary, err := BadCaseSummary(db)
	require.NoError(t, err)
	assert.Equal(t, map[string]int{"plan_wrong": 2, "conclusion_overreach": 1}, summary)
}

// TestRecordFeedbackValidation：非法 score、未知 reason、不存在 runID。
func TestRecordFeedbackValidation(t *testing.T) {
	db := newEvalsDB(t)
	runID := insertRun(t, db, "q", "c")

	assert.ErrorContains(t, RecordFeedback(db, runID, 0, "other"), "score must be 1 or -1")
	assert.ErrorContains(t, RecordFeedback(db, runID, 5, "other"), "score must be 1 or -1")
	assert.ErrorContains(t, RecordFeedback(db, runID, -1, "llm_bad"), "unknown reason")
	assert.ErrorContains(t, RecordFeedback(db, 999, -1, "other"), "not found")

	// 三条错误路径都不能落脏数据
	var n int
	require.NoError(t, db.QueryRow(`SELECT COUNT(*) FROM answer_feedback`).Scan(&n))
	assert.Equal(t, 0, n)
}
