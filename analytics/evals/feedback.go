package evals

import (
	"database/sql"
	"fmt"
	"time"
)

// feedbackReasons 是预设归因标签：每个标签对应要修的那一层，
// 让 bad case 聚类后直接指导修复方向，而不是一堆自由文本。
var feedbackReasons = map[string]bool{
	"intent_wrong":         true, // 意图理解错 → 修规划 prompt
	"capability_missing":   true, // 目录里没有能回答的工具 → 修 tools
	"plan_wrong":           true, // 计划编排错 → 修校验/降级模板
	"data_wrong":           true, // 数字本身不对 → 修 store/聚合
	"conclusion_overreach": true, // 结论超出数据支持 → 修 grounding/结论 prompt
	"other":                true,
}

// RecordFeedback 记录一次问答反馈。score 只接受 1/-1；reason 必须是预设
// 标签；runID 必须存在于 analysis_run（反馈必须挂在一次真实留痕的 run 上，
// 否则 bad case 无法回放）。
func RecordFeedback(db *sql.DB, runID int64, score int, reason string) error {
	if score != 1 && score != -1 {
		return fmt.Errorf("evals: score must be 1 or -1, got %d", score)
	}
	if !feedbackReasons[reason] {
		return fmt.Errorf("evals: unknown reason %q (intent_wrong|capability_missing|plan_wrong|data_wrong|conclusion_overreach|other)", reason)
	}
	var n int
	if err := db.QueryRow(`SELECT COUNT(1) FROM analysis_run WHERE id = ?`, runID).Scan(&n); err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("evals: analysis_run %d not found", runID)
	}
	_, err := db.Exec(
		`INSERT INTO answer_feedback (run_id, score, reason, created_at) VALUES (?,?,?,?)`,
		runID, score, reason, time.Now().Unix(),
	)
	return err
}

// BadCase 是一条差评反馈联表带出的完整现场。
type BadCase struct {
	RunID      int64
	Question   string
	Conclusion string
	Reason     string
	CreatedAt  int64
}

// ListBadCases 返回全部差评（score=-1），按反馈时间倒序（同秒按反馈 id
// 倒序，保证确定性）。
func ListBadCases(db *sql.DB) ([]BadCase, error) {
	rows, err := db.Query(
		`SELECT f.run_id, r.question, r.conclusion, f.reason, f.created_at
		 FROM answer_feedback f JOIN analysis_run r ON r.id = f.run_id
		 WHERE f.score = -1
		 ORDER BY f.created_at DESC, f.id DESC`,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []BadCase
	for rows.Next() {
		var b BadCase
		if err := rows.Scan(&b.RunID, &b.Question, &b.Conclusion, &b.Reason, &b.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

// BadCaseSummary 按归因标签聚合差评分组——"bad case 聚类 → 回流修哪层"
// 的周报视图。
func BadCaseSummary(db *sql.DB) (map[string]int, error) {
	rows, err := db.Query(
		`SELECT reason, COUNT(*) FROM answer_feedback WHERE score = -1 GROUP BY reason`,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[string]int)
	for rows.Next() {
		var reason string
		var n int
		if err := rows.Scan(&reason, &n); err != nil {
			return nil, err
		}
		out[reason] = n
	}
	return out, rows.Err()
}
