package agent

import (
	"database/sql"
	"time"
)

// tracer 把每次提问与每步执行落库留痕。run 先以 status='running' 插入
// （进程中途崩了也留有现场），结束时 finishRun 更新为终态。
type tracer struct {
	db *sql.DB
}

// 终态取值：
//   ok / ok_with_ungrounded  结论已产出（后者有未接地数字，见结论末尾警告段）
//   refused                  动态规划失败且问题不适配降级模板，明确拒答
//   exec_failed              计划执行中途失败（某步工具报错）
//   llm_failed               结论生成调用失败

func (t *tracer) startRun(question string) (int64, error) {
	res, err := t.db.Exec(
		`INSERT INTO analysis_run (question, plan_json, conclusion, status, created_at)
		 VALUES (?, '', '', 'running', ?)`,
		question, time.Now().Unix(),
	)
	if err != nil {
		return 0, err
	}
	return res.LastInsertId()
}

func (t *tracer) finishRun(runID int64, planJSON, status, conclusion string) error {
	_, err := t.db.Exec(
		`UPDATE analysis_run SET plan_json = ?, status = ?, conclusion = ? WHERE id = ?`,
		planJSON, status, conclusion, runID,
	)
	return err
}

func (t *tracer) recordStep(runID int64, stepID, tool, paramsJSON, outputJSON, status string) error {
	_, err := t.db.Exec(
		`INSERT INTO step_run (run_id, step_id, tool, params_json, output_json, status, created_at)
		 VALUES (?,?,?,?,?,?,?)`,
		runID, stepID, tool, paramsJSON, outputJSON, status, time.Now().Unix(),
	)
	return err
}
