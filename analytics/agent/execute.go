package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"orderbook-wal-lab/analytics/tools"
)

// Executor 按拓扑分层执行计划：层内顺序执行（v1 不并发），每步先把参数
// 里的 {{Sx.field}} 引用从已产出的 outputs 中解析成实参，再调工具。
// 任何一步失败即整 run 失败——半成品结论比明确失败更危险。
type Executor struct {
	cat *tools.Catalog
	tr  *tracer
}

// NewExecutor 构造执行器。trace 记录走 tr（step_run 逐步落库）。
func NewExecutor(cat *tools.Catalog, tr *tracer) *Executor {
	return &Executor{cat: cat, tr: tr}
}

// Execute 执行整个计划，返回 stepID -> 输出 的映射。
func (e *Executor) Execute(ctx context.Context, runID int64, plan []PlanStep) (map[string]map[string]string, error) {
	layers, err := topoLayers(plan)
	if err != nil {
		return nil, err
	}

	outputs := make(map[string]map[string]string, len(plan))
	for _, layer := range layers {
		for _, step := range layer {
			tool, ok := e.cat.Get(step.Tool)
			if !ok {
				// Validate 已保证白名单，这里是独立调用（如模板）的防御
				return nil, fmt.Errorf("agent: step %s: unknown tool %q", step.ID, step.Tool)
			}

			params, err := resolveParams(step, outputs)
			var out map[string]string
			if err == nil {
				out, err = tool.Exec(ctx, params)
			}

			// 无论成败都留痕：params_json 是解析后的实参（数字以值的形式
			// 留档，可追溯当时到底查了什么）
			status := "ok"
			var outJSON []byte
			if err != nil {
				status = "failed"
				outJSON, _ = json.Marshal(map[string]string{"error": err.Error()})
			} else {
				outJSON, _ = json.Marshal(out)
			}
			paramsJSON, _ := json.Marshal(params)
			if rerr := e.tr.recordStep(runID, step.ID, step.Tool, string(paramsJSON), string(outJSON), status); rerr != nil {
				return nil, fmt.Errorf("agent: record step %s: %w", step.ID, rerr)
			}
			if err != nil {
				return nil, fmt.Errorf("agent: step %s (%s): %w", step.ID, step.Tool, err)
			}
			outputs[step.ID] = out
		}
	}
	return outputs, nil
}

// resolveParams 把参数里的输出引用替换为实参。引用缺失（步骤无输出或
// 字段不存在）是执行期错误——Validate 只能查步骤名，字段要跑完才知道。
func resolveParams(step PlanStep, outputs map[string]map[string]string) (map[string]string, error) {
	resolved := make(map[string]string, len(step.Params))
	for k, v := range step.Params {
		var rerr error
		nv := refRe.ReplaceAllStringFunc(v, func(m string) string {
			sub := refRe.FindStringSubmatch(m)
			src, ok := outputs[sub[1]]
			if !ok {
				rerr = fmt.Errorf("step %s param %q: %s has no output", step.ID, k, m)
				return m
			}
			val, ok := src[sub[2]]
			if !ok {
				rerr = fmt.Errorf("step %s param %q: %s has no field %q", step.ID, k, m, sub[2])
				return m
			}
			return val
		})
		if rerr != nil {
			return nil, rerr
		}
		resolved[k] = nv
	}
	return resolved, nil
}

// topoLayers 把计划按依赖关系分层（Kahn）：同层无相互依赖，层内保持
// 计划中的书写顺序（确定性）。有环或依赖缺失报错。
func topoLayers(plan []PlanStep) ([][]PlanStep, error) {
	idx := make(map[string]int, len(plan))
	for i, s := range plan {
		idx[s.ID] = i
	}
	indeg := make([]int, len(plan))
	dependents := make([][]int, len(plan))
	for i, s := range plan {
		for _, d := range s.DependsOn {
			j, ok := idx[d]
			if !ok {
				return nil, fmt.Errorf("agent: step %s: unknown dependency %q", s.ID, d)
			}
			indeg[i]++
			dependents[j] = append(dependents[j], i)
		}
	}

	var ready []int
	for i := range plan {
		if indeg[i] == 0 {
			ready = append(ready, i)
		}
	}
	var layers [][]PlanStep
	done := 0
	for len(ready) > 0 {
		layer := make([]PlanStep, 0, len(ready))
		var next []int
		for _, i := range ready {
			layer = append(layer, plan[i])
			for _, j := range dependents[i] {
				indeg[j]--
				if indeg[j] == 0 {
					next = append(next, j)
				}
			}
		}
		sort.Ints(next) // 层内保持计划书写顺序
		layers = append(layers, layer)
		done += len(layer)
		ready = next
	}
	if done != len(plan) {
		return nil, errors.New("agent: plan has a dependency cycle")
	}
	return layers, nil
}
