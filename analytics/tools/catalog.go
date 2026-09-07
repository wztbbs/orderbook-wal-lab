// Package tools 是 analytics 的确定性能力目录：分析 agent 规划时可用的
// 全部取数能力白名单。每个工具都是对影子统计表（analytics.db）的只读
// SQL 查询，数字在代码内用 udecimal 精确计算，输入输出一律
// map[string]string（十进制用字符串）——数字永不经 LLM 之手，LLM 只
// 负责选择与串联工具、解释工具返回的数字。
//
// 注册即自检：名称唯一、参数定义完整、Exec 非 nil，违规在构造期 panic
// （启动期暴露，而非等到 agent 调用时才炸）。
package tools

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strconv"

	"github.com/quagmt/udecimal"
)

// ParamDef 描述一个工具参数（给 LLM 规划时看的契约）。
type ParamDef struct {
	Name        string
	Type        string // "string" | "int" | "unix_seconds"，仅作契约说明，入参统一是字符串
	Required    bool
	Description string
}

// ToolDef 是一个确定性取数工具：名称 + 给 LLM 看的描述与参数契约 + 执行体。
// Exec 的输入输出都是 map[string]string；十进制一律用 udecimal 字符串。
type ToolDef struct {
	Name        string
	Description string
	Params      []ParamDef
	Exec        func(ctx context.Context, args map[string]string) (map[string]string, error)
}

// Catalog 是工具注册表，agent 规划的唯一能力供给。
type Catalog struct {
	tools map[string]ToolDef
}

// NewCatalog 构造目录并注册全部 v1 工具。db 是 analytics.db 的只读连接
// （store.OpenDB 打开），工具内部全部只读 SQL。
func NewCatalog(db *sql.DB) *Catalog {
	c := &Catalog{tools: make(map[string]ToolDef)}
	c.Register(newConfirmMetricChange(db))
	c.Register(newFactorDecompose(db))
	c.Register(newTopDrilldown(db))
	c.Register(newUserBehaviorProfile(db))
	c.Register(newCompareBaseline(db))
	c.Register(newBookQualitySeries(db))
	return c
}

// Register 注册一个工具，注册时自检：名称非空且唯一、Exec 非 nil、
// 参数定义完整（名称/类型非空、不重复）。自检失败 panic——目录是 agent
// 规划的地基，带病的工具必须在启动期暴露。
func (c *Catalog) Register(t ToolDef) {
	if t.Name == "" {
		panic("tools: register tool with empty name")
	}
	if t.Exec == nil {
		panic(fmt.Sprintf("tools: tool %q has nil Exec", t.Name))
	}
	seen := make(map[string]bool, len(t.Params))
	for _, p := range t.Params {
		if p.Name == "" || p.Type == "" {
			panic(fmt.Sprintf("tools: tool %q has incomplete param def", t.Name))
		}
		if seen[p.Name] {
			panic(fmt.Sprintf("tools: tool %q has duplicate param %q", t.Name, p.Name))
		}
		seen[p.Name] = true
	}
	if _, dup := c.tools[t.Name]; dup {
		panic(fmt.Sprintf("tools: duplicate tool %q", t.Name))
	}
	c.tools[t.Name] = t
}

// Get 按名称取工具。
func (c *Catalog) Get(name string) (ToolDef, bool) {
	t, ok := c.tools[name]
	return t, ok
}

// List 返回按名称排序的全部工具（确定性顺序，供拼 prompt）。
func (c *Catalog) List() []ToolDef {
	out := make([]ToolDef, 0, len(c.tools))
	for _, t := range c.tools {
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// ---------------------------------------------------------------------------
// 参数解析与输出助手（供各工具 Exec 使用）
// ---------------------------------------------------------------------------

// checkParams 校验必填参数齐全，缺失时返回面向 LLM 的可修复错误。
func checkParams(t ToolDef, args map[string]string) error {
	for _, p := range t.Params {
		if p.Required {
			if _, ok := args[p.Name]; !ok {
				return fmt.Errorf("tools: %s: missing required param %q", t.Name, p.Name)
			}
		}
	}
	return nil
}

// argInt64 解析整数参数。
func argInt64(tool string, args map[string]string, name string) (int64, error) {
	v, err := strconv.ParseInt(args[name], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("tools: %s: param %q must be an integer, got %q", tool, name, args[name])
	}
	return v, nil
}

// argWindow 解析一对时间窗参数（Unix 秒，左闭右开 [start, end)）。
func argWindow(tool string, args map[string]string, startKey, endKey string) (int64, int64, error) {
	start, err := argInt64(tool, args, startKey)
	if err != nil {
		return 0, 0, err
	}
	end, err := argInt64(tool, args, endKey)
	if err != nil {
		return 0, 0, err
	}
	if end <= start {
		return 0, 0, fmt.Errorf("tools: %s: window [%s, %s) must satisfy end > start", tool, startKey, endKey)
	}
	return start, end, nil
}

// decStr 渲染十进制供输出；零值输出 "0"。
func decStr(d udecimal.Decimal) string {
	if d.IsZero() {
		return "0"
	}
	return d.String()
}

// putChange 输出一组环比字段：prefix_v1 / prefix_v2 / prefix_delta /
// prefix_pct_change（百分比，delta/v2*100）。v2 为零时 pct 无法定义：
// 输出空串并置 prefix_delta_only=true，由调用方（最终是 LLM）如实表述。
func putChange(out map[string]string, prefix string, v1, v2 udecimal.Decimal) {
	out[prefix+"_v1"] = decStr(v1)
	out[prefix+"_v2"] = decStr(v2)
	delta := v1.Sub(v2)
	out[prefix+"_delta"] = decStr(delta)
	if v2.IsZero() {
		out[prefix+"_pct_change"] = ""
		out[prefix+"_delta_only"] = "true"
		return
	}
	pct, err := delta.Div(v2)
	if err != nil {
		out[prefix+"_pct_change"] = ""
		out[prefix+"_delta_only"] = "true"
		return
	}
	out[prefix+"_pct_change"] = decStr(pct.Mul64(100))
}
