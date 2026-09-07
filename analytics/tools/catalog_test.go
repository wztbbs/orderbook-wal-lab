package tools

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func nopExec(ctx context.Context, args map[string]string) (map[string]string, error) {
	return map[string]string{}, nil
}

func validTool(name string) ToolDef {
	return ToolDef{
		Name:        name,
		Description: "test tool",
		Params:      []ParamDef{{Name: "market", Type: "string", Required: true, Description: "市场"}},
		Exec:        nopExec,
	}
}

// TestCatalogRegisterSelfCheck：注册期自检——重复注册、缺 Exec、参数定义
// 不完整都必须 panic（启动期暴露）。
func TestCatalogRegisterSelfCheck(t *testing.T) {
	c := &Catalog{tools: make(map[string]ToolDef)}
	c.Register(validTool("a"))

	assert.Panics(t, func() { c.Register(validTool("a")) }, "duplicate name must panic")

	assert.Panics(t, func() {
		bad := validTool("b")
		bad.Exec = nil
		c.Register(bad)
	}, "nil Exec must panic")

	assert.Panics(t, func() {
		bad := validTool("c")
		bad.Params = []ParamDef{{Name: "", Type: "string"}}
		c.Register(bad)
	}, "empty param name must panic")

	assert.Panics(t, func() {
		bad := validTool("d")
		bad.Params = []ParamDef{{Name: "x", Type: ""}}
		c.Register(bad)
	}, "empty param type must panic")

	assert.Panics(t, func() {
		bad := validTool("e")
		bad.Params = []ParamDef{{Name: "x", Type: "int"}, {Name: "x", Type: "int"}}
		c.Register(bad)
	}, "duplicate param name must panic")

	assert.Panics(t, func() {
		bad := validTool("")
		c.Register(bad)
	}, "empty tool name must panic")
}

// TestNewCatalogContents：v1 目录恰好包含六个工具，List 按名称排序。
func TestNewCatalogContents(t *testing.T) {
	db := newTestDB(t)
	c := NewCatalog(db)

	want := []string{
		"book_quality_series",
		"compare_baseline",
		"confirm_metric_change",
		"factor_decompose",
		"top_drilldown",
		"user_behavior_profile",
	}
	list := c.List()
	require.Len(t, list, len(want))
	for i, name := range want {
		assert.Equal(t, name, list[i].Name)
		tool, ok := c.Get(name)
		require.True(t, ok)
		require.NotEmpty(t, tool.Params, "tool %s must declare params", name)
	}

	_, ok := c.Get("nope")
	assert.False(t, ok)
}

// TestExecMissingParam：缺必填参数返回可修复错误而非 panic。
func TestExecMissingParam(t *testing.T) {
	db := newTestDB(t)
	c := NewCatalog(db)
	tool, ok := c.Get("confirm_metric_change")
	require.True(t, ok)

	_, err := tool.Exec(context.Background(), map[string]string{"market": "BTC-USDT"})
	assert.ErrorContains(t, err, "missing required param")
}
