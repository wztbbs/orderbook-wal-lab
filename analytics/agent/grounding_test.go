package agent

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestGroundAllGrounded：结论数字全部能在查询结果中找到 → 原样返回。
func TestGroundAllGrounded(t *testing.T) {
	outputs := map[string]map[string]string{
		"S1": {"volume_v1": "1500", "volume_v2": "1000", "volume_pct_change": "50"},
	}
	conclusion, ungrounded := Ground("成交额从 1000 升至 1500，涨幅 50%。", outputs)
	assert.Equal(t, "成交额从 1000 升至 1500，涨幅 50%。", conclusion)
	assert.Empty(t, ungrounded)
}

// TestGroundHallucinated：混入幻觉数字 → 原文保留，末尾附加警告段并列出。
func TestGroundHallucinated(t *testing.T) {
	outputs := map[string]map[string]string{
		"S1": {"volume_v1": "1500", "volume_v2": "1000"},
	}
	conclusion, ungrounded := Ground("成交额 1500，较基线 1000 上升，约是隔壁市场的 3 倍。", outputs)
	assert.Contains(t, conclusion, "成交额 1500") // 原文不动
	assert.Contains(t, conclusion, "⚠️ 以下数字未能追溯到查询结果：3")
	assert.Equal(t, []string{"3"}, ungrounded)
}

// TestGroundFormats：小数、千分位逗号、负数的匹配。
func TestGroundFormats(t *testing.T) {
	outputs := map[string]map[string]string{
		"S1": {"cancel_rate": "0.75", "volume_v1": "1500", "volume_delta": "-0.5"},
	}

	// 小数原样命中
	c, u := Ground("撤单率 0.75。", outputs)
	assert.Empty(t, u)
	assert.NotContains(t, c, "⚠️")

	// 千分位写法归一后命中 "1500"
	c, u = Ground("成交额 1,500。", outputs)
	assert.Empty(t, u)
	assert.NotContains(t, c, "⚠️")

	// 负数命中 "-0.5"
	_, u = Ground("笔数变化 -0.5。", outputs)
	assert.Empty(t, u)

	// 千分位但库里没有 → 未接地
	_, u = Ground("成交额 9,999。", outputs)
	assert.Equal(t, []string{"9999"}, u)
}

// TestGroundDuplicateUngrounded：同一个幻觉数字出现多次只列一次。
func TestGroundDuplicateUngrounded(t *testing.T) {
	outputs := map[string]map[string]string{"S1": {"v": "1"}}
	_, ungrounded := Ground("a 42 b 42 c", outputs)
	assert.Equal(t, []string{"42"}, ungrounded)
}
