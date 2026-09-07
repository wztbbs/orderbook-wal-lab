package agent

import (
	"regexp"
	"strings"
)

// numRe 提取结论文本中的十进制数字：整数/小数，容忍千分位逗号
// （"1,500" 归一为 "1500" 再匹配）。
var numRe = regexp.MustCompile(`-?[0-9][0-9,]*(?:\.[0-9]+)?`)

// Ground 校验结论里的每个数字都能追溯回某步查询结果（字符串子串匹配，
// 比较前去掉千分位逗号）。这是"数字不经 LLM"的最后一道闸：LLM 写结论时
// 可能编造或转述错数字，凡对不上查询结果的数字都列入 ungrounded。
//
// 有未接地数字时不改结论原文，而是在末尾附加警告段——保留原文可审计
// （lab 阶段排障要看 LLM 到底写了什么），比静默剔除更有诊断价值。
func Ground(conclusion string, outputs map[string]map[string]string) (string, []string) {
	nums := numRe.FindAllString(conclusion, -1)
	var ungrounded []string
	seen := make(map[string]bool)
	for _, n := range nums {
		norm := strings.ReplaceAll(n, ",", "")
		if groundedIn(norm, outputs) {
			continue
		}
		if !seen[norm] {
			seen[norm] = true
			ungrounded = append(ungrounded, norm)
		}
	}
	if len(ungrounded) > 0 {
		conclusion += "\n\n⚠️ 以下数字未能追溯到查询结果：" + strings.Join(ungrounded, "、")
	}
	return conclusion, ungrounded
}

// groundedIn 检查数字是否原样出现在任一步骤的任一输出值里。
func groundedIn(num string, outputs map[string]map[string]string) bool {
	for _, out := range outputs {
		for _, v := range out {
			if strings.Contains(v, num) {
				return true
			}
		}
	}
	return false
}
