package trae

import "unicode/utf8"

// resumePromptClipMarker 续聊增量超预算时原位插入的省略标记（插在最前与最后保留段之间，不打乱顺序）。
const resumePromptClipMarker = "\n\n...[resume input truncated]...\n\n"

// fitResumePromptToBudget 为服务端续聊（resume）的增量 prompt 做用户消息字段 JSON 字节预算保护。
// 与全量重放同口径：上游卡的是 user_input / user_message 字段序列化后的 JSON 字节，含分片包装与转义。
// base 为未追加协议规则尾缀的正文基底；buildWith 把基底转成最终发给上游的 prompt 文本（与最终 body 一致）；
// measureField 接收最终 prompt 文本，返回用真实构造函数生成的字段 JSON 字节数（包含 query/分片/图片开销）。
// 未超预算原样返回 base、false；超预算时按“保前 1/4 + 原位省略标记 + 保后 3/4”二分最大可保留量，
// 优先保住末尾最新用户输入，并保证返回值仍经 buildWith 后满足 measureField <= budgetBytes。
func fitResumePromptToBudget(base string, budgetBytes int, buildWith func(string) string, measureField func(string) int) (string, bool) {
	if budgetBytes <= 0 || buildWith == nil || measureField == nil {
		return base, false
	}
	if measureField(buildWith(base)) <= budgetBytes {
		return base, false
	}
	runes := []rune(base)
	markerRunes := utf8.RuneCountInString(resumePromptClipMarker)
	clip := func(keep int) string {
		if keep <= markerRunes+2 {
			return resumePromptClipMarker
		}
		if keep >= len(runes) {
			return base
		}
		bodyKeep := keep - markerRunes
		head := bodyKeep / 4
		tail := bodyKeep - head
		return string(runes[:head]) + resumePromptClipMarker + string(runes[len(runes)-tail:])
	}
	lo, hi := 0, len(runes)-1
	best := clip(0)
	for lo <= hi {
		mid := (lo + hi) / 2
		cand := clip(mid)
		if measureField(buildWith(cand)) <= budgetBytes {
			best = cand
			lo = mid + 1
		} else {
			hi = mid - 1
		}
	}
	// 兜底：若因非单调字节比导致 best 仍超预算，继续按 ×9/10 收缩直到落入预算。
	for measureField(buildWith(best)) > budgetBytes {
		bestRunes := []rune(best)
		if len(bestRunes) <= 1 {
			best = ""
			break
		}
		best = string(bestRunes[:len(bestRunes)*9/10])
	}
	return best, true
}
