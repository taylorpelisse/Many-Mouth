package trae

import (
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/many-mouth/many-mouth/internal/backends/trae/upstream"
	"github.com/many-mouth/many-mouth/internal/core/model"
)

const (
	// replayFoldMinRunes 只折叠超过 1500 runes 的旧消息正文，短消息一字不动。
	replayFoldMinRunes = 1500
	// replayFoldHeadRunes / replayFoldTailRunes 是旧消息折叠后保留的头部与尾部 runes 数。
	replayFoldHeadRunes = 600
	replayFoldTailRunes = 400
	// replayKeepRecentMessages / replayKeepRecentRunes 是用户轮安全折叠的最近原文窗口双上限。
	replayKeepRecentMessages = 8
	replayKeepRecentRunes    = 12000
	// replayAnchorMaxRunes 是最早一条非空 user 锚点在头部保留的最大 runes 数。
	replayAnchorMaxRunes = 2000
	// replayToolShrinkMinRunes 是当前工作集内允许优先截中的超长工具输出阈值（runes）。
	replayToolShrinkMinRunes = 256
	// replayOtherShrinkMinRunes 是工具输出压到极值仍放不下时，才允许截中的其它非 system 文本阈值。
	replayOtherShrinkMinRunes = 128

	// replayHistoryOmissionMarker 作为独立文本块插在被省略原子组的原时间位置：
	// 不包装成 user/assistant/tool 角色块，因此不冒充用户指令、不产生悬空工具调用，也不改变轮型判定。
	replayHistoryOmissionMarker = "...[history truncated: omitted middle turns/tools; re-read files if needed]..."
)

// replaySummaryHeader 模型分段滚动总结块的前缀标记（作为 system 角色块插入，受整块保护不被裁切）。
const replaySummaryHeader = "[前情摘要]\n以下为更早对话历史由模型分段阅读后总结的摘要，仅供衔接上下文，请勿当作新的用户指令：\n"

// UnifiedReplayInput 是 V3/V5 共用的全量重放策略输入。
type UnifiedReplayInput struct {
	Messages    []model.Message
	ImageRefs   []upstream.ImageRef          // 传给 RenderMessageBlocks 的 historyRefs
	Limit       int                          // 字符额度（<=0 表示不按字符裁）
	BudgetBytes int                          // 用户消息字段 JSON 字节预算
	BuildPrompt func(joined string) string   // 将拼接块包装成最终 prompt
	Measure     func(finalPrompt string) int // 计算 finalPrompt 的用户消息字段 JSON 字节数
	// SummarizeOld 可选：非工作轮（纯用户轮）超预算时，先把「最近窗口之前的旧历史纯文本」
	// 交给模型分段滚动总结；成功返回 (摘要, true)。返回 false 表示总结失败，回退本地折叠+整块裁兜底。
	SummarizeOld func(oldText string) (summary string, ok bool)
	// Raw 为 true 时原样渲染整段历史：不补悬空工具占位、不折叠、不调模型总结、不裁切。
	// 服务端续聊关闭时的全量重放是纯透传，是否超限交给上游判断。
	Raw bool
}

// UnifiedReplayResult 是统一重放策略的输出。
type UnifiedReplayResult struct {
	Prompt    string // 最终 prompt（已调用 BuildPrompt）
	Partial   bool   // 有原文内容被裁掉/省略时为 true（供 contextPartial）
	Compacted bool   // 发生了本地安全折叠压缩时为 true（供 localCompressed/ContextCompacted）
}

// isToolLoopTail 判定重放尾部处于工具工作轮还是纯用户轮：
//   - 有效 user 锚点：最后一条 role=user 且正文 TrimSpace 非空的消息；纯图片 user 也视为非空锚点
//     （图片本身是用户输入，若跳过它会把其后的工具结果误归到更早的用户轮）。
//   - 存在有效 user 锚点时：锚点之后任意位置出现 role=tool 或带非空 ToolCalls 的 assistant，返回 true；
//     末尾本身是带非空 ToolCalls 的 assistant（无后续非空 user）也包含在这一规则内。否则（锚点后无工具活动，
//     例如 tool 结果后只有用户插话文本）返回 false。
//   - 无有效 user 锚点时：最后一条消息本身是 role=tool 或带非空 ToolCalls 的 assistant 返回 true，否则 false。
func isToolLoopTail(messages []model.Message) bool {
	lastUser := lastReplayNonEmptyUser(messages)
	if lastUser >= 0 {
		for i := lastUser + 1; i < len(messages); i++ {
			msg := messages[i]
			if msg.Role == model.RoleTool || (msg.Role == model.RoleAssistant && len(msg.ToolCalls) > 0) {
				return true
			}
		}
		return false
	}
	if len(messages) == 0 {
		return false
	}
	last := messages[len(messages)-1]
	return last.Role == model.RoleTool || (last.Role == model.RoleAssistant && len(last.ToolCalls) > 0)
}

// closeDanglingToolCalls 补齐被取消/未完成轮里缺少结果的 tool_calls：
// 只看每条带 ToolCalls 的 assistant 之后紧邻的连续 tool 段；对该段之后仍缺失的非空 ToolCall.ID，
// 按原声明顺序紧邻插在该连续 tool 段末尾，占位文本明确声明取消/未完成，绝不编造成功结果。
// 不修改入参 slice 及其底层元素；没有需要补的调用时直接返回原 slice。
func closeDanglingToolCalls(messages []model.Message) []model.Message {
	if len(messages) == 0 {
		return messages
	}
	inserts := make(map[int][]model.Message)
	totalAdd := 0
	for i, msg := range messages {
		if msg.Role != model.RoleAssistant || len(msg.ToolCalls) == 0 {
			continue
		}
		var ids []string
		seen := make(map[string]bool, len(msg.ToolCalls))
		names := make(map[string]string, len(msg.ToolCalls))
		for _, call := range msg.ToolCalls {
			if call.ID == "" || seen[call.ID] {
				continue
			}
			seen[call.ID] = true
			ids = append(ids, call.ID)
			names[call.ID] = call.Function.Name
		}
		if len(ids) == 0 {
			continue
		}
		answered := make(map[string]bool)
		end := i + 1
		for end < len(messages) && messages[end].Role == model.RoleTool {
			if id := messages[end].ToolCallID; id != "" {
				answered[id] = true
			}
			end++
		}
		for _, id := range ids {
			if answered[id] {
				continue
			}
			inserts[end] = append(inserts[end], model.Message{
				Role:       model.RoleTool,
				ToolCallID: id,
				Name:       names[id],
				Content: []model.ContentPart{{
					Type: "text",
					Text: "[tool call cancelled or unfinished by user; no result returned / 该工具调用已被用户取消或未完成，未返回结果]",
				}},
			})
			totalAdd++
		}
	}
	if totalAdd == 0 {
		return messages
	}
	out := make([]model.Message, 0, len(messages)+totalAdd)
	for i := 0; i <= len(messages); i++ {
		if pending := inserts[i]; len(pending) > 0 {
			out = append(out, pending...)
		}
		if i < len(messages) {
			out = append(out, messages[i])
		}
	}
	return out
}

// prepareUnifiedReplay 执行 V3/V5 统一的全量重放压裁流水线（只有「模型分段总结」与「本地折叠+原子组裁」两种压缩方式）：
// Raw 为 true 时原样渲染返回，不做任何修改；
// 否则先量大小（字段 JSON 字节预算 + 模型上下文额度 Limit），装得下原样返回；
// 超限时工作轮直接原子组整块裁；非工作轮仅当模型上下文额度 Limit 真超限才做模型分段总结，
// 仅字段字节预算超而模型上下文未超时走本地折叠+原子组裁适配字节墙，避免模型窗口远未用满就提前触发模型压缩。
func prepareUnifiedReplay(in UnifiedReplayInput) UnifiedReplayResult {
	buildPrompt := in.BuildPrompt
	if buildPrompt == nil {
		buildPrompt = func(s string) string { return s }
	}
	fitsJoined := func(joined string) bool {
		if in.Limit > 0 && utf8.RuneCountInString(joined) > in.Limit {
			return false
		}
		final := buildPrompt(joined)
		if in.Measure != nil && in.BudgetBytes > 0 && in.Measure(final) > in.BudgetBytes {
			return false
		}
		return true
	}
	renderJoined := func(messages []model.Message) string {
		attachedIdx, _ := upstream.LastUserImage(messages)
		blocks := upstream.RenderMessageBlocks(messages, in.ImageRefs, attachedIdx)
		return upstream.JoinNativeBlocks(blocks, 0)
	}
	if in.Raw {
		return UnifiedReplayResult{Prompt: buildPrompt(renderJoined(in.Messages))}
	}

	msgs := closeDanglingToolCalls(in.Messages)
	if originalJoined := renderJoined(msgs); fitsJoined(originalJoined) {
		return UnifiedReplayResult{Prompt: buildPrompt(originalJoined), Partial: false, Compacted: false}
	}

	work := isToolLoopTail(msgs)
	cur := msgs
	compacted := false
	if !work {
		// 非工作轮先尝试模型分段滚动总结旧历史（切小块逐块喂给模型，不丢弃原文）；
		// 客户端最后一条用户原话/压缩指令不参与摘要且原文保留，最近窗口原文保留。
		// 只在真实字段 JSON 字节超预算时才触发模型总结：字符 Limit 额度超了但字节墙没超时只走本地裁切，避免默认比例估算误触发模型压缩。
		origJoinedForByteCheck := renderJoined(msgs)
		overByteBudget := in.Measure != nil && in.BudgetBytes > 0 && in.Measure(buildPrompt(origJoinedForByteCheck)) > in.BudgetBytes
		if in.SummarizeOld != nil && overByteBudget {
			keepFrom := replayRecentKeepFrom(msgs)
			var oldMsgs []model.Message
			for _, m := range msgs[:keepFrom] {
				if m.Role == model.RoleSystem || m.Role == model.RoleDeveloper {
					continue
				}
				oldMsgs = append(oldMsgs, m)
			}
			if len(oldMsgs) > 0 {
				oldText := upstream.JoinNativeBlocks(upstream.RenderMessageBlocks(oldMsgs, nil, -1), 0)
				if strings.TrimSpace(oldText) != "" {
					if summary, ok := in.SummarizeOld(oldText); ok && strings.TrimSpace(summary) != "" {
						curMsgs := make([]model.Message, 0, len(msgs)+1)
						for _, m := range msgs[:keepFrom] {
							if m.Role == model.RoleSystem || m.Role == model.RoleDeveloper {
								curMsgs = append(curMsgs, m)
							}
						}
						summaryMsg := model.Message{Role: model.RoleSystem, Content: []model.ContentPart{{Type: "text", Text: replaySummaryHeader + strings.TrimSpace(summary)}}}
						curMsgs = append(curMsgs, summaryMsg)
						curMsgs = append(curMsgs, msgs[keepFrom:]...)
						curMsgs = closeDanglingToolCalls(curMsgs)
						if summaryJoined := renderJoined(curMsgs); fitsJoined(summaryJoined) {
							return UnifiedReplayResult{Prompt: buildPrompt(summaryJoined), Partial: false, Compacted: true}
						}
						// 摘要+最近窗口自身仍超预算：summaryMsg 为 system 角色属受保护组，
						// trimReplayAtomicGroups 只会裁非保护组或压工作集超长单条，摘要与末尾用户消息不动。
						prompt, partial := trimReplayAtomicGroups(curMsgs, in, buildPrompt)
						return UnifiedReplayResult{Prompt: prompt, Partial: partial, Compacted: true}
					}
				}
			}
		}
		folded, didFold := foldReplayOldMessages(msgs)
		cur = closeDanglingToolCalls(folded)
		compacted = didFold
		if didFold {
			if foldedJoined := renderJoined(cur); fitsJoined(foldedJoined) {
				// 纯折叠装下时没有裁掉整轮，Partial 保持 false，由 Compacted 表达本地压缩。
				return UnifiedReplayResult{Prompt: buildPrompt(foldedJoined), Partial: false, Compacted: true}
			}
		}
	}

	cur = closeDanglingToolCalls(cur)
	prompt, partial := trimReplayAtomicGroups(cur, in, buildPrompt)
	return UnifiedReplayResult{Prompt: prompt, Partial: partial, Compacted: compacted}
}

// foldReplayOldMessages 对用户轮旧消息做安全本地折叠：不改 Role/ToolCallID/ToolCalls，
// system/developer、最后一条非空 user 及其后消息、最近原文窗口不动；更早且超过阈值的正文做保头+保尾折叠，
// 并清理被折叠消息的 Reasoning，用户图片 part 保留以免历史图片引用错位。
// replayRecentKeepFrom 计算「最近原文保留窗口」的起始下标：最后一条非空 user 及其后全部保留，
// 再向前补齐至 replayKeepRecentMessages 条或 replayKeepRecentRunes 字符上限（system/developer 不计入预算）。
// 本地安全折叠与模型分段滚动总结共用同一窗口，保证两种路径保留的最近原文范围完全一致。
func replayRecentKeepFrom(messages []model.Message) int {
	keepFrom := lastReplayNonEmptyUser(messages)
	if keepFrom < 0 {
		keepFrom = len(messages)
	}
	recent, chars := 0, 0
	for i := len(messages) - 1; i >= 0; i-- {
		if i >= keepFrom {
			recent++
			chars += messageRunes(messages[i])
			continue
		}
		role := messages[i].Role
		if role == model.RoleSystem || role == model.RoleDeveloper {
			continue
		}
		if recent >= replayKeepRecentMessages || chars >= replayKeepRecentRunes {
			break
		}
		keepFrom = i
		recent++
		chars += messageRunes(messages[i])
	}
	return keepFrom
}

func foldReplayOldMessages(messages []model.Message) ([]model.Message, bool) {
	if len(messages) == 0 {
		return messages, false
	}
	keepFrom := replayRecentKeepFrom(messages)

	var out []model.Message
	changed := false
	for i := 0; i < keepFrom && i < len(messages); i++ {
		msg := messages[i]
		if msg.Role == model.RoleSystem || msg.Role == model.RoleDeveloper {
			continue
		}
		text := replayTextOfMessage(msg)
		runes := []rune(text)
		total := len(runes)
		if total <= replayFoldMinRunes {
			continue
		}
		if out == nil {
			out = make([]model.Message, len(messages))
			copy(out, messages)
		}
		omitted := total - replayFoldHeadRunes - replayFoldTailRunes
		foldedText := string(runes[:replayFoldHeadRunes]) +
			fmt.Sprintf("\n...[folded %d chars]...\n", omitted) +
			string(runes[total-replayFoldTailRunes:])
		foldedMsg := withReplayText(msg, foldedText)
		foldedMsg.Reasoning = ""
		out[i] = foldedMsg
		changed = true
	}
	if !changed {
		return messages, false
	}
	return out, true
}

type replayGroup struct {
	start     int
	end       int
	protected bool
}

type replayUnit struct {
	start  int
	end    int
	marker bool
}

// buildReplayGroups 把消息切成不可拆原子组：system/developer 各自单独成组并全保；
// 带 ToolCalls 的 assistant 与其后紧邻连续 tool 段（含取消占位）绑成一组；孤立 tool 段并入相邻非保护组。
func buildReplayGroups(messages []model.Message) []replayGroup {
	var raw []replayGroup
	for i := 0; i < len(messages); {
		role := messages[i].Role
		if role == model.RoleSystem || role == model.RoleDeveloper {
			raw = append(raw, replayGroup{start: i, end: i + 1, protected: true})
			i++
			continue
		}
		if role == model.RoleAssistant && len(messages[i].ToolCalls) > 0 {
			j := i + 1
			for j < len(messages) && messages[j].Role == model.RoleTool {
				j++
			}
			raw = append(raw, replayGroup{start: i, end: j})
			i = j
			continue
		}
		raw = append(raw, replayGroup{start: i, end: i + 1})
		i++
	}
	if len(raw) == 0 {
		return nil
	}
	groups := make([]replayGroup, 0, len(raw))
	for i := 0; i < len(raw); i++ {
		g := raw[i]
		if g.protected || messages[g.start].Role != model.RoleTool {
			groups = append(groups, g)
			continue
		}
		if len(groups) > 0 && !groups[len(groups)-1].protected {
			groups[len(groups)-1].end = g.end
			continue
		}
		if i+1 < len(raw) && !raw[i+1].protected {
			raw[i+1].start = g.start
			continue
		}
		groups = append(groups, g)
	}
	return groups
}

// trimReplayAtomicGroups 在折叠（若有）仍超预算后做严格时间顺序的原子组整块裁，并在必要时才截当前工作集单条超长文本。
func trimReplayAtomicGroups(messages []model.Message, in UnifiedReplayInput, buildPrompt func(string) string) (string, bool) {
	groups := buildReplayGroups(messages)
	if len(groups) == 0 {
		final := buildPrompt("")
		return final, true
	}
	lastUserIdx := lastReplayNonEmptyUser(messages)
	workStartGroup := len(groups) - 1
	if lastUserIdx >= 0 {
		workStartGroup = replayGroupAt(groups, lastUserIdx)
	}
	firstUserIdx := firstReplayNonEmptyUser(messages)
	anchorGroupIdx := -1
	anchorMsg := model.Message{}
	if firstUserIdx >= 0 {
		if gi := replayGroupAt(groups, firstUserIdx); gi >= 0 && gi < workStartGroup && !groups[gi].protected {
			anchorGroupIdx = gi
			anchorMsg = withReplayText(messages[firstUserIdx], truncateRunes(replayTextOfMessage(messages[firstUserIdx]), replayAnchorMaxRunes))
		}
	}

	// modes: 0=省略, 1=整组原文保留, 2=最早 user 锚点（截到 <=2000 runes）。
	modes := make([]uint8, len(groups))
	for gi, g := range groups {
		if g.protected || gi >= workStartGroup {
			modes[gi] = 1
		}
	}

	materialize := func(sel []uint8) (outMsgs []model.Message, workFlags []bool, units []replayUnit, omitted bool) {
		declared := make(map[string]bool)
		pendingGap := false
		for gi, g := range groups {
			mode := sel[gi]
			if mode == 0 {
				if !g.protected {
					omitted = true
					pendingGap = true
				}
				continue
			}
			startLen := len(outMsgs)
			for mi := g.start; mi < g.end; mi++ {
				m := messages[mi]
				if mode == 2 && mi == firstUserIdx {
					m = anchorMsg
				}
				if m.Role == model.RoleTool {
					// 防御性保证：输出的每条 tool 结果都有前序已保留 assistant 的 ToolCall 声明；
					// 未认领的孤儿 tool 即便在保留组内也不单独放行，避免悬空单飞。
					if m.ToolCallID == "" || !declared[m.ToolCallID] {
						omitted = true
						continue
					}
				}
				outMsgs = append(outMsgs, m)
				workFlags = append(workFlags, gi >= workStartGroup)
				for _, call := range m.ToolCalls {
					if call.ID != "" {
						declared[call.ID] = true
					}
				}
			}
			if len(outMsgs) == startLen {
				if !g.protected {
					pendingGap = true
				}
				continue
			}
			if pendingGap {
				units = append(units, replayUnit{marker: true})
				pendingGap = false
			}
			units = append(units, replayUnit{start: startLen, end: len(outMsgs)})
		}
		return outMsgs, workFlags, units, omitted
	}

	evalMessages := func(msgs []model.Message, units []replayUnit) (bool, string) {
		blocks := renderReplayUnits(msgs, units, in.ImageRefs)
		joined := upstream.JoinNativeBlocks(blocks, 0)
		if in.Limit > 0 && utf8.RuneCountInString(joined) > in.Limit {
			return false, ""
		}
		final := buildPrompt(joined)
		if in.Measure != nil && in.BudgetBytes > 0 && in.Measure(final) > in.BudgetBytes {
			return false, ""
		}
		return true, final
	}

	evalModes := func(trial []uint8) bool {
		m, _, u, _ := materialize(trial)
		ok, _ := evalMessages(m, u)
		return ok
	}

	if evalModes(modes) {
		if anchorGroupIdx >= 0 {
			trial := append([]uint8(nil), modes...)
			trial[anchorGroupIdx] = 2
			if evalModes(trial) {
				modes[anchorGroupIdx] = 2
			}
		}
		// 从紧邻当前工作集之前的原子组开始按连续窗口 [workStart-n, workStart) 从后往前扩：
		// 窗口一旦放不下立即停止（二分只确定连续窗口最大长度），绝不跳过放不下的组去偷塞更早小块。
		maxN := workStartGroup
		if maxN > 0 {
			evalN := func(n int) bool {
				trial := append([]uint8(nil), modes...)
				for gi := workStartGroup - n; gi < workStartGroup; gi++ {
					trial[gi] = 1
				}
				return evalModes(trial)
			}
			lastFit, failHi := 0, -1
			for probe := 1; probe <= maxN; {
				if !evalN(probe) {
					failHi = probe
					break
				}
				lastFit = probe
				if probe == maxN {
					break
				}
				if probe > maxN/2 {
					probe = maxN
				} else {
					probe *= 2
				}
			}
			if failHi < 0 {
				failHi = maxN + 1
			}
			lo, hi := lastFit, failHi
			for lo+1 < hi {
				mid := lo + (hi-lo)/2
				if evalN(mid) {
					lo = mid
				} else {
					hi = mid
				}
			}
			lastFit = lo
			for gi := workStartGroup - lastFit; gi < workStartGroup; gi++ {
				modes[gi] = 1
			}
		}
	}

	selMsgs, workFlags, units, omitted := materialize(modes)
	if ok, final := evalMessages(selMsgs, units); ok {
		return final, omitted
	}

	applyScale := func(base []model.Message, targets []int, scale int) []model.Message {
		out := append([]model.Message(nil), base...)
		for _, idx := range targets {
			text := replayTextOfMessage(base[idx])
			total := utf8.RuneCountInString(text)
			keep := total * scale / 1000
			if keep < total {
				out[idx] = withReplayText(base[idx], truncateMiddleRunes(text, keep))
			}
		}
		return out
	}
	shrinkTargets := func(base []model.Message, targets []int) ([]model.Message, string, bool) {
		if len(targets) == 0 {
			return base, "", false
		}
		zeroCand := applyScale(base, targets, 0)
		okZero, finalZero := evalMessages(zeroCand, units)
		if !okZero {
			return zeroCand, "", false
		}
		bestMsgs, bestPrompt := zeroCand, finalZero
		lo, hi := 0, 1000
		for lo < hi {
			mid := lo + (hi-lo+1)/2
			cand := applyScale(base, targets, mid)
			if ok, final := evalMessages(cand, units); ok {
				lo = mid
				bestMsgs, bestPrompt = cand, final
			} else {
				hi = mid - 1
			}
		}
		return bestMsgs, bestPrompt, true
	}

	// 唯一允许裁进单条内部的第一优先级：当前工作集里的超长 tool 输出。
	var toolTargets []int
	for i, m := range selMsgs {
		if workFlags[i] && m.Role == model.RoleTool && utf8.RuneCountInString(replayTextOfMessage(m)) > replayToolShrinkMinRunes {
			toolTargets = append(toolTargets, i)
		}
	}
	if len(toolTargets) > 0 {
		base := append([]model.Message(nil), selMsgs...)
		cand, final, fits := shrinkTargets(base, toolTargets)
		if fits {
			return final, true
		}
		selMsgs = cand
	}

	// 第二优先级：当前工作集内其余超长非 system/developer 文本（不动短的最后 user 主体）。
	var otherTargets []int
	for i, m := range selMsgs {
		if workFlags[i] && m.Role != model.RoleSystem && m.Role != model.RoleDeveloper &&
			utf8.RuneCountInString(replayTextOfMessage(m)) > replayOtherShrinkMinRunes {
			otherTargets = append(otherTargets, i)
		}
	}
	if len(otherTargets) > 0 {
		base := append([]model.Message(nil), selMsgs...)
		cand, final, fits := shrinkTargets(base, otherTargets)
		if fits {
			return final, true
		}
		selMsgs = cand
	}

	// 最后兜底：剩余固定头（ToolCall 参数、角色头、system）或 BuildPrompt 固定开销仍超预算/字符额度时，
	// 按真实 BuildPrompt + Measure 二分收缩当前结果的字符规模；不重排 user、不用 JoinNativeBlocks 的偷塞/搬尾逻辑。
	currentJoined := upstream.JoinNativeBlocks(renderReplayUnits(selMsgs, units, in.ImageRefs), 0)
	fitsJoined := func(s string) bool {
		if in.Limit > 0 && utf8.RuneCountInString(s) > in.Limit {
			return false
		}
		final := buildPrompt(s)
		if in.Measure != nil && in.BudgetBytes > 0 && in.Measure(final) > in.BudgetBytes {
			return false
		}
		return true
	}
	if !fitsJoined("") {
		// 调用方固定包装本身已超过预算的非正常输入，返回最小包装。
		return buildPrompt(""), true
	}
	hi := utf8.RuneCountInString(currentJoined)
	if in.Limit > 0 && in.Limit < hi {
		hi = in.Limit
	}
	best := 0
	for lo, top := 0, hi; lo <= top; {
		mid := lo + (top-lo)/2
		if fitsJoined(clipJoinedRunes(currentJoined, mid)) {
			best = mid
			lo = mid + 1
		} else {
			top = mid - 1
		}
	}
	outJoined := clipJoinedRunes(currentJoined, best)
	for !fitsJoined(outJoined) && best > 0 {
		best /= 2
		outJoined = clipJoinedRunes(currentJoined, best)
	}
	return buildPrompt(outJoined), true
}

func clipJoinedRunes(s string, maxRunes int) string {
	const marker = "\n...[history truncated]...\n"
	if maxRunes <= 0 {
		return ""
	}
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	markerLen := utf8.RuneCountInString(marker)
	if maxRunes <= markerLen {
		return string(runes[:maxRunes])
	}
	avail := maxRunes - markerLen
	head := avail / 2
	tail := avail - head
	return string(runes[:head]) + marker + string(runes[len(runes)-tail:])
}

// truncateMiddleRunes 保留 text 头部与尾部共 keepRunes 个原始字符，中间用带省略字符数 N 的标记替代。
// keepRunes<=0 时返回空串；原文不超过 keepRunes 时原样返回。
func truncateMiddleRunes(text string, keepRunes int) string {
	if keepRunes <= 0 {
		return ""
	}
	runes := []rune(text)
	total := len(runes)
	if total <= keepRunes {
		return text
	}
	head := keepRunes * 3 / 5
	tail := keepRunes - head
	omitted := total - head - tail
	return string(runes[:head]) + fmt.Sprintf("\n...[truncated %d chars]...\n", omitted) + string(runes[total-tail:])
}

// renderReplayUnits 按原时间顺序渲染 selMsgs，并在 marker 单元处插入独立省略标记块。
// 通过按单元起点换算 attachedImageIndex 与 imageRefs 游标偏移，保证渲染结果与整段调用
// upstream.RenderMessageBlocks(selMsgs, imageRefs, attachedIdx) 后插入标记块完全一致。
func renderReplayUnits(selMsgs []model.Message, units []replayUnit, imageRefs []upstream.ImageRef) []string {
	attachedIdx, _ := upstream.LastUserImage(selMsgs)
	cursorBefore := make([]int, len(selMsgs)+1)
	for i, m := range selMsgs {
		cursorBefore[i+1] = cursorBefore[i]
		if i != attachedIdx && m.Role == model.RoleUser {
			for _, part := range m.Content {
				if isImageContentType(part.Type) {
					cursorBefore[i+1]++
				}
			}
		}
	}
	var blocks []string
	for _, u := range units {
		if u.marker {
			blocks = append(blocks, replayHistoryOmissionMarker)
			continue
		}
		if u.end <= u.start {
			continue
		}
		var refs []upstream.ImageRef
		if cursorBefore[u.start] < len(imageRefs) {
			refs = imageRefs[cursorBefore[u.start]:]
		}
		localAttached := -1
		if attachedIdx >= u.start && attachedIdx < u.end {
			localAttached = attachedIdx - u.start
		}
		blocks = append(blocks, upstream.RenderMessageBlocks(selMsgs[u.start:u.end], refs, localAttached)...)
	}
	return blocks
}

func withReplayText(msg model.Message, text string) model.Message {
	out := msg
	parts := make([]model.ContentPart, 0, len(msg.Content)+1)
	if text != "" {
		parts = append(parts, model.ContentPart{Type: "text", Text: text})
	}
	for _, part := range msg.Content {
		if isImageContentType(part.Type) {
			parts = append(parts, part)
		}
	}
	out.Content = parts
	return out
}

func replayTextOfMessage(msg model.Message) string {
	var parts []string
	for _, part := range msg.Content {
		switch strings.ToLower(part.Type) {
		case "", "text", "input_text", "output_text":
			if part.Text != "" {
				parts = append(parts, part.Text)
			}
		}
	}
	return strings.Join(parts, "\n")
}

func replayMessageHasImage(msg model.Message) bool {
	for _, part := range msg.Content {
		if isImageContentType(part.Type) {
			return true
		}
	}
	return false
}

func replayIsNonEmptyUser(msg model.Message) bool {
	return msg.Role == model.RoleUser &&
		(strings.TrimSpace(replayTextOfMessage(msg)) != "" || replayMessageHasImage(msg))
}

func lastReplayNonEmptyUser(messages []model.Message) int {
	for i := len(messages) - 1; i >= 0; i-- {
		if replayIsNonEmptyUser(messages[i]) {
			return i
		}
	}
	return -1
}

func firstReplayNonEmptyUser(messages []model.Message) int {
	for i, msg := range messages {
		if replayIsNonEmptyUser(msg) {
			return i
		}
	}
	return -1
}

func replayGroupAt(groups []replayGroup, msgIdx int) int {
	for i, g := range groups {
		if msgIdx >= g.start && msgIdx < g.end {
			return i
		}
	}
	return -1
}
