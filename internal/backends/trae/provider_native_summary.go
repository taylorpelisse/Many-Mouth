package trae

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/many-mouth/many-mouth/internal/backends/trae/upstream"
	"github.com/many-mouth/many-mouth/internal/core/model"
)

// 非工作轮超预算时「模型分段滚动总结旧历史」的参数约束。
const (
	summaryMaxSegments        = 20               // 单次重放最多切多少段旧历史（控制额外模型调用上限）
	summaryMaxSegBytes        = 180 * 1024       // 串行滚动单段原文最大字节数
	summaryMinSegBytes        = 16 * 1024        // 小窗口模型单段最小字节数
	summaryMaxPromptJSONBytes = 212 * 1024       // V3 单次内部总结 prompt 的 JSON 字节安全上限（低于 V3 user_input 墙）
	summaryChunkTargetRawV5   = 360 * 1024       // V5 并行分段目标单块原始字节（少块为主，~1MB 旧历史通常切 3 块）
	summaryChunkTargetRawV3   = 64 * 1024        // V3 并行分段目标单块原始字节（受 V3 256 KiB user_input 墙约束）
	summaryLocalJoinMaxRunes  = 24000            // 并行分段摘要本地按序拼接的字数上限（未超不再额外调模型做 merge）
	summaryMinValidRunes      = 30               // 摘要短于该字数视为无效输出，触发本地兜底
	summaryPerSegmentTimeout  = 90 * time.Second // 单段总结超时
	summaryTotalTimeout       = 6 * time.Minute  // 整次分段滚动总结总超时（超时自动回退本地折叠/裁切）
	summaryParallelWorkers    = 3                // 「分段压缩并行」开启后的默认并发数（最小 2，读取设置项 native_summary_parallel_workers）
)

type replaySummaryInternalCtxKey struct{}

// inReplaySummaryInternal 判断当前是否处于网关内部总结请求中，防止内部总结请求自身超预算时递归再总结。
func inReplaySummaryInternal(ctx context.Context) bool {
	v, _ := ctx.Value(replaySummaryInternalCtxKey{}).(bool)
	return v
}

// makeReplaySummarizer 构造供 prepareUnifiedReplay 使用的「旧历史模型分段滚动总结」回调。
// 使用本条请求携带的模型（req.Model）和同账号（acct.ID）逐段独立新会话总结；任何一段失败或总超时返回 false。
func (p *Provider) makeReplaySummarizer(ctx context.Context, req *model.ChatRequest, resolved *upstream.ResolvedModel, acct *model.AccountRef) func(string) (string, bool) {
	if p == nil || p.cfg == nil || req == nil || resolved == nil || acct == nil || strings.TrimSpace(req.Model) == "" {
		return nil
	}
	// 模型分段总结只在服务端续聊开启时启用；关闭续聊时整段重放原样透传。
	if !p.nativeContinuationEnabled() {
		return nil
	}
	if inReplaySummaryInternal(ctx) {
		return nil
	}
	segBytes := summarySegmentBytesForModel(resolved)
	parallel := p.cfg.NativeSummaryParallel
	effort := summaryLightEffort(resolved)
	budgetJSON := p.summaryPromptBudgetBytes(req)
	return func(oldText string) (string, bool) {
		if parallel {
			return p.summarizeOldTextParallel(ctx, req, acct, oldText, budgetJSON, effort)
		}
		return p.summarizeOldTextRolling(ctx, req, acct, oldText, segBytes, effort)
	}
}

// summaryPromptBudgetBytes 返回单次内部总结 prompt 允许的最大 JSON 字节数：
// 必须与内部请求实际走的通道匹配（V5 走 user_message 墙，V3 / agent- 走 user_input 墙），避免超墙后被内部重放二次裁掉原文。
func (p *Provider) summaryPromptBudgetBytes(req *model.ChatRequest) int {
	useV5 := p != nil && p.cfg != nil && p.cfg.NativeV5
	if req != nil && strings.HasPrefix(strings.TrimSpace(req.Model), "agent-") {
		useV5 = false
	}
	if useV5 {
		return NativeV5ReplayMaxBytes - 32*1024
	}
	return summaryMaxPromptJSONBytes
}

// summaryLightEffort 为内部摘要请求挑选低思考档位：优先模型目录明确支持的 light，其次 low，都不支持则返回空串用模型默认。
func summaryLightEffort(resolved *upstream.ResolvedModel) string {
	if resolved == nil || resolved.Entry == nil {
		return ""
	}
	reasoning, ok := resolved.Entry["reasoning"].(map[string]any)
	if !ok || reasoning == nil {
		return ""
	}
	has := map[string]bool{}
	switch lv := reasoning["levels"].(type) {
	case []any:
		for _, item := range lv {
			if s, ok := item.(string); ok {
				has[s] = true
			}
		}
	case []string:
		for _, item := range lv {
			has[item] = true
		}
	}
	if has["light"] {
		return "light"
	}
	if has["low"] {
		return "low"
	}
	return ""
}

// summarySegmentBytesForModel 按目标模型上下文窗口自适应单段输入字节量：
// 预留 65% 窗口给累计摘要、指令与模型输出，单段输入取窗口的 35%（按 CJK 偏保守 ~2.2 字节/token 换算），
// 并夹在 [16 KiB, 180 KiB] 之间以同时满足 V3 user_input 硬墙。
func summarySegmentBytesForModel(resolved *upstream.ResolvedModel) int {
	ctxWin := 200_000
	if resolved != nil && resolved.Entry != nil {
		if n := intValue(resolved.Entry["context_window"]); n > 0 {
			ctxWin = n
		} else if n := intValue(resolved.Entry["max_context"]); n > 0 {
			ctxWin = n
		}
	}
	seg := int(float64(ctxWin) * 0.35 * 2.2)
	if seg < summaryMinSegBytes {
		seg = summaryMinSegBytes
	}
	if seg > summaryMaxSegBytes {
		seg = summaryMaxSegBytes
	}
	return seg
}

// summarizeOldTextRolling 把 oldText 切成小段，逐段以独立干净会话调用模型滚动合并摘要。
// 每次请求只带「当前累计摘要 + 本段原文」，不带其它历史，因此不会撑爆模型窗口或触发上游历史压缩。
func (p *Provider) summarizeOldTextRolling(parentCtx context.Context, req *model.ChatRequest, acct *model.AccountRef, oldText string, segBytes int, effort string) (string, bool) {
	oldText = strings.TrimSpace(oldText)
	if oldText == "" {
		return "", false
	}
	if segBytes <= 0 {
		segBytes = summarySegmentBytesForModel(nil)
	}
	chunks := splitSummaryChunks(oldText, segBytes)
	if len(chunks) > summaryMaxSegments {
		need := (len(oldText)+summaryMaxSegments-1)/summaryMaxSegments + 2048
		if need > summaryMaxSegBytes {
			log.Printf("[trae] replay rolling summary skipped: old history too large (%d bytes) for bounded %d segments", len(oldText), summaryMaxSegments)
			return "", false
		}
		chunks = splitSummaryChunks(oldText, need)
	}

	totalCtx, totalCancel := context.WithTimeout(parentCtx, summaryTotalTimeout)
	defer totalCancel()

	prevSummary := ""
	turns := 0
	const maxTurnsHardCap = summaryMaxSegments + 40 // 含超大块二分重排的保护上限
	for idx := 0; idx < len(chunks); idx++ {
		if totalCtx.Err() != nil {
			log.Printf("[trae] replay rolling summary aborted by ctx at chunk %d/%d: %v", idx, len(chunks), totalCtx.Err())
			return "", false
		}
		chunk := chunks[idx]
		prompt := buildRollingSummaryPrompt(prevSummary, chunk, idx+1, len(chunks))
		// 单次内部总结 prompt 必须稳在上游最严的 user_input 墙内：若累计摘要+本段过大，把本段二分插回队列重切，不丢内容。
		if summaryPromptJSONBytes(prompt) > summaryMaxPromptJSONBytes && len(chunk) > 4*1024 {
			left, right := halveUTF8String(chunk)
			if left != "" && right != "" {
				chunks = append(chunks[:idx+1], append([]string{right}, chunks[idx+1:]...)...)
				chunks[idx] = left
				log.Printf("[trae] replay summary chunk %d too big with rolling summary, split into %d + %d bytes", idx+1, len(left), len(right))
				continue
			}
		}
		if turns >= maxTurnsHardCap {
			log.Printf("[trae] replay rolling summary hit turn cap %d", maxTurnsHardCap)
			return "", false
		}
		turns++

		summary, ok := p.runSummaryPromptCall(totalCtx, req, acct, prompt, "sum"+strconv.Itoa(turns), effort)
		if !ok {
			log.Printf("[trae] replay rolling summary chunk %d/%d invalid result", idx+1, len(chunks))
			return "", false
		}
		prevSummary = summary
		reportSummaryProgress(parentCtx, fmt.Sprintf("%d/%d...", idx+1, len(chunks)))
		log.Printf("[trae] replay rolling summary progress: chunk %d/%d in=%dB summaryRunes=%d", idx+1, len(chunks), len(chunk), utf8.RuneCountInString(prevSummary))
	}
	return prevSummary, strings.TrimSpace(prevSummary) != ""
}

// runSummaryPromptCall 在独立干净会话里执行一次内部摘要请求并收集纯文本结果。
func (p *Provider) runSummaryPromptCall(parentCtx context.Context, req *model.ChatRequest, acct *model.AccountRef, prompt, tag, effort string) (string, bool) {
	segCtx, segCancel := context.WithTimeout(parentCtx, summaryPerSegmentTimeout)
	segCtx = context.WithValue(segCtx, replaySummaryInternalCtxKey{}, true)
	defer segCancel()

	sumReq := &model.ChatRequest{
		RequestID:       req.RequestID + "-" + tag + "-" + randomHex(4),
		ConversationID:  "sum-" + randomHex(12),
		Model:           req.Model,
		Stream:          true,
		ReasoningEffort: effort,
		ToolChoice:      &model.ToolChoice{Mode: "none"},
		Messages: []model.Message{{
			Role:    model.RoleUser,
			Content: []model.ContentPart{{Type: "text", Text: prompt}},
		}},
	}
	stream, err := p.PlaygroundChat(segCtx, sumReq, acct.ID)
	if err != nil {
		log.Printf("[trae] replay summary open failed (%s): %v", tag, err)
		return "", false
	}
	var sb strings.Builder
	failed := false
	for {
		ev, nerr := stream.Next(segCtx)
		if nerr != nil {
			if errors.Is(nerr, io.EOF) || errors.Is(nerr, model.ErrStreamDone) {
				break
			}
			failed = true
			break
		}
		if ev.Type == model.EventTextDelta {
			sb.WriteString(ev.Text)
		} else if ev.Type == model.EventError {
			failed = true
		}
		// 只在致命失败（无任何有效正文）或正常结束（EventFinish）时退出；尾部错误不丢掉已生成的长摘要。
		if ev.Type == model.EventFinish || (failed && utf8.RuneCountInString(sb.String()) < summaryMinValidRunes) {
			break
		}
		if failed {
			// 已收集到有效摘要但尾部报错：排空剩余流后保留摘要，不强行 Close 截断上游。
			continue
		}
	}
	_ = stream.Close()

	summary := strings.TrimSpace(sb.String())
	// 容错：模型已产出足够长度的摘要（>=30 字）时，尾部非致命错误/断流不丢弃成果；只有过短或空才视为失败。
	if utf8.RuneCountInString(summary) < summaryMinValidRunes {
		log.Printf("[trae] replay summary invalid result (%s, failed=%v, runes=%d)", tag, failed, utf8.RuneCountInString(summary))
		return "", false
	}
	return summary, true
}

// summaryWorkers 返回分段压缩并行的 worker 数：读取设置项 native_summary_parallel_workers，默认 3，最小 2、最大 10。
func (p *Provider) summaryWorkers() int {
	workers := summaryParallelWorkers
	if p != nil && p.cfg != nil && p.cfg.NativeSummaryParallelWorkers > 0 {
		workers = p.cfg.NativeSummaryParallelWorkers
	}
	if workers < 2 {
		workers = 2
	}
	if workers > 10 {
		workers = 10
	}
	return workers
}

// summarizeOldTextParallel 「分段压缩并行」开启时使用：按单次 prompt 字节预算求「最少块数」均匀切块，
// 用固定 3 个并发独立总结各块（map），再按原始时间顺序把分段摘要在本地直接拼接（仅当拼接后过长才回退模型合并）。
func (p *Provider) summarizeOldTextParallel(parentCtx context.Context, req *model.ChatRequest, acct *model.AccountRef, oldText string, budgetJSON int, effort string) (string, bool) {
	oldText = strings.TrimSpace(oldText)
	if oldText == "" {
		return "", false
	}
	if budgetJSON <= 0 {
		budgetJSON = summaryMaxPromptJSONBytes
	}
	targetRaw := summaryChunkTargetRawV5
	if budgetJSON <= summaryMaxPromptJSONBytes {
		targetRaw = summaryChunkTargetRawV3
	}
	chunks := splitMinimalSummaryChunks(oldText, targetRaw, budgetJSON, summaryMaxSegments)
	if len(chunks) == 0 {
		log.Printf("[trae] replay parallel summary skipped: old history cannot fit bounded segments (%d bytes)", len(oldText))
		return "", false
	}
	workers := p.summaryWorkers()
	log.Printf("[trae] replay parallel summary start: oldBytes=%d chunks=%d workers=%d budgetJSON=%d", len(oldText), len(chunks), workers, budgetJSON)
	reportSummaryProgress(parentCtx, fmt.Sprintf("0/%d...", len(chunks)))

	totalCtx, totalCancel := context.WithTimeout(parentCtx, summaryTotalTimeout)
	defer totalCancel()

	var doneMap atomic.Int32
	summaries, ok := runParallelSummaryTasks(totalCtx, workers, chunks, func(i int, chunk string) (string, bool) {
		s, ok := p.runSummaryPromptCall(totalCtx, req, acct, buildMapSummaryPrompt(chunk, i+1, len(chunks)), "map"+strconv.Itoa(i), effort)
		if ok {
			n := int(doneMap.Add(1))
			reportSummaryProgress(parentCtx, fmt.Sprintf("%d/%d...", n, len(chunks)))
		}
		return s, ok
	})
	if !ok {
		log.Printf("[trae] replay parallel summary map stage failed (%d chunks)", len(chunks))
		return "", false
	}
	log.Printf("[trae] replay parallel summary map done: chunks=%d workers=%d", len(chunks), workers)

	if len(summaries) == 1 {
		s := strings.TrimSpace(summaries[0])
		return s, s != ""
	}
	joined := joinSummaryPartsOrdered(summaries)
	if utf8.RuneCountInString(joined) <= summaryLocalJoinMaxRunes {
		log.Printf("[trae] replay parallel summary local join parts=%d runes=%d", len(summaries), utf8.RuneCountInString(joined))
		return joined, joined != ""
	}

	// 兜底：各段摘要异常超长导致本地拼接过大时，再按预算分组并发模型合并。
	for round := 1; len(summaries) > 1; round++ {
		if round > 10 || totalCtx.Err() != nil {
			return "", false
		}
		groups := groupSummaryItemsForMerge(summaries)
		if len(groups) >= len(summaries) {
			log.Printf("[trae] replay parallel summary merge stalled at %d items", len(summaries))
			return "", false
		}
		merged, ok := runParallelSummaryTasks(totalCtx, workers, groups, func(i int, group string) (string, bool) {
			return p.runSummaryPromptCall(totalCtx, req, acct, group, "merge"+strconv.Itoa(round)+"_"+strconv.Itoa(i), effort)
		})
		if !ok {
			log.Printf("[trae] replay parallel summary merge stage failed (round %d)", round)
			return "", false
		}
		summaries = merged
		log.Printf("[trae] replay parallel summary merge round %d -> %d summaries", round, len(summaries))
		reportSummaryProgress(parentCtx, "​")
	}
	finalSummary := strings.TrimSpace(summaries[0])
	return finalSummary, finalSummary != ""
}

// joinSummaryPartsOrdered 按原始分块顺序把各段摘要拼成一份，保留先后顺序、不再额外消耗一次模型合并调用。
func joinSummaryPartsOrdered(items []string) string {
	var b strings.Builder
	n := len(items)
	for i, s := range items {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		b.WriteString("【历史片段 ")
		b.WriteString(strconv.Itoa(i + 1))
		b.WriteString("/")
		b.WriteString(strconv.Itoa(n))
		b.WriteString(" 摘要】\n")
		b.WriteString(s)
		b.WriteString("\n\n")
	}
	return strings.TrimSpace(b.String())
}

// buildMapSummaryPrompt 构造并行 map 阶段的独立分段摘要 prompt（不带其它块摘要，块间无依赖可同时并发）。
func buildMapSummaryPrompt(chunk string, idx, total int) string {
	var b strings.Builder
	b.WriteString("你是网关内部的上下文压缩器。请阅读下面的历史对话片段（全部历史按时间顺序分为 ")
	b.WriteString(strconv.Itoa(total))
	b.WriteString(" 段，本段为第 ")
	b.WriteString(strconv.Itoa(idx))
	b.WriteString(" 段），提炼本段关键信息，输出自包含的分段摘要。\n\n")
	b.WriteString("要求：\n")
	b.WriteString("1. 只输出摘要正文，不要寒暄、不要解释过程、不要调用任何工具。\n")
	b.WriteString("2. 必须保留：用户目标与硬性约束、重要文件路径与关键代码事实、已做的重要决策与原因、遇到的错误与解决办法、未完成事项与下一步计划、关键数字/ID/名称等具体信息。\n")
	b.WriteString("3. 重复、闲聊与无效试探可以压缩，但绝不编造原文没有的信息，不要丢失具体的文件路径和关键参数。\n")
	b.WriteString("4. 控制篇幅：精炼分点，本段摘要控制在 2000 字以内，不要写成流水账。\n\n【本段历史原文】\n")
	b.WriteString(chunk)
	b.WriteString("\n\n请输出本段摘要：")
	return b.String()
}

// splitMinimalSummaryChunks 以 targetRaw 估算最少块数 nStart（尽量以少块为主），从 nStart 向上找第一个满足单块 JSON 预算的 n。
// 按 n 均匀切分（优先靠近换行处切、不断 UTF-8），避免尾块过小或 JSON 转义膨胀后被反复二分切碎。
func splitMinimalSummaryChunks(text string, targetRaw, budgetJSON, maxSegments int) []string {
	text = strings.TrimSpace(text)
	if text == "" {
		return nil
	}
	if maxSegments <= 0 {
		maxSegments = summaryMaxSegments
	}
	if budgetJSON <= 0 {
		budgetJSON = summaryMaxPromptJSONBytes
	}
	nStart := 1
	if targetRaw > 0 {
		nStart = (len(text) + targetRaw - 1) / targetRaw
	}
	if nStart > maxSegments {
		nStart = maxSegments
	}
	for n := nStart; n <= maxSegments; n++ {
		chunks := splitSummaryIntoN(text, n)
		ok := len(chunks) > 0
		for i, c := range chunks {
			if strings.TrimSpace(c) == "" || summaryPromptJSONBytes(buildMapSummaryPrompt(c, i+1, len(chunks))) > budgetJSON {
				ok = false
				break
			}
		}
		if ok {
			return chunks
		}
	}
	return nil
}

// splitSummaryIntoN 把 text 按 rune 均匀切成 n 份（切点优先落在附近换行符后），拼接结果与原文字符完全一致。
func splitSummaryIntoN(text string, n int) []string {
	runes := []rune(text)
	total := len(runes)
	if n <= 1 || total == 0 {
		if strings.TrimSpace(text) == "" {
			return nil
		}
		return []string{text}
	}
	if n > total {
		n = total
	}
	pos := make([]int, n+1)
	pos[0] = 0
	pos[n] = total
	for i := 1; i < n; i++ {
		ideal := i * total / n
		loBound := pos[i-1] + 1
		if loBound < 1 {
			loBound = 1
		}
		hiBound := total - (n - i)
		chosen := ideal
		if chosen < loBound {
			chosen = loBound
		}
		if chosen > hiBound {
			chosen = hiBound
		}
		found := false
		for d := 0; d <= 300 && !found; d++ {
			for _, cand := range []int{ideal + d, ideal - d} {
				if cand >= loBound && cand <= hiBound && cand < total && runes[cand] == '\n' {
					chosen = cand + 1
					if chosen <= hiBound {
						found = true
						break
					}
					chosen = cand
					found = true
					break
				}
			}
		}
		pos[i] = chosen
	}
	out := make([]string, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, string(runes[pos[i]:pos[i+1]]))
	}
	return out
}

// runParallelSummaryTasks 以固定 workers 并发执行 tasks，结果按任务原始下标写回，保持输入顺序。
// 任一任务失败立即取消剩余未开始/进行中的任务并返回 false。
func runParallelSummaryTasks(ctx context.Context, workers int, tasks []string, fn func(int, string) (string, bool)) ([]string, bool) {
	if len(tasks) == 0 {
		return nil, false
	}
	if workers <= 1 || len(tasks) == 1 {
		out := make([]string, len(tasks))
		for i, task := range tasks {
			if ctx.Err() != nil {
				return nil, false
			}
			s, ok := fn(i, task)
			if !ok {
				return nil, false
			}
			out[i] = s
		}
		return out, true
	}

	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make([]string, len(tasks))
	jobs := make(chan int)
	var wg sync.WaitGroup
	var failOnce sync.Once
	failed := false

	count := workers
	if count > len(tasks) {
		count = len(tasks)
	}
	for w := 0; w < count; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-workCtx.Done():
					return
				case i, ok := <-jobs:
					if !ok {
						return
					}
					s, success := fn(i, tasks[i])
					if !success {
						failOnce.Do(func() { failed = true; cancel() })
						return
					}
					results[i] = s
				}
			}
		}()
	}

feedLoop:
	for i := range tasks {
		select {
		case <-workCtx.Done():
			break feedLoop
		case jobs <- i:
		}
	}
	close(jobs)
	wg.Wait()
	if failed || workCtx.Err() != nil {
		return nil, false
	}
	return results, true
}

// groupSummaryItemsForMerge 把相邻摘要按原顺序打包成若干组合并 prompt（每组不超单次 JSON 预算）。
// 返回的每个字符串就是一个合并任务的完整 prompt。
func groupSummaryItemsForMerge(items []string) []string {
	// 极端情况下单份摘要过长时先切块，保证任何单条都能独立成组。
	var flat []string
	for _, item := range items {
		for _, piece := range splitSummaryChunks(item, 96*1024) {
			flat = append(flat, piece)
		}
	}
	var prompts []string
	for i := 0; i < len(flat); {
		group := []string{flat[i]}
		j := i + 1
		for j < len(flat) {
			trial := append(append([]string(nil), group...), flat[j])
			if summaryPromptJSONBytes(buildSummaryMergePrompt(trial)) > summaryMaxPromptJSONBytes {
				break
			}
			group = trial
			j++
		}
		prompts = append(prompts, buildSummaryMergePrompt(group))
		i = j
	}
	return prompts
}

func buildSummaryMergePrompt(items []string) string {
	var b strings.Builder
	b.WriteString("你是网关内部的上下文压缩器。下面是按历史时间先后顺序排列的多份分段摘要，请把它们合并成一份自包含的完整总摘要。\n\n")
	b.WriteString("要求：\n")
	b.WriteString("1. 只输出合并后的摘要正文，不要寒暄、不要解释过程、不要调用任何工具。\n")
	b.WriteString("2. 严格保持各份摘要的先后顺序与逻辑衔接；保留用户目标与约束、文件路径与关键代码事实、决策原因、错误与解决办法、未完成事项与下一步、关键数字/ID/暗号。\n")
	b.WriteString("3. 去除重复表述但绝不遗漏独有事实，绝不编造摘要中没有的信息；精炼分点，建议不超过 3000 字。\n\n")
	for i, item := range items {
		b.WriteString("【第 ")
		b.WriteString(strconv.Itoa(i + 1))
		b.WriteString("/")
		b.WriteString(strconv.Itoa(len(items)))
		b.WriteString(" 份摘要】\n")
		b.WriteString(item)
		b.WriteString("\n\n")
	}
	b.WriteString("请输出合并后的完整总摘要：")
	return b.String()
}

func summaryPromptJSONBytes(prompt string) int {
	raw, _ := json.Marshal(map[string]string{"text_content": prompt})
	return len(raw)
}

// buildRollingSummaryPrompt 构造单段滚动总结指令：明确只输出合并后的摘要、不调用工具、保留具体事实且控制篇幅。
// 注意：只把「旧历史片段」放进这里，绝不混入客户端最后的用户指令/压缩指令。
func buildRollingSummaryPrompt(prevSummary, chunk string, idx, total int) string {
	var b strings.Builder
	b.WriteString("你是网关内部的上下文压缩器。请阅读下面的历史对话片段，把其中的关键信息合并进\"当前累计摘要\"，输出一份更新后的、自包含的完整摘要。\n\n")
	b.WriteString("要求：\n")
	b.WriteString("1. 只输出摘要正文，不要寒暄、不要解释过程、不要调用任何工具。\n")
	b.WriteString("2. 必须保留：用户目标与硬性约束、重要文件路径与关键代码事实、已做的重要决策与原因、遇到的错误与解决办法、未完成事项与下一步计划、关键数字/ID/名称等具体信息。\n")
	b.WriteString("3. 重复、闲聊与无效试探可以压缩，但绝不编造原文没有的信息，不要丢失具体的文件路径和关键参数。\n")
	b.WriteString("4. 控制篇幅：整份摘要精炼分点，建议不超过 2000 字，不要写成流水账。\n\n")
	b.WriteString("【当前累计摘要】\n")
	if strings.TrimSpace(prevSummary) == "" {
		b.WriteString("（暂无，这是第一段）")
	} else {
		b.WriteString(prevSummary)
	}
	b.WriteString("\n\n【本段历史原文（第 ")
	b.WriteString(fmt.Sprint(idx))
	b.WriteString("/")
	b.WriteString(fmt.Sprint(total))
	b.WriteString(" 段）】\n")
	b.WriteString(chunk)
	b.WriteString("\n\n请输出合并后的完整摘要：")
	return b.String()
}

// splitSummaryChunks 优先按段落边界（\n\n）切块；单个超长段落再按 UTF-8 字符边界硬切，保证不切断中文字符。
func splitSummaryChunks(text string, maxBytes int) []string {
	if maxBytes <= 0 {
		maxBytes = summaryMaxSegBytes
	}
	blocks := strings.Split(text, "\n\n")
	var chunks []string
	cur := ""
	flush := func() {
		if strings.TrimSpace(cur) != "" {
			chunks = append(chunks, cur)
		}
		cur = ""
	}
	for _, b := range blocks {
		if b == "" {
			continue
		}
		if len(b) > maxBytes {
			flush()
			for _, piece := range splitBytesByRunes(b, maxBytes) {
				if strings.TrimSpace(piece) != "" {
					chunks = append(chunks, piece)
				}
			}
			continue
		}
		if cur == "" {
			cur = b
			continue
		}
		if len(cur)+2+len(b) <= maxBytes {
			cur += "\n\n" + b
		} else {
			flush()
			cur = b
		}
	}
	flush()
	return chunks
}

func splitBytesByRunes(s string, maxBytes int) []string {
	if len(s) <= maxBytes {
		return []string{s}
	}
	var out []string
	start := 0
	curBytes := 0
	for i, r := range s {
		w := utf8.RuneLen(r)
		if curBytes > 0 && curBytes+w > maxBytes {
			out = append(out, s[start:i])
			start = i
			curBytes = 0
		}
		curBytes += w
	}
	if start < len(s) {
		out = append(out, s[start:])
	}
	return out
}

func halveUTF8String(s string) (string, string) {
	runes := []rune(s)
	if len(runes) < 2 {
		return s, ""
	}
	mid := len(runes) / 2
	return string(runes[:mid]), string(runes[mid:])
}
