package trae

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/backends/trae/upstream"
	"github.com/many-mouth/many-mouth/internal/core/model"
)

// --- V5 ---

func (p *Provider) v5AutoTool(ctx context.Context, convKey string, item map[string]any, arguments string) map[string]any {
	if strValue(item["name"]) != upstream.ViewImageName {
		return nil
	}
	callID := strValue(item["id"])
	v5Name := strValue(item["v5_name"])
	if v5Name == "" {
		v5Name = upstream.V5DeferTool
	}
	index := 0
	var args map[string]any
	if json.Unmarshal([]byte(arguments), &args) == nil && args != nil {
		index = intValue(args["index"])
	}
	ref := p.imageHistory.Get(ctx, convKey, index)
	if ref != nil {
		result := upstream.V5ToolResultEntry(callID, v5Name, fmt.Sprintf("已查看历史图片 #%d", index), false)
		result["images"] = []map[string]any{{"url": ref.ImageID, "media_type": ref.MediaType}}
		return result
	}
	return upstream.V5ToolResultEntry(callID, v5Name, fmt.Sprintf("没有找到历史图片 #%d", index), true)
}

// openNativeV5Chat 打开 V5 原生通道；不可用返回 false 由调用方回退 V3/文本。
func (p *Provider) openNativeV5Chat(ctx context.Context, req *model.ChatRequest, acct *model.AccountRef, token string, device account.DeviceProfile, resolved *upstream.ResolvedModel, fullFallback func() (model.ChatStream, error)) (model.ChatStream, bool) {
	busyDelays := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}
	transientDelays := []time.Duration{500 * time.Millisecond, 1500 * time.Millisecond}
	rebuilt := false
	rebuild := false
	var latestTurn *upstream.NativeTurn
	var stream model.ChatStream
	var promptChars int
	for {
		var turn *upstream.NativeTurn
		kind := ""
		var ok bool
		stream, ok = p.openNativeV5ChatWith(ctx, req, acct, token, device, resolved, nil, rebuild, "", 0, &turn, &kind, &promptChars)
		if ok {
			latestTurn = turn
			break
		}
		switch kind {
		case "busy":
			if len(busyDelays) > 0 {
				delay := busyDelays[0]
				busyDelays = busyDelays[1:]
				if !sleepCtx(ctx, delay) {
					return nil, false
				}
				continue
			}
		case "transient":
			if len(transientDelays) > 0 {
				delay := transientDelays[0]
				transientDelays = transientDelays[1:]
				if !sleepCtx(ctx, delay) {
					return nil, false
				}
				continue
			}
		case "rebuild":
			if !rebuilt {
				rebuilt = true
				convKey := req.ConversationID
				if convKey == "" {
					convKey = req.RequestID
				}
				if convKey != "" {
					if turn != nil && turn.ConversationID != "" {
						p.clearNativeSessions(ctx, convKey, acct.ID, "v5", turn.ConversationID)
					}
					pruneUnresumableV5Sessions(p, ctx, convKey, acct.ID)
				}
				rebuild = true
				continue
			}
		}
		return nil, false
	}
	if _, already := stream.(*nativeRewriteStream); already {
		return stream, true
	}
	// 插话同会话两步流内部自行完成 Step 1 回灌与 Step 2 落库，不包 v5RecoverStream/nativeRewriteStream，
	// 避免外层 reopen 把第一步已消费的工具结果重复 commit；事件/错误直达网关 preflight 处理。
	if ts, ok := stream.(*v5TwoStepStream); ok {
		return ts, true
	}
	if ps, ok := stream.(*summaryProgressStream); ok {
		return ps, true
	}
	clearSessions := func() {
		convKey := req.ConversationID
		if convKey == "" {
			convKey = req.RequestID
		}
		if convKey != "" && latestTurn != nil && latestTurn.ConversationID != "" {
			p.clearNativeSessions(ctx, convKey, acct.ID, "v5", latestTurn.ConversationID)
		}
	}
	openWithCap := func(capRunes int) (model.ChatStream, bool) {
		// rebuild=true 时下方不会加载本地旧会话，直接开新上下文，无需清空同 key 其它分支。
		var nextTurn *upstream.NativeTurn
		var nextChars int
		next, ok := p.openNativeV5ChatWith(ctx, req, acct, token, device, resolved, fullFallback, true, "", capRunes, &nextTurn, nil, &nextChars)
		if ok {
			promptChars = nextChars
			if nextTurn != nil {
				latestTurn = nextTurn
			}
		}
		return next, ok
	}
	rw := &nativeRewriteStream{
		inner: newV5RecoverStream(stream, ctx, p, req, acct, token, device, resolved, fullFallback), max: maxNativeRewriteAttempts,
		beforeReopen: func() {
			if p.billing != nil && latestTurn != nil {
				if sid := latestTurn.UsageID(); sid != "" {
					p.billing.Drop(sid, req.RequestID)
				}
			}
		},
		reopenWithCode: func(attempt int, code string) (model.ChatStream, bool) {
			note := ""
			if code == "tool_required" || code == "reasoning_only" {
				note = nativeRetryNote(code, req.ToolChoice)
			} else if latestTurn != nil {
				note = upstream.V5RetryRule(latestTurn.RejectedToolNames)
			}
			var nextTurn *upstream.NativeTurn
			next, ok := p.openNativeV5ChatWith(ctx, req, acct, token, device, resolved, fullFallback, true, note, 0, &nextTurn, nil, nil)
			if ok && nextTurn != nil {
				latestTurn = nextTurn
			}
			return next, ok
		},
	}
	// 服务端续聊关闭时整段重放纯透传：上游报超长不再缩小额度重试（预算裁剪只在续聊开启时允许）。
	tooLongAttempts := 3
	if !p.nativeContinuationEnabled() {
		tooLongAttempts = 0
	}
	return &v5TooLongRetryStream{
		inner: rw, maxAttempts: tooLongAttempts,
		promptChars:  func() int { return promptChars },
		reopen:       openWithCap,
		clearSession: clearSessions,
	}, true
}

// v5TooLongRetryStream 在尚未输出可见内容前遇到 4044（单条消息文字过长）
// 或 4026/context_length_exceeded（上下文超长）时，按缩小后的 prompt 预算
// 重建上下文并重试；无法重试时清掉本地旧会话，避免下次继续 resume 到坏上下文。
type v5TooLongRetryStream struct {
	inner          model.ChatStream
	maxPromptRunes int
	attempts       int
	maxAttempts    int
	emitted        bool
	promptChars    func() int
	reopen         func(capRunes int) (model.ChatStream, bool)
	clearSession   func()
}

func (s *v5TooLongRetryStream) clear() {
	if s.clearSession != nil {
		s.clearSession()
	}
}

func (s *v5TooLongRetryStream) Next(ctx context.Context) (model.ChatEvent, error) {
	for {
		ev, err := s.inner.Next(ctx)
		if err != nil {
			return ev, err
		}
		if ev.Type == model.EventError && ev.Err != nil {
			tooLong := upstream.IsMessageTooLong(ev.Err.Code, ev.Err.Message)
			contextLong := upstream.IsContextLengthExceeded(ev.Err.Code, ev.Err.Message)
			if tooLong || contextLong {
				if !s.emitted && s.attempts < s.maxAttempts {
					_ = s.inner.Close()
					base := s.maxPromptRunes
					if base <= 0 {
						base = s.promptChars()
					}
					nextCap := 0
					if contextLong {
						if base > 0 {
							nextCap = base / 2
							if nextCap < 4096 {
								nextCap = 4096
							}
						}
					} else {
						if base > 0 {
							nextCap = base / 4
						}
						if nextCap < 4096 {
							s.clear()
							return ev, nil
						}
					}
					// 重建前清掉本地旧会话，避免再次 resume 到已超限的上下文。
					s.clear()
					next, ok := s.reopen(nextCap)
					if !ok || next == nil {
						s.clear()
						return ev, nil
					}
					s.inner = next
					s.maxPromptRunes = nextCap
					s.attempts++
					s.emitted = false
					continue
				}
				s.clear()
				return ev, nil
			}
		}
		if v5StreamVisibleEvent(ev) {
			s.emitted = true
		}
		return ev, nil
	}
}

func (s *v5TooLongRetryStream) Close() error { return s.inner.Close() }

func (s *v5TooLongRetryStream) UsageSessionID() string {
	if p, ok := s.inner.(interface{ UsageSessionID() string }); ok {
		return p.UsageSessionID()
	}
	return ""
}

func (s *v5TooLongRetryStream) ChannelHint() string {
	if p, ok := s.inner.(interface{ ChannelHint() string }); ok {
		return p.ChannelHint()
	}
	return ""
}

func (s *v5TooLongRetryStream) AfterCompaction() bool {
	if p, ok := s.inner.(interface{ AfterCompaction() bool }); ok {
		return p.AfterCompaction()
	}
	return false
}

// buildV5ResumeMode 构造 V5 服务端续聊请求：
// crossModel=false：同模型走 V5BuildResumeBody，沿用原 context_id（不携带 run_context）。
// crossModel=true：换模型且多模型续聊开启，严禁复用旧 context_id（上游会静默沿用旧模型或 4001），
// 改用 V5BuildNewBody 不带 context_id、带原 HistoryIDs 和模型 B 的 run_context，上游下发绑定模型 B 的新 context_id。
// promptOverride 非空时直接作为本轮正文（插话两步 Step 2 只发插话文本），否则渲染 tail。
func (p *Provider) buildV5ResumeMode(ctx context.Context, req *model.ChatRequest, resolved *upstream.ResolvedModel, acct *model.AccountRef, token string, device account.DeviceProfile, imageKey string, historyRefs []upstream.ImageRef, entries []map[string]any, choice *model.ToolChoice, session *upstream.NativeSession, tail []model.Message, maxPromptRunes int, crossModel bool, promptOverride string) (*upstream.NativeTurn, map[string]any, int, bool) {
	if session == nil || len(session.HistoryIDs) == 0 {
		return nil, nil, 0, false
	}
	if !crossModel && session.ContextID == "" {
		return nil, nil, 0, false
	}
	var imageIDs []string
	var prompt string
	if promptOverride != "" {
		prompt = promptOverride
	} else {
		var prepared []model.Message
		var err error
		imageIDs, _, prepared, err = p.prepareNativeImages(ctx, req, resolved, acct.ID, token, acct.UserID, device, imageKey, tail)
		if err != nil {
			return nil, nil, 0, false
		}
		attachedIdx, _ := upstream.LastUserImage(prepared)
		blocks := upstream.RenderMessageBlocks(prepared, historyRefs, attachedIdx)
		if sys := systemMessagesForResume(req.Messages); len(sys) > 0 {
			blocks = append(upstream.RenderMessageBlocks(sys, nil, -1), blocks...)
		}
		prompt = upstream.JoinNativeBlocks(blocks, maxPromptRunes)
	}
	if rules := promptRules(choice, req.ParallelToolCalls, entries); rules != "" {
		prompt += rules
	}
	agentRunID := session.AgentRunID
	if agentRunID == "" {
		agentRunID = "r_" + randomHex(8)
	}
	historyIDs := append([]string(nil), session.HistoryIDs...)
	contextID := session.ContextID
	if crossModel {
		contextID = ""
	}
	turn := &upstream.NativeTurn{
		ConversationID: session.ConversationID, SessionID: session.ConversationID, TaskID: session.TaskID,
		AgentRunID: agentRunID, RequestSeq: 1, Protocol: "v5",
		ContextID: contextID, UserMessageID: "m_" + randomHex(8),
		HistoryIDs:      historyIDs,
		AfterCompaction: session.AfterCompaction,
	}
	// 续聊增量同样查 input.user_message 序列化 JSON 字节预算（NativeV5ReplayMaxBytes，900 KiB）：
	// 直接用真实 turn 与最终 body 构造函数测量，含 8KB 分片包装、规则尾缀、图片项与 JSON 转义。
	if crossModel {
		fittedBase, _ := fitResumePromptToBudget(prompt, NativeV5ReplayMaxBytes,
			func(text string) string { return text },
			func(text string) int {
				b := upstream.V5BuildNewBody(resolved, entries, text, turn, upstream.V5BodyOptions{
					Effort: req.ReasoningEffort, ImageIDs: imageIDs,
					HistoryIDList: historyIDs, AfterCompaction: session.AfterCompaction,
					NativeAvailableTools: p.cfg.NativeAvailableTools,
				})
				raw, _ := json.Marshal(b["input"].(map[string]any)["user_message"])
				return len(raw)
			})
		prompt = fittedBase
		// V5BuildNewBody 内部只追加一次幂等的 V5ToolProtocolRule 并自带模型 B 的 run_context，不含 context_id。
		body := upstream.V5BuildNewBody(resolved, entries, prompt, turn, upstream.V5BodyOptions{
			Effort: req.ReasoningEffort, ImageIDs: imageIDs,
			HistoryIDList:        historyIDs,
			AfterCompaction:      session.AfterCompaction,
			NativeAvailableTools: p.cfg.NativeAvailableTools,
		})
		delete(body, "context_id")
		return turn, body, utf8.RuneCountInString(prompt), true
	}
	wrapResume := func(text string) string {
		return upstream.V5PromptWithRules(text, entries, upstream.V5ResumeToolRule)
	}
	fittedBase, _ := fitResumePromptToBudget(prompt, NativeV5ReplayMaxBytes, wrapResume, func(finalPrompt string) int {
		b := upstream.V5BuildResumeBody(turn, finalPrompt, entries, upstream.V5BodyOptions{
			Effort: req.ReasoningEffort, ImageIDs: imageIDs, AfterCompaction: session.AfterCompaction,
		})
		raw, _ := json.Marshal(b["input"].(map[string]any)["user_message"])
		return len(raw)
	})
	prompt = wrapResume(fittedBase)
	body := upstream.V5BuildResumeBody(turn, prompt, entries, upstream.V5BodyOptions{
		Effort: req.ReasoningEffort, ImageIDs: imageIDs, AfterCompaction: session.AfterCompaction,
	})
	return turn, body, utf8.RuneCountInString(prompt), true
}

// buildV5FullReplay 构造全新会话全量重放请求：统一走 prepareUnifiedReplay 先量大小再压/裁流水线，
// 不再有积分/闸值换号压缩特例。
// V5PromptWithRules 幂等（prompt 已含 V5ToolProtocolRule 时 V5BuildNewBody 不会重复追加），
// 因此 buildPrompt 与最终 V5BuildNewBody 使用同一口径，Measure 直接量 finalPrompt 产出的 user_message。
func (p *Provider) buildV5FullReplay(ctx context.Context, req *model.ChatRequest, resolved *upstream.ResolvedModel, acct *model.AccountRef, token string, device account.DeviceProfile, imageKey, convKey string, historyRefs []upstream.ImageRef, entries []map[string]any, choice *model.ToolChoice, rebuild bool, retryNote string, maxPromptRunes int, outPromptChars *int) (*upstream.NativeTurn, map[string]any, bool, bool, int, error) {
	imageIDs, pairs, replayMessages, err := p.prepareNativeImages(ctx, req, resolved, acct.ID, token, acct.UserID, device, imageKey, req.Messages)
	if err != nil {
		return nil, nil, false, false, 0, err
	}
	attachedIdx, _ := upstream.LastUserImage(replayMessages)
	blocks := upstream.RenderMessageBlocks(replayMessages, historyRefs, attachedIdx)
	promptChars, promptBytes := upstream.NativeBlocksMetrics(blocks)
	// 服务端续聊关闭时整段重放是纯透传：不按预算裁剪、不折叠、不总结，超限交给上游报错
	// （与 V3 口径一致，上游明确返回超长后也不再缩小额度重放，超限错误直接透出）。
	rawReplay := !p.nativeContinuationEnabled()
	limit := 0
	if !rawReplay {
		limit = computeNativeHistoryLimitForSize(promptChars, promptBytes, resolved, p.cfg.NativeHistoryRatio, p.cfg.NativeHistoryChars, convKey)
		if maxPromptRunes > 0 && (limit == 0 || maxPromptRunes < limit) {
			limit = maxPromptRunes
		}
	}
	// 字节预算：V5 上游卡 input.user_message JSON 1 MiB 硬墙（403/4011），user_message 字节预算取 900 KiB。
	rulesPart := promptRules(choice, req.ParallelToolCalls, entries)
	retryPart := ""
	if rebuild && retryNote != "" {
		retryPart = retryNote
	}
	buildPrompt := func(text string) string {
		return upstream.V5PromptWithRules(text+rulesPart, entries, upstream.V5ToolProtocolRule) + retryPart
	}
	// 按序列化后 input.user_message 的真实 JSON 字节数计量（含 8KB 分片包装、规则后缀、JSON 转义与图片项）。
	// 入参 finalPrompt 已是 BuildPrompt 包装后的最终文本，绝不再调 buildPrompt 二次包装。
	probeTurn := &upstream.NativeTurn{ConversationID: convKey, SessionID: convKey, AgentRunID: "r_probe", RequestSeq: 1, Protocol: "v5", UserMessageID: "m_probe"}
	measureUserMessage := func(finalPrompt string) int {
		b := upstream.V5BuildNewBody(resolved, entries, finalPrompt, probeTurn, upstream.V5BodyOptions{Effort: req.ReasoningEffort, ImageIDs: imageIDs})
		raw, _ := json.Marshal(b["input"].(map[string]any)["user_message"])
		return len(raw)
	}
	res := prepareUnifiedReplay(UnifiedReplayInput{
		Messages:     replayMessages,
		ImageRefs:    historyRefs,
		Limit:        limit,
		BudgetBytes:  NativeV5ReplayMaxBytes,
		SummarizeOld: p.makeReplaySummarizer(ctx, req, resolved, acct),
		BuildPrompt:  buildPrompt,
		Measure:      measureUserMessage,
		Raw:          rawReplay,
	})
	contextPartial := res.Partial
	localCompressed := res.Compacted
	prompt := res.Prompt
	if outPromptChars != nil {
		*outPromptChars = utf8.RuneCountInString(prompt)
	}
	historyPromptChars := 0
	if !rebuild {
		historyPromptChars = utf8.RuneCountInString(prompt)
	}
	convID := randomHex(12)
	turn := &upstream.NativeTurn{
		ConversationID: convID, SessionID: convID, AgentRunID: "r_" + randomHex(8),
		RequestSeq: 1, Protocol: "v5", UserMessageID: "m_" + randomHex(8),
	}
	availableTools := ""
	if p.cfg != nil {
		availableTools = p.cfg.NativeAvailableTools
	}
	// V5PromptWithRules 幂等：prompt 已是 res.Prompt 最终文本，V5BuildNewBody 不会二次追加工具协议规则。
	body := upstream.V5BuildNewBody(resolved, entries, prompt, turn, upstream.V5BodyOptions{
		Effort: req.ReasoningEffort, ImageIDs: imageIDs, NativeAvailableTools: availableTools,
	})
	if len(pairs) > 0 && p.imageHistory != nil {
		_, _ = p.imageHistory.Append(ctx, imageKey, pairs)
	}
	return turn, body, contextPartial, localCompressed, historyPromptChars, nil
}

func lastV5RewriteableCode(events []model.ChatEvent) bool {
	for i := len(events) - 1; i >= 0; i-- {
		if events[i].Type == model.EventError && events[i].Err != nil {
			switch events[i].Err.Code {
			case "reasoning_only", "tool_call_failed", "unrecognized_tool_call", "tool_required":
				return true
			}
			return false
		}
	}
	return false
}

func sleepCtx(ctx context.Context, delay time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(delay):
		return true
	}
}

func (p *Provider) openNativeV5ChatWith(ctx context.Context, req *model.ChatRequest, acct *model.AccountRef, token string, device account.DeviceProfile, resolved *upstream.ResolvedModel, fullFallback func() (model.ChatStream, error), rebuild bool, retryNote string, maxPromptRunes int, outTurn **upstream.NativeTurn, outKind *string, outPromptChars *int) (model.ChatStream, bool) {
	_ = fullFallback
	if p == nil || p.nativeSessions == nil || p.cfg == nil || !p.cfg.NativeV5 {
		return nil, false
	}
	choice := req.ToolChoice
	hasToolResult := false
	for _, msg := range req.Messages {
		if msg.Role == model.RoleTool {
			hasToolResult = true
			break
		}
	}
	if hasToolResult && choice != nil && choice.Mode != "none" {
		choice = nil
	}
	reqTools := req.Tools
	noneToolChoice := choice != nil && choice.Mode == "none"
	if noneToolChoice {
		reqTools = nil
		choice = nil
	}
	convKey := req.ConversationID
	if convKey == "" {
		convKey = req.RequestID
	}
	if convKey == "" {
		convKey = "native-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	}
	modelKeyStr := modelKey(req.Model)
	imageKey := imageHistoryKey(req, convKey)
	historyRefs := p.historyImageRefs(ctx, imageKey)
	hasAnyImages := len(historyRefs) > 0 || len(upstream.ToolImageURLs(req.Messages)) > 0 || messagesHaveImages(req.Messages)
	entries, backMap := upstream.NativeToolsForRequest(reqTools, choice, true, hasAnyImages)
	if noneToolChoice {
		entries, backMap = nil, map[string]string{}
	}
	// 纯文本请求也走 V5；没有工具定义时 entries 为空是正常情况，
	// 只有请求带工具却筛不出任何条目时才视为不可用。
	if len(entries) == 0 && len(reqTools) > 0 {
		return nil, false
	}
	// rebuild=true 只跳过纯文本 resumeSession，仍允许 pending 工具结果提交到原上下文（rewrite 依赖此行为）。
	// 内部一次性总结请求完全不读本地会话书签；服务端续聊关闭时同样不读（pending 续接与 resume 都依赖服务端状态复用）。
	var sessions []*upstream.NativeSession
	if p.nativeContinuationEnabled() && !inReplaySummaryInternal(ctx) {
		if list, err := p.nativeSessions.ListMeta(ctx, convKey); err == nil {
			for _, item := range list {
				if item == nil || item.Protocol != "v5" || !p.canReuseNativeSession(item, modelKeyStr) {
					continue
				}
				if !upstream.StateIsFresh(item, int64(p.cfg.NativeHistoryTTL)) {
					continue
				}
				sessions = append(sessions, item)
			}
		}
	}
	var session *upstream.NativeSession
	var matched []map[string]any
	var contents map[string]string
	for _, candidate := range sessions {
		if candidate == nil || candidate.AccountID != acct.ID || len(candidate.Pending) == 0 || candidate.ContextID == "" {
			continue
		}
		// Pending 工具结果属于发起调用时的旧模型任务，仅同模型匹配；跨模型只对 resumeSession 开放。
		if sessionModelChanged(candidate, modelKeyStr) {
			continue
		}
		hit, hitContents := upstream.PendingForMessages(candidate, req.Messages)
		if len(hit) > len(matched) {
			session, matched, contents = candidate, hit, hitContents
		}
	}
	twoStepFollowup := false
	followupPrompt := ""
	if session != nil && upstream.BuiltinSubagentPending(session.Pending) {
		// 内建子代理 pending 维持原有清理行为。
		_ = p.nativeSessions.Clear(ctx, convKey, session.ConversationID)
		session, matched, contents = nil, nil, nil
	} else if session != nil && len(matched) > 0 && (upstream.HasFollowupInstruction(session, req.Messages, backMap) || session.DeferredFollowup != "") {
		// 插话来源二选一：本轮请求里锚点之后的新插话，或上轮插话两步 Step 1 又产出客户端工具调用时暂存的待送插话；
		// 两者都有时按「先待送、后新句」拼成同一段插话正文，等工具循环结束一起补发。
		fp := session.DeferredFollowup
		eligible := !upstream.HasFollowupInstruction(session, req.Messages, backMap)
		if newFP, ok := followupPromptAfterPending(session, req.Messages); ok && newFP != "" {
			if fp == "" {
				fp = newFP
			} else {
				fp = fp + "\n\n" + newFP
			}
			eligible = true
		}
		if p.nativeContinuationEnabled() && eligible && fp != "" && v5ClientPendingAllMatched(session, matched, backMap) {
			// 插话：绝不清好书签，走同会话内部两步（先回灌工具结果，再同会话发插话）。
			twoStepFollowup = true
			followupPrompt = fp
		} else {
			// 不满足两步条件也不 Clear 好书签：resumeSession 要求 Pending 为空不会误续它，
			// 下方自然落全新会话全量重放（prepareUnifiedReplay 补悬空取消占位，新 convID 新行不覆盖旧行）。
			session, matched, contents = nil, nil, nil
		}
	}
	var v5Lease func()
	if session != nil && len(matched) > 0 {
		v5Lease = p.acquireUpstreamSession(acct.ID, session.ConversationID)
		if v5Lease == nil {
			// 同一上游会话正被另一请求使用，跳过 pending 续接，回退新上下文全量重放。
			session, matched, contents = nil, nil, nil
			twoStepFollowup = false
			followupPrompt = ""
		}
	}
	// 服务端续聊：上一轮在同一 V5 上下文已完成、客户端完整历史链 chain_sig 对得上且会话未忙碌时，
	// 复用 context_id + history_id_list（多模型续聊开启时跨模型走无 context_id + history_id_list 建新上下文），只发本轮新消息。
	var resumeSession *upstream.NativeSession
	if !rebuild && p.nativeContinuationEnabled() && (session == nil || len(matched) == 0) {
		for _, candidate := range sessions {
			if candidate == nil || candidate.AccountID != acct.ID || len(candidate.Pending) > 0 ||
				candidate.ContextID == "" || len(candidate.HistoryIDs) == 0 || candidate.ContSig == "" || candidate.ChainSig == "" {
				continue
			}
			// 多模型续聊关闭时换模型不复用旧 context_id（上游会静默沿用旧模型或 4001），直接走全量重放。
			if sessionModelChanged(candidate, modelKeyStr) && !p.multiModelContinuationEnabled() {
				continue
			}
			if _, ok := continuationTail(req.Messages, candidate.ContSig, candidate.ChainSig); ok {
				if release := p.acquireUpstreamSession(candidate.AccountID, candidate.ConversationID); release != nil {
					resumeSession, v5Lease = candidate, release
					break
				}
			}
		}
	}
	leaseOwnedByStream := false
	defer func() {
		if !leaseOwnedByStream && v5Lease != nil {
			v5Lease()
		}
	}()
	retries := 0
	if p.cfg.NativeRetries > 0 {
		retries = p.cfg.NativeRetries
	}
	internalTools := v5InternalTools(req.Tools, hasAnyImages, noneToolChoice)
	if twoStepFollowup && session != nil && v5Lease != nil {
		tsSession := session
		tsMatched := append([]map[string]any(nil), matched...)
		tsContents := make(map[string]string, len(contents))
		for k, v := range contents {
			tsContents[k] = v
		}
		fallbackReplay := func(fbCtx context.Context) (model.ChatStream, error) {
			fbTurn, fbBody, fbPartial, fbCompressed, fbHistChars, err := p.buildV5FullReplay(fbCtx, req, resolved, acct, token, device, imageKey, convKey, historyRefs, entries, choice, true, "", 0, nil)
			if err != nil {
				return nil, err
			}
			stream, ok := p.runV5TurnStream(fbCtx, v5TurnStreamParams{
				Req: req, Acct: acct, Token: token, Device: device,
				ConvKey: convKey, ModelKeyStr: modelKeyStr, ImageKey: imageKey,
				Choice: choice, BackMap: backMap, InternalTools: internalTools,
				Turn: fbTurn, Body: fbBody, ContextPartial: true, LocalCompressed: fbCompressed, ContextTrimmed: fbPartial,
				HistoryPromptChars: fbHistChars, StreamRetries: retries, IsContinuation: false,
				FullFallback: fullFallback, Lease: nil,
			}, nil, nil)
			if !ok || stream == nil {
				return nil, nativeAccountFault(model.NewAPIError(http.StatusBadGateway, "native_unavailable", "native v5 fallback full replay unavailable"), false)
			}
			return stream, nil
		}
		ts := newV5TwoStepStream(ctx, v5TwoStepParams{
			P: p, Req: req, Acct: acct, Token: token, Device: device, Resolved: resolved,
			ConvKey: convKey, ModelKeyStr: modelKeyStr, ImageKey: imageKey,
			Entries: entries, Choice: choice, BackMap: backMap, InternalTools: internalTools,
			Session: tsSession, Matched: tsMatched, Contents: tsContents, FollowupPrompt: followupPrompt,
			Retries: retries, Lease: v5Lease, FallbackReplay: fallbackReplay,
		})
		leaseOwnedByStream = true
		if outTurn != nil {
			*outTurn = &upstream.NativeTurn{ConversationID: tsSession.ConversationID, SessionID: tsSession.ConversationID, ContextID: tsSession.ContextID, Protocol: "v5"}
		}
		if outPromptChars != nil {
			*outPromptChars = utf8.RuneCountInString(followupPrompt)
		}
		return ts, true
	}
	var turn *upstream.NativeTurn
	var body map[string]any
	isContinuation := session != nil && len(matched) > 0
	// contextPartial 标记本轮发往上游的 prompt 只是客户端请求的一部分（服务端续聊只发尾段，或全量重放被裁剪），
	// 上游上报的 prompt_tokens 才是模型真实上下文，网关据此豁免 inputFloor。
	contextPartial := false
	// contextTrimmed 标记本轮全量重放被预算裁切（res.Partial），正常续聊/衔接只发尾段不算裁切。
	contextTrimmed := false
	// localCompressed 标记本轮全量重放发生了本地安全折叠压缩，用量事件据此标记 ContextCompacted / ContextGatewayCompacted。
	localCompressed := false
	historyPromptChars := 0
	if isContinuation {
		contextPartial = true
		// 仅续接尚未回传结果的工具任务（等同 V3 commit 的工具轮续接），不做用户追问上下文续用。
		v5Turn := &upstream.NativeTurn{
			ConversationID: session.ConversationID, SessionID: session.ConversationID,
			AgentRunID: session.AgentRunID, RequestSeq: 1, Protocol: "v5",
			ContextID: session.ContextID, UserMessageID: session.UserMessageID,
			HistoryIDs:      append([]string(nil), session.HistoryIDs...),
			AfterCompaction: session.AfterCompaction,
		}
		results := v5ToolResultsForSession(ctx, p, acct, token, device, session, matched, contents, req.Messages)
		body = upstream.V5BuildContinueBody(v5Turn, results, nil, session.AfterCompaction)
		turn = v5Turn
	}
	if turn == nil && resumeSession != nil {
		crossModel := sessionModelChanged(resumeSession, modelKeyStr) && p.multiModelContinuationEnabled()
		if tail, ok := continuationTail(req.Messages, resumeSession.ContSig, resumeSession.ChainSig); ok {
			if resumedTurn, resumedBody, resumedChars, ok := p.buildV5ResumeMode(ctx, req, resolved, acct, token, device, imageKey, historyRefs, entries, choice, resumeSession, tail, maxPromptRunes, crossModel, ""); ok {
				turn, body = resumedTurn, resumedBody
				contextPartial = true
				if outPromptChars != nil {
					*outPromptChars = resumedChars
				}
			} else if v5Lease != nil {
				v5Lease()
				v5Lease = nil
			}
		} else if v5Lease != nil {
			v5Lease()
			v5Lease = nil
		}
	}
	if turn == nil {
		// 新用户轮一律本地拼装完整 prompt 全新上下文发起，不复用服务端 context_id / history_id_list。
		// 非工作轮超预算可能先做模型分段总结：流式请求包一层惰性提示流，先给客户端发「压缩中…」再后台压缩。
		_, rawProbeBytes := upstream.NativeBlocksMetrics(upstream.RenderMessageBlocks(req.Messages, historyRefs, -1))
		mayCompress := p.nativeContinuationEnabled() && req.Stream && !isToolLoopTail(req.Messages) && (rawProbeBytes > NativeV5ReplayMaxBytes*3/4 || maxPromptRunes > 0)
		if mayCompress {
			if v5Lease != nil {
				v5Lease()
				v5Lease = nil
			}
			leaseOwnedByStream = true
			startCompressReplay := func(runCtx context.Context) (model.ChatStream, error) {
				fullTurn, fullBody, fullPartial, fullCompressed, fullHistChars, err := p.buildV5FullReplay(runCtx, req, resolved, acct, token, device, imageKey, convKey, historyRefs, entries, choice, rebuild, retryNote, maxPromptRunes, nil)
				if err != nil {
					return nil, err
				}
				stream, ok := p.runV5TurnStream(runCtx, v5TurnStreamParams{
					Req: req, Acct: acct, Token: token, Device: device,
					ConvKey: convKey, ModelKeyStr: modelKeyStr, ImageKey: imageKey,
					Choice: choice, BackMap: backMap, InternalTools: internalTools,
					Turn: fullTurn, Body: fullBody, ContextPartial: fullPartial, LocalCompressed: fullCompressed, ContextTrimmed: fullPartial,
					HistoryPromptChars: fullHistChars, StreamRetries: retries, IsContinuation: false,
					FullFallback: fullFallback, Lease: nil,
				}, nil, nil)
				if !ok || stream == nil {
					return nil, nativeAccountFault(model.NewAPIError(http.StatusBadGateway, "native_unavailable", "native v5 full replay unavailable"), false)
				}
				return stream, nil
			}
			return newSummaryProgressStream(ctx, "v5", startCompressReplay), true
		}
		fullTurn, fullBody, fullPartial, fullCompressed, fullHistChars, err := p.buildV5FullReplay(ctx, req, resolved, acct, token, device, imageKey, convKey, historyRefs, entries, choice, rebuild, retryNote, maxPromptRunes, outPromptChars)
		if err != nil {
			return nil, false
		}
		turn, body = fullTurn, fullBody
		contextPartial = fullPartial
		contextTrimmed = fullPartial
		localCompressed = fullCompressed
		historyPromptChars = fullHistChars
	}
	streamRetries := retries
	if isContinuation {
		streamRetries = 0
	}
	// 流的所有权（含租约释放）交给 runV5TurnStream：ok=false 或流结束/关闭时都会释放。
	leaseOwnedByStream = true
	return p.runV5TurnStream(ctx, v5TurnStreamParams{
		Req: req, Acct: acct, Token: token, Device: device,
		ConvKey: convKey, ModelKeyStr: modelKeyStr, ImageKey: imageKey,
		Choice: choice, BackMap: backMap, InternalTools: internalTools,
		Turn: turn, Body: body, ContextPartial: contextPartial, LocalCompressed: localCompressed, ContextTrimmed: contextTrimmed,
		HistoryPromptChars: historyPromptChars, StreamRetries: streamRetries, IsContinuation: isContinuation,
		FullFallback: fullFallback, Lease: v5Lease,
	}, outTurn, outKind)
}

type v5TurnStreamParams struct {
	Req                *model.ChatRequest
	Acct               *model.AccountRef
	Token              string
	Device             account.DeviceProfile
	ConvKey            string
	ModelKeyStr        string
	ImageKey           string
	Choice             *model.ToolChoice
	BackMap            map[string]string
	InternalTools      map[string]bool
	Turn               *upstream.NativeTurn
	Body               map[string]any
	ContextPartial     bool
	ContextTrimmed     bool
	LocalCompressed    bool
	HistoryPromptChars int
	StreamRetries      int
	IsContinuation     bool
	FullFallback       func() (model.ChatStream, error)
	Lease              func()
}

// runV5TurnStream 执行一轮 V5 流（计费、V5AdaptFull、落库签名、首事件 peek 返回）。
// 原 openNativeV5ChatWith 后半段原样抽取，普通续聊/全量重放与插话两步 Step 2 共用同一套落库与收尾逻辑。
func (p *Provider) runV5TurnStream(ctx context.Context, in v5TurnStreamParams, outTurn **upstream.NativeTurn, outKind *string) (model.ChatStream, bool) {
	req, acct, token, device := in.Req, in.Acct, in.Token, in.Device
	convKey, modelKeyStr, imageKey := in.ConvKey, in.ModelKeyStr, in.ImageKey
	choice, backMap, internalTools := in.Choice, in.BackMap, in.InternalTools
	turn, body := in.Turn, in.Body
	contextPartial, contextTrimmed, localCompressed, historyPromptChars := in.ContextPartial, in.ContextTrimmed, in.LocalCompressed, in.HistoryPromptChars
	streamRetries, isContinuation := in.StreamRetries, in.IsContinuation
	fullFallback, v5Lease := in.FullFallback, in.Lease

	origContextID := turn.ContextID
	origHistLen := len(turn.HistoryIDs)
	streamCtx, cancel := context.WithCancel(ctx)
	streamCtx = upstream.WithNativeRequestID(streamCtx, req.RequestID)
	s := &nativeChatStream{out: make(chan model.ChatEvent, 32), cancel: cancel, ctx: streamCtx, channel: "v5", usageID: turn.UsageID(), afterComp: turn.AfterCompaction, convID: turn.ConversationID, leaseRelease: v5Lease}
	toolsExpected := len(req.Tools) > 0 && (choice == nil || choice.Mode != "none")
	tr := &upstream.Translator{
		Tools: req.Tools, ToolsExpected: toolsExpected, ToolSchemas: upstream.ToolSchemaMap(req.Tools),
		ToolsRequired:      toolsExpected && choice != nil && choice.Mode == "required",
		ReasoningAsContent: p.cfg.ReasoningAsContent, StrictToolArgs: true,
		StreamToolArgs: true,
	}
	go func() {
		defer close(s.out)
		defer cancel()
		defer s.releaseLease()
		if p.billing != nil {
			p.billing.Before(streamCtx, turn.UsageID(), token, req.RequestID, acct.ID, modelKeyStr)
		}
		usageSeen := false
		streamCompacted := false
		billingDone := false
		var billingPrompt, billingReported, billingCompletion, billingCached int
		var billingWeight float64
		if p.billing != nil {
			defer func() {
				if !billingDone {
					p.billing.Drop(turn.UsageID(), req.RequestID)
				}
			}()
		}
		events := upstream.V5AdaptFull(streamCtx, p.client, p.cfg, p.endpoints, token, acct.UserID, device, turn, body, backMap, streamRetries, upstream.V5AdaptOptions{
			AutoTool: func(item map[string]any, arguments string) map[string]any {
				return p.v5AutoTool(streamCtx, imageKey, item, arguments)
			},
			InternalTools: internalTools,
		})
		var finalEvents []model.ChatEvent
		hadError := false
		serverActivity := false
		errorPath := false
		for raw := range events {
			name, _ := raw["event"].(string)
			data, _ := raw["data"].(map[string]any)
			if name == "token_usage" && data != nil {
				if c, ok := data["upstream_compaction"].(bool); ok && c {
					streamCompacted = true
				}
			}
			if name == "error" {
				errorPath = true
				hadError = true
				if strValue(data["code"]) == "missing_history" {
					data["code"] = "history_missing"
				}
				if strValue(data["code"]) == "history_missing" && turn != nil {
					// 服务端找不到上下文：清掉本账号的坏会话，错误交给网关换号后裁切重放。
					p.clearNativeSessions(streamCtx, convKey, acct.ID, "v5", turn.ConversationID)
				}
				if fallback, _ := data["fallback"].(bool); fallback {
					code := strValue(data["code"])
					message := strValue(data["message"])
					finalEvents = append(finalEvents, model.ChatEvent{Type: model.EventError, Err: nativeAccountFault(&model.APIError{Status: http.StatusBadGateway, Code: "native_fallback", Message: upstream.ErrorMessageWithCode(message, code)}, false)})
				} else {
					finalEvents = append(finalEvents, model.ChatEvent{Type: model.EventError, Err: nativeV5ErrorAPIError(data)})
				}
				// 等适配器完全退出，确保 turn 状态不再并发写入，再做收尾。
				for range events {
				}
				break
			}
			serverActivity = true
			for _, outEv := range tr.FeedEvent(name, data) {
				if (streamCompacted || localCompressed) && outEv.Usage != nil {
					outEv.ContextCompacted = true
					if localCompressed {
						outEv.ContextGatewayCompacted = true
					}
				}
				if contextPartial && outEv.Usage != nil {
					outEv.ContextPartial = true
				}
				if contextTrimmed && outEv.Usage != nil {
					outEv.ContextTrimmed = true
				}
				if outEv.Type == model.EventUsage && outEv.Usage != nil && !usageSeen {
					usageSeen = true
					if historyPromptChars > 0 && outEv.Usage.PromptTokens > 0 {
						upstream.RememberTextHistoryRatio(convKey, historyPromptChars, outEv.Usage.PromptTokens)
					}
					if p.billing != nil {
						billingPrompt = turn.BilledPromptTokens
						billingReported = outEv.Usage.PromptTokens
						billingWeight = nativeBillingWeight(p.db, turn.BilledPromptTokens, turn.BilledCachedTokens, turn.BilledCompletionTokens)
						billingCompletion = turn.BilledCompletionTokens
						billingCached = turn.BilledCachedTokens
					}
				}
				if outEv.Type == model.EventFinish || outEv.Type == model.EventError {
					if outEv.Type == model.EventError {
						hadError = true
					}
					finalEvents = append(finalEvents, outEv)
					continue
				}
				s.emit(outEv)
			}
		}
		if !errorPath && !tr.IsFinalized() {
			for _, outEv := range tr.Finalize() {
				if outEv.Type == model.EventError {
					hadError = true
				}
				finalEvents = append(finalEvents, outEv)
			}
		}
		if p.billing != nil {
			if !usageSeen || hadError {
				p.billing.Drop(turn.UsageID(), req.RequestID)
			} else {
				billingDone = true
				afterCtx, afterCancel := context.WithTimeout(context.Background(), 3*time.Second)
				p.billing.After(afterCtx, turn.UsageID(), req.RequestID, billingPrompt, billingReported, billingWeight, billingCompletion, billingCached)
				afterCancel()
			}
		}
		s.setMeta(turn.UsageID(), turn.AfterCompaction)
		// 本轮确实在服务端启动过才发 stop；HTTP 层直接拒绝时不动旧的健康上下文。
		turnStarted := serverActivity || (turn.ContextID != "" && turn.ContextID != origContextID) || len(turn.HistoryIDs) > origHistLen
		stopSent := !turn.Completed && turnStarted && stopV5OnIncomplete(p, token, acct.UserID, device, turn)
		// 只保存自然完整结束的轮次；未完成/取消/出错轮次不覆盖好会话，已 stop 或半截上下文直接剔除。
		canSave := turn.Completed && !hadError && !stopSent && streamCtx.Err() == nil && !inReplaySummaryInternal(streamCtx)
		saveCtx, saveCancel := context.WithTimeout(context.Background(), 3*time.Second)
		contSig, chainSig := "", ""
		if p.nativeContinuationEnabled() && turn.ContextID != "" && len(turn.HistoryIDs) > 0 {
			replyText := s.textSnapshot()
			contSig = assistantTextSig(replyText)
			if contSig != "" {
				chainSig = historyChainSigWithReply(req.Messages, replyText)
			}
		}
		if len(turn.Pending) > 0 {
			chainSig = upstream.PendingSessionBaseSig(req.Messages, turn.Pending)
		}
		if canSave && (len(turn.Pending) > 0 || contSig != "") {
			p.persistNativeSession(saveCtx, convKey, turn.ConversationID, turn.TaskID, turn.AgentRunID, acct.ID, turn.RequestSeq, turn.Pending, "v5", turn.ContextID, turn.UserMessageID, turn.HistoryIDs, nil, turn.AutoResults, turn.AfterCompaction, req.ConversationFamily, modelKeyStr, contSig, chainSig, "")
			// 只回收本身不可续聊的死会话行，保留有完整 chain_sig 的其它对话分支。
			pruneUnresumableV5Sessions(p, saveCtx, convKey, acct.ID)
			// 隐式会话第 1 轮：按本轮回复重算「完整键」再落一份会话并补粘性绑定，保证第 2 轮起能续聊（与 V3 同逻辑）。
			if p.nativeContinuationEnabled() {
				if fullKey, ok := p.postReplyConversationKey(req, s.textSnapshot()); ok && fullKey != convKey {
					p.persistNativeSession(saveCtx, fullKey, turn.ConversationID, turn.TaskID, turn.AgentRunID, acct.ID, turn.RequestSeq, turn.Pending, "v5", turn.ContextID, turn.UserMessageID, turn.HistoryIDs, nil, turn.AutoResults, turn.AfterCompaction, req.ConversationFamily, modelKeyStr, contSig, chainSig, "")
					p.BindConversationAccount(saveCtx, fullKey, acct.ID)
				}
			}
		} else if turn.ConversationID != "" && p.nativeSessions != nil && !inReplaySummaryInternal(streamCtx) {
			// 可重写错误（模型本轮格式抽风）发生前，原 pending 会话行在重开时仍需用来续接原上下文，不能先删。
			keepForRewrite := isContinuation && hadError && lastV5RewriteableCode(finalEvents)
			if !keepForRewrite {
				_ = p.nativeSessions.Clear(saveCtx, convKey, turn.ConversationID)
			}
			pruneUnresumableV5Sessions(p, saveCtx, convKey, acct.ID)
		}
		saveCancel()
		// 持久化完成后再放最终事件，避免 nativeRewriteStream 在落库前 reopen。
		for _, ev := range finalEvents {
			if (streamCompacted || localCompressed) && ev.Usage != nil {
				ev.ContextCompacted = true
				if localCompressed {
					ev.ContextGatewayCompacted = true
				}
			}
			if contextPartial && ev.Usage != nil {
				ev.ContextPartial = true
			}
			if contextTrimmed && ev.Usage != nil {
				ev.ContextTrimmed = true
			}
			s.emit(ev)
		}
	}()
	if outTurn != nil {
		*outTurn = turn
	}
	first, gotFirst, peekStream, err := firstNativeEvent(ctx, s, nativeFirstPeekTimeout)
	if err != nil {
		_ = s.Close()
		return nil, false
	}
	if !gotFirst {
		return newFallbackPeekStream(peekStream, fullFallback, func(apiErr *model.APIError) {
			kind := upstream.V5ErrorKind(errors.New(apiErr.Message))
			// busy/transient 时原会话状态仍有效；其它失败清理对应会话再回退，
			// 避免回退后继续续上坏上下文。
			if kind != "busy" && kind != "transient" && p.nativeSessions != nil {
				_ = p.nativeSessions.Clear(ctx, convKey, turn.ConversationID)
			}
		}), true
	}
	if first.Type == model.EventError && isFallbackError(first.Err) {
		kind := upstream.V5ErrorKind(errors.New(first.Err.Message))
		_ = s.Close()
		// busy/transient 时原会话状态仍有效，重试会继续用它；其它失败才清理，
		// 避免重建时续上坏上下文。
		if kind != "busy" && kind != "transient" && p.nativeSessions != nil {
			_ = p.nativeSessions.Clear(ctx, convKey, turn.ConversationID)
		}
		if outKind != nil {
			*outKind = kind
		}
		return nil, false
	}
	if first.Type == model.EventError {
		_ = s.Close()
		return &firstErrorStream{err: first.Err}, true
	}
	return &peekedStream{inner: s, first: &first}, true
}
