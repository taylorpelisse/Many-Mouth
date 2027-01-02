package trae

import (
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/backends/trae/upstream"
	"github.com/many-mouth/many-mouth/internal/core/model"
)

// v5InternalTools 计算 V5 网关内部代答工具集合（与原有流内逻辑一致）。
func v5InternalTools(tools []model.Tool, hasAnyImages, noneToolChoice bool) map[string]bool {
	internalTools := map[string]bool{}
	clientDeclaresViewImage := false
	for _, t := range tools {
		if t.Function.Name == upstream.ViewImageName {
			clientDeclaresViewImage = true
			break
		}
	}
	if !clientDeclaresViewImage && hasAnyImages && !noneToolChoice {
		internalTools[upstream.ViewImageName] = true
	}
	return internalTools
}

// v5ToolResultsForSession 构造 V5 工具结果回灌条目（session.AutoResults + 客户端已匹配工具结果 + 图片上传）。
// 供普通 isContinuation 分支与插话同会话两步的 Step 1 共用。
func v5ToolResultsForSession(ctx context.Context, p *Provider, acct *model.AccountRef, token string, device account.DeviceProfile, session *upstream.NativeSession, matched []map[string]any, contents map[string]string, messages []model.Message) []map[string]any {
	results := make([]map[string]any, 0, len(matched)+len(session.AutoResults))
	results = append(results, session.AutoResults...)
	resultMsgs := upstream.PendingToolResultMessages(session, messages)
	for _, item := range matched {
		callID := strValue(item["id"])
		v5Name := strValue(item["v5_name"])
		if v5Name == "" {
			v5Name = upstream.V5DeferTool
		}
		isErr := false
		var imageParts []model.ContentPart
		if msg, ok := resultMsgs[callID]; ok {
			isErr = toolResultFailedMessage(msg)
			imageParts = msg.Content
		}
		result := upstream.V5ToolResultEntry(callID, v5Name, contents[callID], isErr)
		urls := upstream.CollectImageURLs([]model.Message{{Role: model.RoleUser, Content: imageParts}})
		var imgs []map[string]any
		for _, url := range urls {
			if id := uploadWithCtx(ctx, p, acct.ID, token, acct.UserID, device, url); id != "" {
				imgs = append(imgs, map[string]any{"url": id, "media_type": imageMediaType(url)})
			}
		}
		if len(imgs) > 0 {
			result["images"] = imgs
		}
		results = append(results, result)
	}
	return results
}

// v5ClientPendingAllMatched 确认 session.Pending 里所有客户端声明的工具都已在 matched 中回传了结果，
// 避免 Step 1 只回灌一部分已声明工具而在上游留下悬空工具调用。
func v5ClientPendingAllMatched(session *upstream.NativeSession, matched []map[string]any, backMap map[string]string) bool {
	if session == nil || len(session.Pending) == 0 {
		return false
	}
	matchedIDs := make(map[string]bool, len(matched))
	for _, item := range matched {
		if id := strValue(item["id"]); id != "" {
			matchedIDs[id] = true
		}
	}
	for _, item := range session.Pending {
		if !hasClientDeclaredPending([]map[string]any{item}, backMap) {
			continue
		}
		id := strValue(item["id"])
		if id == "" || !matchedIDs[id] {
			return false
		}
	}
	return true
}

type v5TwoStepParams struct {
	P              *Provider
	Req            *model.ChatRequest
	Acct           *model.AccountRef
	Token          string
	Device         account.DeviceProfile
	Resolved       *upstream.ResolvedModel
	ConvKey        string
	ModelKeyStr    string
	ImageKey       string
	Entries        []map[string]any
	Choice         *model.ToolChoice
	BackMap        map[string]string
	InternalTools  map[string]bool
	Session        *upstream.NativeSession
	Matched        []map[string]any
	Contents       map[string]string
	FollowupPrompt string
	Retries        int
	Lease          func()
	FallbackReplay func(context.Context) (model.ChatStream, error)
}

// v5TwoStepStream 插话「同会话两步」惰性代理流：
// 第一次 Next 时才异步执行 Step 1（工具结果回灌，吞掉上游小结正文）与 Step 2（同会话发插话 resume，复用标准 V5 流循环）。
// 绝不把 Step 1 的小结输出给客户端，也不让 Step 1 文本进入落库书签约 contSig 的 textSnapshot。
type v5TwoStepStream struct {
	p              *Provider
	req            *model.ChatRequest
	acct           *model.AccountRef
	token          string
	device         account.DeviceProfile
	resolved       *upstream.ResolvedModel
	convKey        string
	modelKeyStr    string
	imageKey       string
	entries        []map[string]any
	choice         *model.ToolChoice
	backMap        map[string]string
	internalTools  map[string]bool
	session        *upstream.NativeSession
	matched        []map[string]any
	contents       map[string]string
	followupPrompt string
	retries        int
	fallbackReplay func(context.Context) (model.ChatStream, error)

	streamCtx context.Context
	cancel    context.CancelFunc

	startOnce sync.Once
	readyCh   chan struct{}
	leaseOnce sync.Once
	lease     func()

	mu         sync.Mutex
	inner      model.ChatStream
	closed     bool
	compacted1 bool
}

func newV5TwoStepStream(ctx context.Context, in v5TwoStepParams) *v5TwoStepStream {
	streamCtx, cancel := context.WithCancel(ctx)
	lease := in.Lease
	if lease == nil {
		lease = func() {}
	}
	return &v5TwoStepStream{
		p: in.P, req: in.Req, acct: in.Acct, token: in.Token, device: in.Device, resolved: in.Resolved,
		convKey: in.ConvKey, modelKeyStr: in.ModelKeyStr, imageKey: in.ImageKey,
		entries: in.Entries, choice: in.Choice, backMap: in.BackMap, internalTools: in.InternalTools,
		session: in.Session, matched: in.Matched, contents: in.Contents, followupPrompt: in.FollowupPrompt,
		retries: in.Retries, fallbackReplay: in.FallbackReplay,
		streamCtx: streamCtx, cancel: cancel, readyCh: make(chan struct{}), lease: lease,
	}
}

func (s *v5TwoStepStream) releaseLease() {
	s.leaseOnce.Do(func() {
		if s.lease != nil {
			s.lease()
		}
	})
}

// runStep1 在同一上游会话纯回灌工具结果：完整读流并吞掉小结正文/tool 事件，只累计计费与状态；
// 同时把翻译后的事件捕获下来，供 Step 1 又产出客户端工具调用时原样交回客户端。
func (s *v5TwoStepStream) runStep1() (v5Turn1 *upstream.NativeTurn, step1Err *model.APIError, streamCompacted bool, step1Events []model.ChatEvent) {
	p := s.p
	agentRunID := s.session.AgentRunID
	if agentRunID == "" {
		agentRunID = "r_" + randomHex(8)
	}
	reqSeq := s.session.RequestSeq + 1
	if reqSeq < 1 {
		reqSeq = 1
	}
	v5Turn1 = &upstream.NativeTurn{
		ConversationID: s.session.ConversationID, SessionID: s.session.ConversationID,
		TaskID: s.session.TaskID, AgentRunID: agentRunID, RequestSeq: reqSeq, Protocol: "v5",
		ContextID: s.session.ContextID, UserMessageID: s.session.UserMessageID,
		HistoryIDs:      append([]string(nil), s.session.HistoryIDs...),
		AfterCompaction: s.session.AfterCompaction,
	}
	results := v5ToolResultsForSession(s.streamCtx, p, s.acct, s.token, s.device, s.session, s.matched, s.contents, s.req.Messages)
	body1 := upstream.V5BuildContinueBody(v5Turn1, results, nil, s.session.AfterCompaction)

	// Step 1 回灌非幂等：streamRetries=0（NativeStream 内部 4011 单次重试机制仍保留）。
	step1ReqID := s.req.RequestID + "-s1"
	step1Ctx := upstream.WithNativeRequestID(s.streamCtx, step1ReqID)
	usageID := v5Turn1.UsageID()
	billingDone := false
	if p.billing != nil {
		p.billing.Before(step1Ctx, usageID, s.token, step1ReqID, s.acct.ID, s.modelKeyStr)
		defer func() {
			if !billingDone {
				p.billing.Drop(usageID, step1ReqID)
			}
		}()
	}

	events := upstream.V5AdaptFull(step1Ctx, p.client, p.cfg, p.endpoints, s.token, s.acct.UserID, s.device, v5Turn1, body1, s.backMap, 0, upstream.V5AdaptOptions{
		AutoTool: func(item map[string]any, arguments string) map[string]any {
			return p.v5AutoTool(step1Ctx, s.imageKey, item, arguments)
		},
		InternalTools: s.internalTools,
	})
	toolsExpected := len(s.req.Tools) > 0 && (s.choice == nil || s.choice.Mode != "none")
	tr := &upstream.Translator{
		Tools: s.req.Tools, ToolsExpected: toolsExpected, ToolSchemas: upstream.ToolSchemaMap(s.req.Tools),
		ToolsRequired:      toolsExpected && s.choice != nil && s.choice.Mode == "required",
		ReasoningAsContent: p.cfg.ReasoningAsContent, StrictToolArgs: true,
		StreamToolArgs: true,
	}
	var captured []model.ChatEvent
	usageSeen := false
	hadError := false
	var billingPrompt, billingReported, billingCompletion, billingCached int
	var billingWeight float64
	for raw := range events {
		name, _ := raw["event"].(string)
		data, _ := raw["data"].(map[string]any)
		if name == "token_usage" && data != nil {
			if c, ok := data["upstream_compaction"].(bool); ok && c {
				streamCompacted = true
			}
		}
		if name == "error" {
			hadError = true
			if fallback, _ := data["fallback"].(bool); fallback {
				code := strValue(data["code"])
				message := strValue(data["message"])
				step1Err = nativeAccountFault(&model.APIError{Status: http.StatusBadGateway, Code: "native_fallback", Message: upstream.ErrorMessageWithCode(message, code)}, false)
			} else {
				step1Err = nativeV5ErrorAPIError(data)
			}
			// 等适配器完全退出，确保 v5Turn1 字段不再被并发写入。
			for range events {
			}
			break
		}
		// Step 1 小结正文/reasoning/工具输出不直接下发，只读 usage 计费字段并捕获事件备用。
		for _, outEv := range tr.FeedEvent(name, data) {
			if outEv.Type == model.EventUsage && outEv.Usage != nil && !usageSeen {
				usageSeen = true
				if p.billing != nil {
					billingPrompt = v5Turn1.BilledPromptTokens
					billingReported = outEv.Usage.PromptTokens
					billingWeight = nativeBillingWeight(p.db, v5Turn1.BilledPromptTokens, v5Turn1.BilledCachedTokens, v5Turn1.BilledCompletionTokens)
					billingCompletion = v5Turn1.BilledCompletionTokens
					billingCached = v5Turn1.BilledCachedTokens
				}
			}
			captured = append(captured, outEv)
		}
	}
	if !hadError && !tr.IsFinalized() {
		captured = append(captured, tr.Finalize()...)
	}
	// Step 1 只回灌了工具结果（非完整上下文）：用量事件按续聊口径标记部分上下文豁免 inputFloor。
	for i := range captured {
		if captured[i].Usage != nil {
			captured[i].ContextPartial = true
			if streamCompacted {
				captured[i].ContextCompacted = true
			}
		}
	}
	if p.billing != nil {
		if !usageSeen || hadError {
			p.billing.Drop(usageID, step1ReqID)
		} else {
			billingDone = true
			afterCtx, afterCancel := context.WithTimeout(context.Background(), 3*time.Second)
			p.billing.After(afterCtx, usageID, step1ReqID, billingPrompt, billingReported, billingWeight, billingCompletion, billingCached)
			afterCancel()
		}
	}
	return v5Turn1, step1Err, streamCompacted, captured
}

func (s *v5TwoStepStream) fallbackStream() model.ChatStream {
	s.releaseLease()
	if s.fallbackReplay == nil {
		return &firstErrorStream{err: nativeAccountFault(model.NewAPIError(http.StatusBadGateway, "native_unavailable", "native v5 two-step fallback unavailable"), false)}
	}
	fb, err := s.fallbackReplay(s.streamCtx)
	if err != nil {
		var apiErr *model.APIError
		if errors.As(err, &apiErr) {
			return &firstErrorStream{err: apiErr}
		}
		wrapped := model.NewAPIError(http.StatusBadGateway, "native_unavailable", err.Error())
		wrapped.Cause = err
		return &firstErrorStream{err: nativeAccountFault(wrapped, false)}
	}
	if fb == nil {
		return &firstErrorStream{err: nativeAccountFault(model.NewAPIError(http.StatusBadGateway, "native_unavailable", "native v5 two-step fallback unavailable"), false)}
	}
	return fb
}

// handBackStep1Pending 把 Step 1 产出、仍需客户端执行的工具调用原样交回客户端并落 pending 书签，
// 同时把尚未送达的插话正文写入 DeferredFollowup，等工具循环结束后在同一上游会话内补发。
func (s *v5TwoStepStream) handBackStep1Pending(v5Turn1 *upstream.NativeTurn, step1Events []model.ChatEvent, compacted1 bool) model.ChatStream {
	p := s.p
	text := capturedTextSnapshot(step1Events)
	contSig := ""
	if text != "" {
		contSig = assistantTextSig(text)
	}
	chainSig := upstream.PendingSessionBaseSig(s.req.Messages, v5Turn1.Pending)
	saveCtx, saveCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer saveCancel()
	saved := p.persistNativeSession(saveCtx, s.convKey, v5Turn1.ConversationID, v5Turn1.TaskID, v5Turn1.AgentRunID, s.acct.ID, v5Turn1.RequestSeq, v5Turn1.Pending, "v5", v5Turn1.ContextID, v5Turn1.UserMessageID, v5Turn1.HistoryIDs, nil, v5Turn1.AutoResults, v5Turn1.AfterCompaction, s.req.ConversationFamily, s.modelKeyStr, contSig, chainSig, s.followupPrompt)
	if saved {
		pruneUnresumableV5Sessions(p, saveCtx, s.convKey, s.acct.ID)
		// 隐式会话第 1 轮：与普通回合一致，按本轮回复重算完整键并补一份会话与粘性绑定。
		if p.nativeContinuationEnabled() {
			if fullKey, ok := p.postReplyConversationKey(s.req, text); ok && fullKey != s.convKey {
				p.persistNativeSession(saveCtx, fullKey, v5Turn1.ConversationID, v5Turn1.TaskID, v5Turn1.AgentRunID, s.acct.ID, v5Turn1.RequestSeq, v5Turn1.Pending, "v5", v5Turn1.ContextID, v5Turn1.UserMessageID, v5Turn1.HistoryIDs, nil, v5Turn1.AutoResults, v5Turn1.AfterCompaction, s.req.ConversationFamily, s.modelKeyStr, contSig, chainSig, s.followupPrompt)
				p.BindConversationAccount(saveCtx, fullKey, s.acct.ID)
			}
		}
	}
	s.releaseLease()
	return newV5CapturedEventsStream(step1Events, v5Turn1.UsageID(), compacted1 || v5Turn1.AfterCompaction)
}

// capturedTextSnapshot 汇总捕获事件里的正文增量（与 nativeChatStream.textSnapshot 同口径）。
func capturedTextSnapshot(events []model.ChatEvent) string {
	var b strings.Builder
	for _, ev := range events {
		if ev.Type == model.EventTextDelta && ev.Text != "" {
			b.WriteString(ev.Text)
		}
	}
	return b.String()
}

// newV5CapturedEventsStream 用已捕获的事件重建普通 V5 流，复用 nativeChatStream 的工具 index 分配与结束语义。
func newV5CapturedEventsStream(events []model.ChatEvent, usageID string, afterComp bool) model.ChatStream {
	s := &nativeChatStream{out: make(chan model.ChatEvent, len(events)+1), channel: "v5", usageID: usageID, afterComp: afterComp}
	for _, ev := range events {
		s.emit(ev)
	}
	close(s.out)
	return s
}

func (s *v5TwoStepStream) startTwoStep() {
	out := s.runTwoStepInner()
	s.mu.Lock()
	if s.inner == nil {
		s.inner = out
	}
	closed := s.closed
	s.mu.Unlock()
	if closed && out != nil {
		_ = out.Close()
	}
	close(s.readyCh)
}

func (s *v5TwoStepStream) runTwoStepInner() model.ChatStream {
	if s.streamCtx.Err() != nil {
		return nil
	}
	v5Turn1, step1Err, compacted1, step1Events := s.runStep1()
	s.mu.Lock()
	s.compacted1 = compacted1
	closed := s.closed
	s.mu.Unlock()
	if closed || s.streamCtx.Err() != nil {
		s.releaseLease()
		return nil
	}
	if step1Err != nil {
		if step1Err.Code == "history_missing" {
			// 真实坏书签：仅 history_missing 才清本地书签，AccountFault=false 交网关换号。
			bg, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			s.p.clearNativeSessions(bg, s.convKey, s.acct.ID, "v5", s.session.ConversationID)
			cancel()
		}
		s.releaseLease()
		return &firstErrorStream{err: step1Err}
	}
	if !v5Turn1.Completed {
		s.releaseLease()
		apiErr := model.NewAPIError(http.StatusBadGateway, "native_incomplete", "native v5 interjection step 1 did not complete")
		fault := false
		apiErr.AccountFault = &fault
		return &firstErrorStream{err: apiErr}
	}

	// Step 1 后又返回客户端工具 Pending：不伪造结果、不带悬空工具 resume。
	// 若有客户端声明的工具调用，直接把 Step 1 的结果交回客户端并写好 pending 书签（不丢服务端续聊），
	// 插话正文暂存为待送插话，等工具循环结束、pending 工具结果回灌后在同会话两步补发。
	if len(v5Turn1.Pending) > 0 || hasClientDeclaredPending(v5Turn1.Pending, s.backMap) {
		if hasClientDeclaredPending(v5Turn1.Pending, s.backMap) {
			return s.handBackStep1Pending(v5Turn1, step1Events, compacted1)
		}
		log.Printf("[trae] native v5 interjection two-step fallback to full replay: conv=%s pending=%d (step1 left client tools)", s.convKey, len(v5Turn1.Pending))
		return s.fallbackStream()
	}

	// Step 2：同一上游会话发插话 resume（prompt 只含插话文本，不含已回灌的工具结果）。
	sess2 := *s.session
	sess2.ContextID = v5Turn1.ContextID
	sess2.HistoryIDs = append([]string(nil), v5Turn1.HistoryIDs...)
	sess2.AgentRunID = v5Turn1.AgentRunID
	sess2.TaskID = v5Turn1.TaskID
	sess2.AfterCompaction = v5Turn1.AfterCompaction
	sess2.AutoResults = nil
	sess2.Pending = nil

	crossModel := s.p.multiModelContinuationEnabled() && sessionModelChanged(&sess2, s.modelKeyStr)
	turn2, body2, _, ok := s.p.buildV5ResumeMode(s.streamCtx, s.req, s.resolved, s.acct, s.token, s.device, s.imageKey, nil, s.entries, s.choice, &sess2, nil, 0, crossModel, s.followupPrompt)
	if !ok {
		log.Printf("[trae] native v5 interjection two-step step2 resume build failed, fallback to full replay: conv=%s", s.convKey)
		return s.fallbackStream()
	}
	// 复用标准 V5 流执行+落库路径：s.textSnapshot() 只含 Step 2 回复，
	// ContSig/ChainSig 用 req.Messages + Step 2 回复计算，租约由 Step 2 nativeChatStream 通过 s.releaseLease 幂等接管。
	stream, ok := s.p.runV5TurnStream(s.streamCtx, v5TurnStreamParams{
		Req: s.req, Acct: s.acct, Token: s.token, Device: s.device,
		ConvKey: s.convKey, ModelKeyStr: s.modelKeyStr, ImageKey: s.imageKey,
		Choice: s.choice, BackMap: s.backMap, InternalTools: s.internalTools,
		Turn: turn2, Body: body2, ContextPartial: true, LocalCompressed: compacted1,
		HistoryPromptChars: 0, StreamRetries: s.retries, IsContinuation: false,
		FullFallback: nil, Lease: s.releaseLease,
	}, nil, nil)
	if !ok || stream == nil {
		s.releaseLease()
		return &firstErrorStream{err: nativeAccountFault(model.NewAPIError(http.StatusBadGateway, "native_unavailable", "native v5 interjection step 2 unavailable"), false)}
	}
	return stream
}

func (s *v5TwoStepStream) currentInner() model.ChatStream {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.inner
}

func (s *v5TwoStepStream) Next(ctx context.Context) (model.ChatEvent, error) {
	s.startOnce.Do(func() {
		go s.startTwoStep()
	})
	s.mu.Lock()
	inner := s.inner
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return model.ChatEvent{}, io.EOF
	}
	if inner != nil {
		return inner.Next(ctx)
	}
	select {
	case <-s.readyCh:
	case <-ctx.Done():
		return model.ChatEvent{}, ctx.Err()
	case <-s.streamCtx.Done():
		return model.ChatEvent{}, s.streamCtx.Err()
	}
	inner = s.currentInner()
	if inner == nil {
		return model.ChatEvent{}, io.EOF
	}
	return inner.Next(ctx)
}

func (s *v5TwoStepStream) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	inner := s.inner
	s.mu.Unlock()
	s.cancel()
	s.releaseLease()
	if inner != nil {
		return inner.Close()
	}
	return nil
}

func (s *v5TwoStepStream) UsageSessionID() string {
	if inner := s.currentInner(); inner != nil {
		if u, ok := inner.(interface{ UsageSessionID() string }); ok {
			if id := u.UsageSessionID(); id != "" {
				return id
			}
		}
	}
	if s.session != nil {
		return s.session.UserMessageID
	}
	return ""
}

func (s *v5TwoStepStream) ChannelHint() string { return "v5" }

func (s *v5TwoStepStream) AfterCompaction() bool {
	if inner := s.currentInner(); inner != nil {
		if c, ok := inner.(interface{ AfterCompaction() bool }); ok && c.AfterCompaction() {
			return true
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.compacted1
}

func (s *v5TwoStepStream) NativeConversationID() string {
	if inner := s.currentInner(); inner != nil {
		if c, ok := inner.(interface{ NativeConversationID() string }); ok {
			if id := c.NativeConversationID(); id != "" {
				return id
			}
		}
	}
	if s.session != nil {
		return s.session.ConversationID
	}
	return ""
}
