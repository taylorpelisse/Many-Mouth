package trae

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/backends/trae/upstream"
	"github.com/many-mouth/many-mouth/internal/core/model"
)

// hasUnansweredClientPending 判断 pending 里属于客户端声明工具的调用是否都有已匹配到的工具结果。
// 有缺结果时不走内部 commit（绝不伪造结果或留上游悬空），交由全量重放补取消占位。
func hasUnansweredClientPending(pending []map[string]any, matched []map[string]any, backMap map[string]string) bool {
	if len(pending) == 0 {
		return false
	}
	declared := make(map[string]bool, len(backMap))
	for _, v := range backMap {
		declared[v] = true
	}
	answered := make(map[string]bool, len(matched))
	for _, item := range matched {
		answered[strValue(item["id"])] = true
	}
	for _, item := range pending {
		name := strValue(item["name"])
		clientName, _ := upstream.NativeClientCall(name, strValue(item["arguments"]), backMap)
		if declared[clientName] && !answered[strValue(item["id"])] {
			return true
		}
	}
	return false
}

type v3TwoStepParams struct {
	ctx            context.Context
	p              *Provider
	req            *model.ChatRequest
	acct           *model.AccountRef
	token          string
	device         account.DeviceProfile
	resolved       *upstream.ResolvedModel
	convKey        string
	modelKeyStr    string
	backMap        map[string]string
	subagent       *upstream.SubagentTarget
	entries        []map[string]any
	promptRulesStr string
	retries        int

	session        *upstream.NativeSession
	followupPrompt string
	step1Turn      *upstream.NativeTurn
	step1Body      map[string]any
	lease          func()
	fallbackReplay func() (model.ChatStream, error)
}

// v3TwoStepStream 插话「同会话两步」惰性代理流：
// 第一次 Next 时才先跑 Step 1 纯工具回灌（缓冲吞掉正文/reasoning/工具事件），再在同一上游会话发 Step 2 插话 resume，
// 后续事件全部代理自 Step 2（或安全回退的全量重放流）。openNativeV3ChatWith 本身不做同步模型轮阻塞。
type v3TwoStepStream struct {
	cfg v3TwoStepParams

	runCtx    context.Context
	cancel    context.CancelFunc
	leaseOnce sync.Once
	nextMu    sync.Mutex // 串行化 Next（网关首字超时重入时不并发读 inner）

	mu       sync.Mutex
	started  bool
	closed   bool
	active   model.ChatStream // 当前正在运行的流（Step 1 或最终 inner），供 Close 取消
	inner    model.ChatStream // 对客户端代理输出的流（Step 2 或全量重放）
	termErr  *model.APIError
	termSent bool
}

func newV3TwoStepStream(cfg v3TwoStepParams) model.ChatStream {
	parent := cfg.ctx
	if parent == nil {
		parent = context.Background()
	}
	runCtx, cancel := context.WithCancel(parent)
	return &v3TwoStepStream{cfg: cfg, runCtx: runCtx, cancel: cancel}
}

func (s *v3TwoStepStream) releaseLeaseOnce() {
	s.leaseOnce.Do(func() {
		if s.cfg.lease != nil {
			s.cfg.lease()
		}
	})
}

func (s *v3TwoStepStream) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

func (s *v3TwoStepStream) setActive(st model.ChatStream) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	s.active = st
	return true
}

func (s *v3TwoStepStream) clearActive(st model.ChatStream) {
	s.mu.Lock()
	if s.active == st {
		s.active = nil
	}
	s.mu.Unlock()
}

func (s *v3TwoStepStream) setInner(st model.ChatStream) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		if st != nil {
			_ = st.Close()
		}
		s.releaseLeaseOnce()
		return
	}
	s.inner = st
	s.active = st
	s.mu.Unlock()
}

func (s *v3TwoStepStream) setTermError(err *model.APIError) {
	if err == nil {
		return
	}
	s.mu.Lock()
	if s.termErr == nil && s.inner == nil {
		s.termErr = err
	}
	s.mu.Unlock()
}

func (s *v3TwoStepStream) clearTempBookmark(tempConvKey string) {
	if s.cfg.p == nil || s.cfg.p.nativeSessions == nil {
		return
	}
	bg, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	s.cfg.p.clearNativeSessions(bg, tempConvKey, s.cfg.acct.ID, "v3")
}

func (s *v3TwoStepStream) switchToFallback(reason string) {
	if s.isClosed() || s.runCtx.Err() != nil {
		s.releaseLeaseOnce()
		return
	}
	log.Printf("[trae] native v3 followup two-step switch to full replay: conv=%s reason=%s", s.cfg.session.ConversationID, reason)
	if s.cfg.fallbackReplay != nil {
		fb, err := s.cfg.fallbackReplay()
		if err != nil {
			apiErr := model.NewAPIError(http.StatusBadGateway, "native_fallback_failed", err.Error())
			apiErr.Cause = err
			s.setTermError(nativeAccountFault(apiErr, false))
			return
		}
		if fb != nil {
			s.setInner(fb)
			return
		}
	}
	s.setTermError(nativeAccountFault(model.NewAPIError(http.StatusBadGateway, "native_fallback_failed", "native v3 followup fallback unavailable"), false))
}

func (s *v3TwoStepStream) runInitial() {
	cfg := s.cfg
	p := cfg.p
	convKey := cfg.convKey
	session := cfg.session

	// 临时 conversation_key 隔离 Step 1 落库：绝不覆盖真实 convKey 上的好书签，结束后立即整键清除。
	tempConvKey := "internal-step1:" + convKey + ":" + randomHex(6)
	step1Req := *cfg.req
	step1Req.RequestID = cfg.req.RequestID + "-s1"
	step1Req.ConversationNamespace = ""

	s1, ok := p.startNativeV3Stream(s.runCtx, &step1Req, cfg.acct, cfg.token, cfg.device, tempConvKey, cfg.modelKeyStr,
		cfg.step1Turn, cfg.step1Body, upstream.NativeCommitPath, true, cfg.backMap, cfg.subagent, 0, true, false, nil, nil)
	if !ok || s1 == nil {
		s.clearTempBookmark(tempConvKey)
		s.releaseLeaseOnce()
		s.switchToFallback("step1 start failed")
		return
	}
	if !s.setActive(s1) {
		_ = s1.Close()
		s.clearTempBookmark(tempConvKey)
		s.releaseLeaseOnce()
		return
	}

	var step1Err *model.APIError
	for {
		ev, err := s1.Next(s.runCtx)
		if err != nil {
			if err != io.EOF && s.runCtx.Err() == nil && !s.isClosed() {
				apiErr := model.NewAPIError(http.StatusBadGateway, "native_step1_failed", err.Error())
				apiErr.Cause = err
				step1Err = nativeAccountFault(apiErr, false)
			}
			break
		}
		// 吞掉 Step 1 的正文、reasoning、工具与 usage 事件，只检测错误。
		if ev.Type == model.EventError && ev.Err != nil {
			if step1Err == nil {
				step1Err = ev.Err
			}
			break
		}
	}
	_ = s1.Close()
	s.clearActive(s1)
	s.clearTempBookmark(tempConvKey)

	if s.isClosed() || s.runCtx.Err() != nil {
		s.releaseLeaseOnce()
		return
	}

	if step1Err != nil {
		if step1Err.Code == "history_missing" || step1Err.Code == "missing_history" {
			bg, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			p.clearNativeSessions(bg, convKey, cfg.acct.ID, "v3", session.ConversationID)
			cancel()
		}
		s.releaseLeaseOnce()
		s.setTermError(step1Err)
		return
	}

	step1Turn := cfg.step1Turn
	// 第一步后仍有未闭合 Pending（或客户端新工具 Pending / 未正常完成）时不带悬空工具发纯用户 resume，
	// 切到全新会话全量重放（prepareUnifiedReplay 会补齐缺失占位，不伪造工具结果）。
	if !step1Turn.Completed || len(step1Turn.Pending) > 0 || hasClientDeclaredPending(step1Turn.Pending, cfg.backMap) {
		s.releaseLeaseOnce()
		s.switchToFallback("pending or incomplete after step1")
		return
	}

	imageKey := imageHistoryKey(cfg.req, convKey)
	imageIDs, _, _, imgErr := p.prepareNativeImages(s.runCtx, cfg.req, cfg.resolved, cfg.acct.ID, cfg.token, cfg.acct.UserID, cfg.device, imageKey, nil)
	if imgErr != nil {
		s.releaseLeaseOnce()
		s.switchToFallback("step2 prepare images failed")
		return
	}

	sessionID := randomHex(12)
	buildStep2Prompt := func(text string) string { return text + cfg.promptRulesStr }
	measureStep2UserInput := func(finalPrompt string) int {
		b := upstream.NativeCreateBody(cfg.resolved, p.cfg, cfg.device, session.ConversationID, finalPrompt, cfg.entries, cfg.req.ReasoningEffort, imageIDs, sessionID)
		raw, _ := json.Marshal(b["user_input"])
		return len(raw)
	}
	fittedStep2Base, _ := fitResumePromptToBudget(cfg.followupPrompt, NativeV3ReplayMaxBytes, buildStep2Prompt, measureStep2UserInput)
	prompt2 := buildStep2Prompt(fittedStep2Base)
	body2 := upstream.NativeCreateBody(cfg.resolved, p.cfg, cfg.device, session.ConversationID, prompt2, cfg.entries, cfg.req.ReasoningEffort, imageIDs, sessionID)
	body2["history_id_list"] = append([]string(nil), step1Turn.HistoryIDs...)
	delete(body2, "message_origin")
	body2["user_id"] = cfg.acct.UserID
	body2["device_id"] = cfg.device.DeviceID
	body2["extra"] = map[string]any{"auth_token": cfg.token, "user_scope": "marscode"}
	turn2 := &upstream.NativeTurn{
		ConversationID: session.ConversationID, SessionID: sessionID,
		AgentRunID: step1Turn.AgentRunID, RequestSeq: 1, Protocol: "v3",
		HistoryIDs: append([]string(nil), step1Turn.HistoryIDs...), AfterCompaction: session.AfterCompaction,
	}
	// Step 2 传真实 req / convKey / lease：书签 ContSig、ChainSig 用第二步回复与完整客户端原始消息计算，租约随 Step 2 结束释放。
	s2, ok2 := p.startNativeV3Stream(s.runCtx, cfg.req, cfg.acct, cfg.token, cfg.device, convKey, cfg.modelKeyStr, turn2, body2,
		upstream.NativeCreatePath, false, cfg.backMap, cfg.subagent, cfg.retries, true, false, cfg.fallbackReplay, s.releaseLeaseOnce)
	if !ok2 || s2 == nil {
		s.releaseLeaseOnce()
		s.switchToFallback("step2 start failed")
		return
	}
	s.setInner(s2)
}

func (s *v3TwoStepStream) Next(ctx context.Context) (model.ChatEvent, error) {
	s.nextMu.Lock()
	defer s.nextMu.Unlock()

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return model.ChatEvent{}, io.EOF
	}
	needStart := !s.started
	s.started = true
	s.mu.Unlock()

	if needStart {
		s.runInitial()
	}

	s.mu.Lock()
	inner := s.inner
	termErr := s.termErr
	sendTerm := false
	if inner == nil && termErr != nil && !s.termSent {
		s.termSent = true
		sendTerm = true
	}
	closed := s.closed
	s.mu.Unlock()

	if closed {
		return model.ChatEvent{}, io.EOF
	}
	if inner != nil {
		ev, err := inner.Next(ctx)
		if err != nil {
			s.releaseLeaseOnce()
		}
		return ev, err
	}
	if sendTerm {
		return model.ChatEvent{Type: model.EventError, Err: termErr}, nil
	}
	s.releaseLeaseOnce()
	if err := s.runCtx.Err(); err != nil && !errors.Is(err, context.Canceled) {
		return model.ChatEvent{}, err
	}
	return model.ChatEvent{}, io.EOF
}

func (s *v3TwoStepStream) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	active := s.active
	inner := s.inner
	s.mu.Unlock()

	if s.cancel != nil {
		s.cancel()
	}
	if active != nil {
		_ = active.Close()
	} else if inner != nil {
		_ = inner.Close()
	}
	s.releaseLeaseOnce()
	return nil
}

func (s *v3TwoStepStream) currentInner() model.ChatStream {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.inner
}

func (s *v3TwoStepStream) UsageSessionID() string {
	if inner := s.currentInner(); inner != nil {
		if u, ok := inner.(interface{ UsageSessionID() string }); ok {
			return u.UsageSessionID()
		}
	}
	return ""
}

func (s *v3TwoStepStream) ChannelHint() string { return "v3" }

func (s *v3TwoStepStream) AfterCompaction() bool {
	if inner := s.currentInner(); inner != nil {
		if a, ok := inner.(interface{ AfterCompaction() bool }); ok {
			return a.AfterCompaction()
		}
	}
	return false
}

func (s *v3TwoStepStream) NativeConversationID() string {
	if inner := s.currentInner(); inner != nil {
		if n, ok := inner.(interface{ NativeConversationID() string }); ok {
			if id := n.NativeConversationID(); id != "" {
				return id
			}
		}
	}
	if s.cfg.session != nil {
		return s.cfg.session.ConversationID
	}
	return ""
}
