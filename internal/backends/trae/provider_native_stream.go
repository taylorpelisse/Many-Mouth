package trae

import (
	"context"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/many-mouth/many-mouth/internal/core/model"
)

const maxNativeRewriteAttempts = 2

func isNativeRewriteError(err *model.APIError) bool {
	if err == nil {
		return false
	}
	// history_missing（服务端找不到上下文）不在此列：不再同账号重建，直接交给网关换号后裁切重放。
	switch err.Code {
	case "reasoning_only", "tool_call_failed", "unrecognized_tool_call", "tool_required":
		return true
	}
	return false
}

// nativeRewriteStream 在同请求内对只出思考/调用被截断/参数写坏的原生轮次重建。
type nativeRewriteStream struct {
	inner          model.ChatStream
	opened         bool
	rewrites       int
	max            int
	beforeReopen   func()
	reopen         func(attempt int) (model.ChatStream, bool)
	reopenWithCode func(attempt int, errCode string) (model.ChatStream, bool)
}

func (s *nativeRewriteStream) Next(ctx context.Context) (model.ChatEvent, error) {
	for {
		ev, err := s.inner.Next(ctx)
		if err != nil {
			return ev, err
		}
		if ev.Type == model.EventToolCallDelta && ev.ToolCall != nil && (ev.ToolCall.ID != "" || ev.ToolCall.Name != "") {
			s.opened = true
		}
		if ev.Type == model.EventError && isNativeRewriteError(ev.Err) && s.rewrites < s.max && (s.reopen != nil || s.reopenWithCode != nil) {
			// 已向下游发出过工具调用头后不能再原地拼接重开的新流，否则两轮工具事件混流损坏。
			if !s.opened {
				if s.beforeReopen != nil {
					s.beforeReopen()
				}
				var next model.ChatStream
				var ok bool
				if s.reopenWithCode != nil {
					next, ok = s.reopenWithCode(s.rewrites, ev.Err.Code)
				} else {
					next, ok = s.reopen(s.rewrites)
				}
				if ok && next != nil {
					_ = s.inner.Close()
					s.inner = next
					s.rewrites++
					s.opened = false
					continue
				}
			}
		}
		return ev, nil
	}
}

func (s *nativeRewriteStream) Close() error { return s.inner.Close() }

func (s *nativeRewriteStream) UsageSessionID() string {
	if p, ok := s.inner.(interface{ UsageSessionID() string }); ok {
		return p.UsageSessionID()
	}
	return ""
}

func (s *nativeRewriteStream) ChannelHint() string {
	if p, ok := s.inner.(interface{ ChannelHint() string }); ok {
		return p.ChannelHint()
	}
	return ""
}

func (s *nativeRewriteStream) AfterCompaction() bool {
	if p, ok := s.inner.(interface{ AfterCompaction() bool }); ok {
		return p.AfterCompaction()
	}
	return false
}

// peekedStream 预读首事件，保持接口透传。
type peekedStream struct {
	inner model.ChatStream
	first *model.ChatEvent
}

func (s *peekedStream) Next(ctx context.Context) (model.ChatEvent, error) {
	if s.first != nil {
		ev := *s.first
		s.first = nil
		return ev, nil
	}
	return s.inner.Next(ctx)
}

func (s *peekedStream) Close() error { return s.inner.Close() }

func (s *peekedStream) UsageSessionID() string {
	if p, ok := s.inner.(interface{ UsageSessionID() string }); ok {
		return p.UsageSessionID()
	}
	return ""
}

func (s *peekedStream) NativeConversationID() string {
	if p, ok := s.inner.(interface{ NativeConversationID() string }); ok {
		return p.NativeConversationID()
	}
	return ""
}

func (s *peekedStream) ChannelHint() string {
	if p, ok := s.inner.(interface{ ChannelHint() string }); ok {
		return p.ChannelHint()
	}
	return ""
}

func (s *peekedStream) AfterCompaction() bool {
	if p, ok := s.inner.(interface{ AfterCompaction() bool }); ok {
		return p.AfterCompaction()
	}
	return false
}

// nativeFirstPeekTimeout 是 OpenChat 等待首个原生事件的上限；超时后直接返回流，
// 由网关首字超时接管，避免上游只发元数据后卡住把 OpenChat 永久阻塞。
const nativeFirstPeekTimeout = 300 * time.Millisecond

type streamNextResult struct {
	ev  model.ChatEvent
	err error
}

// boundedPeekStream 接收异步预读的首事件，保持事件顺序与接口透传。
type boundedPeekStream struct {
	inner   model.ChatStream
	pending chan streamNextResult
}

func (s *boundedPeekStream) Next(ctx context.Context) (model.ChatEvent, error) {
	if s.pending != nil {
		// 预读 goroutine 仍在消费 inner.Next：ctx 结束时保留 pending，
		// 避免并发/丢失首事件；后续 Next（或 Close 后）可继续取回结果。
		select {
		case res := <-s.pending:
			s.pending = nil
			return res.ev, res.err
		case <-ctx.Done():
			return model.ChatEvent{}, ctx.Err()
		}
	}
	return s.inner.Next(ctx)
}

func (s *boundedPeekStream) Close() error { return s.inner.Close() }

func (s *boundedPeekStream) UsageSessionID() string {
	if p, ok := s.inner.(interface{ UsageSessionID() string }); ok {
		return p.UsageSessionID()
	}
	return ""
}

func (s *boundedPeekStream) ChannelHint() string {
	if p, ok := s.inner.(interface{ ChannelHint() string }); ok {
		return p.ChannelHint()
	}
	return ""
}

func (s *boundedPeekStream) AfterCompaction() bool {
	if p, ok := s.inner.(interface{ AfterCompaction() bool }); ok {
		return p.AfterCompaction()
	}
	return false
}

// fallbackPeekStream 在首事件迟到时仍能识别 native_fallback：
// 首个事件在产出任何可见载荷前若是回退错误，则关闭内层并透明切换到 fullFallback 流。
type fallbackPeekStream struct {
	inner      model.ChatStream
	fallback   func() (model.ChatStream, error)
	onFallback func(err *model.APIError)

	mu      sync.Mutex
	checked bool
	current model.ChatStream
}

func newFallbackPeekStream(inner model.ChatStream, fallback func() (model.ChatStream, error), onFallback func(err *model.APIError)) model.ChatStream {
	return &fallbackPeekStream{inner: inner, fallback: fallback, onFallback: onFallback}
}

func (s *fallbackPeekStream) activeStream() model.ChatStream {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.current != nil {
		return s.current
	}
	return s.inner
}

func (s *fallbackPeekStream) Next(ctx context.Context) (model.ChatEvent, error) {
	s.mu.Lock()
	checked := s.checked
	current := s.current
	s.mu.Unlock()
	if checked {
		if current != nil {
			return current.Next(ctx)
		}
		return s.inner.Next(ctx)
	}
	ev, err := s.inner.Next(ctx)
	if err != nil {
		s.mu.Lock()
		s.checked = true
		s.mu.Unlock()
		return ev, err
	}
	if ev.Type == model.EventError && isFallbackError(ev.Err) {
		s.mu.Lock()
		s.checked = true
		s.mu.Unlock()
		_ = s.inner.Close()
		if s.onFallback != nil {
			s.onFallback(ev.Err)
		}
		if s.fallback != nil {
			if fb, ferr := s.fallback(); ferr == nil && fb != nil {
				s.mu.Lock()
				s.current = fb
				s.mu.Unlock()
				return fb.Next(ctx)
			}
		}
		return ev, nil
	}
	s.mu.Lock()
	s.checked = true
	s.mu.Unlock()
	return ev, nil
}

func (s *fallbackPeekStream) Close() error { return s.activeStream().Close() }

func (s *fallbackPeekStream) UsageSessionID() string {
	if p, ok := s.activeStream().(interface{ UsageSessionID() string }); ok {
		return p.UsageSessionID()
	}
	return ""
}

func (s *fallbackPeekStream) ChannelHint() string {
	s.mu.Lock()
	current, inner := s.current, s.inner
	s.mu.Unlock()
	if current != nil {
		if p, ok := current.(interface{ ChannelHint() string }); ok {
			if hint := p.ChannelHint(); hint != "" {
				return hint
			}
		}
		return "text"
	}
	if p, ok := inner.(interface{ ChannelHint() string }); ok {
		return p.ChannelHint()
	}
	return ""
}

func (s *fallbackPeekStream) AfterCompaction() bool {
	if p, ok := s.activeStream().(interface{ AfterCompaction() bool }); ok {
		return p.AfterCompaction()
	}
	return false
}

// firstNativeEvent 有界等待首个事件；返回 got=false 时 stream 已包装好待读取的首事件。
func firstNativeEvent(ctx context.Context, inner model.ChatStream, timeout time.Duration) (model.ChatEvent, bool, model.ChatStream, error) {
	resultCh := make(chan streamNextResult, 1)
	go func() {
		ev, err := inner.Next(ctx)
		resultCh <- streamNextResult{ev: ev, err: err}
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case res := <-resultCh:
		return res.ev, true, inner, res.err
	case <-ctx.Done():
		return model.ChatEvent{}, false, inner, ctx.Err()
	case <-timer.C:
		return model.ChatEvent{}, false, &boundedPeekStream{inner: inner, pending: resultCh}, nil
	}
}

// gateReleasingStream 在流结束/关闭时归还原生节流闸的在途计数。
type gateReleasingStream struct {
	inner   model.ChatStream
	release func()
	once    sync.Once
}

func (s *gateReleasingStream) releaseOnce() {
	s.once.Do(func() {
		if s.release != nil {
			s.release()
		}
	})
}

func (s *gateReleasingStream) Next(ctx context.Context) (model.ChatEvent, error) {
	ev, err := s.inner.Next(ctx)
	if err != nil {
		s.releaseOnce()
	}
	return ev, err
}

func (s *gateReleasingStream) Close() error {
	err := s.inner.Close()
	s.releaseOnce()
	return err
}

func (s *gateReleasingStream) UsageSessionID() string {
	if p, ok := s.inner.(interface{ UsageSessionID() string }); ok {
		return p.UsageSessionID()
	}
	return ""
}

func (s *gateReleasingStream) ChannelHint() string {
	if p, ok := s.inner.(interface{ ChannelHint() string }); ok {
		return p.ChannelHint()
	}
	return ""
}

func (s *gateReleasingStream) AfterCompaction() bool {
	if p, ok := s.inner.(interface{ AfterCompaction() bool }); ok {
		return p.AfterCompaction()
	}
	return false
}

type firstErrorStream struct {
	err  *model.APIError
	sent bool
}

func (s *firstErrorStream) Next(ctx context.Context) (model.ChatEvent, error) {
	if s.sent {
		return model.ChatEvent{}, io.EOF
	}
	s.sent = true
	return model.ChatEvent{Type: model.EventError, Err: s.err}, nil
}

func (s *firstErrorStream) Close() error { return nil }

// nativeChatStream 是原生通道通用流实现。
type nativeChatStream struct {
	out         chan model.ChatEvent
	cancel      context.CancelFunc
	ctx         context.Context
	toolIdx     int
	toolIndexes map[string]int
	done        atomic.Bool
	channel     string
	metaMu      sync.Mutex
	usageID     string
	afterComp   bool
	// text 累积已下发的正文增量，结束后用来生成服务端续聊的匹配签名（只在发送 goroutine 内读写）。
	text strings.Builder

	convID       string
	leaseOnce    sync.Once
	leaseRelease func()
}

// NativeConversationID 返回该流对应的上游 conversation_id（用于精确清理坏上下文）。
func (s *nativeChatStream) NativeConversationID() string { return s.convID }

func (s *nativeChatStream) releaseLease() {
	s.leaseOnce.Do(func() {
		if s.leaseRelease != nil {
			s.leaseRelease()
		}
	})
}

// textSnapshot 返回已下发的正文全文。
func (s *nativeChatStream) textSnapshot() string {
	if s == nil {
		return ""
	}
	return s.text.String()
}

// setMeta 在流元数据就绪后原子可见地更新，避免与下游读取并发。
func (s *nativeChatStream) setMeta(usageID string, afterComp bool) {
	s.metaMu.Lock()
	if usageID != "" {
		s.usageID = usageID
	}
	s.afterComp = afterComp
	s.metaMu.Unlock()
}

func (s *nativeChatStream) nextToolIndex() int {
	idx := s.toolIdx
	s.toolIdx++
	return idx
}

func (s *nativeChatStream) emit(ev model.ChatEvent) {
	if ev.Type == model.EventTextDelta && ev.Text != "" {
		s.text.WriteString(ev.Text)
	}
	if ev.Type == model.EventToolCallDelta && ev.ToolCall != nil {
		tc := ev.ToolCall
		// 只有真正的新调用开始（带 ID/Name）才分配 index；同一调用的后续参数分片
		// 必须保留原 index，否则第一个调用（index 0）会被改写到其它工具下。
		if tc.ID != "" || tc.Name != "" {
			if tc.ID == "" {
				tc.Index = s.nextToolIndex()
			} else {
				if s.toolIndexes == nil {
					s.toolIndexes = map[string]int{}
				}
				if idx, ok := s.toolIndexes[tc.ID]; ok {
					tc.Index = idx
				} else if tc.Index >= s.toolIdx {
					s.toolIdx = tc.Index + 1
					s.toolIndexes[tc.ID] = tc.Index
				} else {
					tc.Index = s.nextToolIndex()
					s.toolIndexes[tc.ID] = tc.Index
				}
			}
		}
	}
	if s.ctx != nil {
		select {
		case s.out <- ev:
		case <-s.ctx.Done():
		}
		return
	}
	s.out <- ev
}

func (s *nativeChatStream) Next(ctx context.Context) (model.ChatEvent, error) {
	if s.done.Load() {
		s.releaseLease()
		return model.ChatEvent{}, io.EOF
	}
	select {
	case ev, ok := <-s.out:
		if !ok {
			s.done.Store(true)
			s.releaseLease()
			return model.ChatEvent{}, io.EOF
		}
		if ev.Type == model.EventFinish {
			s.done.Store(true)
		}
		return ev, nil
	case <-ctx.Done():
		// 流结束时 goroutine 会 cancel(ctx)；若已有缓存事件优先交付，避免丢失尾事件。
		select {
		case ev, ok := <-s.out:
			if !ok {
				s.done.Store(true)
				s.releaseLease()
				return model.ChatEvent{}, io.EOF
			}
			if ev.Type == model.EventFinish {
				s.done.Store(true)
			}
			return ev, nil
		default:
		}
		s.done.Store(true)
		s.releaseLease()
		return model.ChatEvent{}, ctx.Err()
	}
}

func (s *nativeChatStream) Close() error {
	s.done.Store(true)
	if s.cancel != nil {
		s.cancel()
	}
	s.releaseLease()
	return nil
}

func (s *nativeChatStream) UsageSessionID() string {
	s.metaMu.Lock()
	defer s.metaMu.Unlock()
	return s.usageID
}

func (s *nativeChatStream) ChannelHint() string { return s.channel }

func (s *nativeChatStream) AfterCompaction() bool {
	s.metaMu.Lock()
	defer s.metaMu.Unlock()
	return s.afterComp
}
