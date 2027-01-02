package trae

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/many-mouth/many-mouth/internal/core/model"
)

const (
	summaryCompressingNotice      = "压缩中..."
	summaryProgressKeepaliveEvery = 10 * time.Second
)

type summaryProgressCtxKey struct{}

// withSummaryProgress 把进度回调挂到 ctx 上，供内部分段总结过程中回报「已完成 x/y 段」。
func withSummaryProgress(ctx context.Context, fn func(string)) context.Context {
	return context.WithValue(ctx, summaryProgressCtxKey{}, fn)
}

// reportSummaryProgress 非阻塞地向上层进度流报告一次进度文字。
func reportSummaryProgress(ctx context.Context, msg string) {
	if ctx == nil || msg == "" {
		return
	}
	if fn, ok := ctx.Value(summaryProgressCtxKey{}).(func(string)); ok && fn != nil {
		fn(msg)
	}
}

type summaryReadyResult struct {
	stream model.ChatStream
	err    error
}

// summaryProgressStream 惰性包装全量重放的「准备压缩 + 启动上游流」过程：
// 第一次 Next 立即返回一条 Synthetic 思考提示「压缩中…」，让网关 preflight 立刻放行并把提示显示在客户端思考区；
// 压缩在后台 goroutine 执行，期间按分段进度/定时保活继续发 Synthetic 提示；压缩结束后透明代理真实模型流。
// 提示均为 Synthetic，不写正式正文、不进 non-stream reasoning、不影响落库签名与计费。
type summaryProgressStream struct {
	ctx     context.Context
	cancel  context.CancelFunc
	channel string
	start   func(ctx context.Context) (model.ChatStream, error)
	readyCh chan summaryReadyResult
	progCh  chan string

	mu             sync.Mutex
	started        bool
	closed         bool
	finished       bool
	inner          model.ChatStream
	pendingNotices []string
}

func newSummaryProgressStream(parent context.Context, channel string, start func(ctx context.Context) (model.ChatStream, error)) *summaryProgressStream {
	ctx, cancel := context.WithCancel(parent)
	return &summaryProgressStream{
		ctx:     ctx,
		cancel:  cancel,
		channel: channel,
		start:   start,
		readyCh: make(chan summaryReadyResult, 1),
		progCh:  make(chan string, 32),
	}
}

func (s *summaryProgressStream) runStart() {
	runCtx := withSummaryProgress(s.ctx, func(msg string) {
		select {
		case s.progCh <- msg:
		default:
		}
	})
	stream, err := s.start(runCtx)
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed && stream != nil {
		_ = stream.Close()
		stream = nil
		if err == nil {
			err = context.Canceled
		}
	}
	s.readyCh <- summaryReadyResult{stream: stream, err: err}
}

func (s *summaryProgressStream) adopt(res summaryReadyResult, callCtx context.Context) (model.ChatEvent, error) {
	s.mu.Lock()
	if res.stream != nil && !s.closed {
		s.inner = res.stream
		inner := s.inner
		s.mu.Unlock()
		ev, err := inner.Next(callCtx)
		if errors.Is(err, io.EOF) {
			s.mu.Lock()
			s.finished = true
			s.mu.Unlock()
		}
		return ev, err
	}
	s.finished = true
	s.mu.Unlock()
	if res.stream != nil {
		_ = res.stream.Close()
	}
	if res.err != nil {
		return model.ChatEvent{}, res.err
	}
	return model.ChatEvent{}, io.EOF
}

func (s *summaryProgressStream) emitPendingNotice(text string) {
	s.mu.Lock()
	s.pendingNotices = append(s.pendingNotices, text)
	s.mu.Unlock()
}

func (s *summaryProgressStream) popPendingNotice() (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.pendingNotices) == 0 {
		return "", false
	}
	n := s.pendingNotices[0]
	s.pendingNotices = s.pendingNotices[1:]
	return n, true
}

func (s *summaryProgressStream) Next(callCtx context.Context) (model.ChatEvent, error) {
	if notice, ok := s.popPendingNotice(); ok {
		return model.ChatEvent{Type: model.EventReasoningDelta, Reasoning: notice, Synthetic: true}, nil
	}
	s.mu.Lock()
	inner := s.inner
	finished := s.finished
	needStart := !s.started
	if needStart {
		s.started = true
	}
	s.mu.Unlock()

	if inner != nil {
		return inner.Next(callCtx)
	}
	if finished {
		return model.ChatEvent{}, io.EOF
	}
	if needStart {
		go s.runStart()
		return model.ChatEvent{Type: model.EventReasoningDelta, Reasoning: summaryCompressingNotice, Synthetic: true}, nil
	}

	timer := time.NewTicker(summaryProgressKeepaliveEvery)
	defer timer.Stop()
	for {
		// 完成事件优先于排队中的进度提示：摘要已好时立刻接真实流。
		select {
		case res := <-s.readyCh:
			s.emitPendingNotice("等待回复")
			return s.adopt(res, callCtx)
		default:
		}
		select {
		case res := <-s.readyCh:
			s.emitPendingNotice("等待回复")
			return s.adopt(res, callCtx)
		case msg := <-s.progCh:
			if msg != "" {
				return model.ChatEvent{Type: model.EventReasoningDelta, Reasoning: msg, Synthetic: true}, nil
			}
		case <-timer.C:
			// 心跳保活只发零宽空格，不往思考区重复塞可见文字，保证思考里最多只有那一串进度字。
			return model.ChatEvent{Type: model.EventReasoningDelta, Reasoning: "\u200b", Synthetic: true}, nil
		case <-callCtx.Done():
			_ = s.Close()
			return model.ChatEvent{}, callCtx.Err()
		}
	}
}

func (s *summaryProgressStream) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.cancel()
	inner := s.inner
	s.mu.Unlock()
	if inner != nil {
		return inner.Close()
	}
	return nil
}

func (s *summaryProgressStream) UsageSessionID() string {
	s.mu.Lock()
	inner := s.inner
	s.mu.Unlock()
	if inner != nil {
		if u, ok := inner.(interface{ UsageSessionID() string }); ok {
			return u.UsageSessionID()
		}
	}
	return ""
}

func (s *summaryProgressStream) ChannelHint() string {
	s.mu.Lock()
	inner := s.inner
	s.mu.Unlock()
	if inner != nil {
		if c, ok := inner.(interface{ ChannelHint() string }); ok {
			return c.ChannelHint()
		}
	}
	return s.channel
}

func (s *summaryProgressStream) AfterCompaction() bool {
	s.mu.Lock()
	inner := s.inner
	s.mu.Unlock()
	if inner != nil {
		if a, ok := inner.(interface{ AfterCompaction() bool }); ok {
			return a.AfterCompaction()
		}
	}
	return false
}
