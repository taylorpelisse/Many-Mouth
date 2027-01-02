package gateway

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/many-mouth/many-mouth/internal/core/model"
)

const (
	streamSmoothLargeRunes       = 24
	streamSmoothClusterDeltaGap  = 8 * time.Millisecond
	streamSmoothClusterMinDeltas = 3
	streamSmoothHeadRunes        = 8
	streamSmoothPieceRunes       = 16
	streamSmoothMaxBufferedBytes = 32 << 10
	streamSmoothRateWindow       = 3 * time.Second
	streamSmoothRateMinSpan      = 600 * time.Millisecond
	streamSmoothRateTauSeconds   = 1.5
	streamSmoothDefaultRate      = 450.0
	streamSmoothMinArrRate       = 80.0
	streamSmoothMaxArrRate       = 2500.0
	streamSmoothMinPlayRate      = 45.0
	streamSmoothMinTargetLead    = 150 * time.Millisecond
	streamSmoothMaxTargetLead    = 460 * time.Millisecond
	streamSmoothLeadGapFactor    = 0.75
	streamSmoothMaxHold          = 1400 * time.Millisecond
	streamSmoothTickInterval     = 20 * time.Millisecond
	streamSmoothMaxTickDt        = 100 * time.Millisecond
	streamSmoothMaxTickLag       = 50 * time.Millisecond
	streamSmoothUpstreamBuffer   = 64

	smoothKindText      = 1
	smoothKindReasoning = 2
)

type smoothPiece struct {
	text      string
	runes     int
	reasoning bool
	at        time.Time
	meta      *model.ChatEvent
}

func (p smoothPiece) event() model.ChatEvent {
	if p.meta != nil {
		ev := *p.meta
		if p.reasoning {
			ev.Reasoning = p.text
		} else {
			ev.Text = p.text
		}
		return ev
	}
	if p.reasoning {
		return model.ChatEvent{Type: model.EventReasoningDelta, Reasoning: p.text}
	}
	return model.ChatEvent{Type: model.EventTextDelta, Text: p.text}
}

// streamSmoother 速率匹配型流式平滑器，针对上游「一阵猛灌几百字 → 静默几百毫秒」的成批交付节奏：
// 1) 用滑动时间窗（含波间静默）估计上游平均产字速率，队列有字时按该速率匀速播放，把每一波铺到下一波到来，不一口倒光再干等。
// 2) 水位反馈调速：队列低于目标底水时放慢播放拉长续航，高于目标底水时加速播放收敛延迟；单字最长滞留由 maxHold 兜底。
// 3) 队列空闲且非密集的分片原样直通（零附加延迟）；大块首片在到达当拍立即发出，结束/工具/错误/Synthetic 边界立即排空。
// 仅在 Next 调用方单 goroutine 内使用。
type streamSmoother struct {
	queue         []smoothPiece
	head          int
	bufferedBytes int
	bufferedRunes int
	nextAt        time.Time
	lastTickAt    time.Time
	carryRunes    float64
	prevDeltaAt   time.Time
	tightCount    int
	kind          int

	samplesT     []time.Time
	samplesN     []int
	sampleHead   int
	winRunes     int
	arrRate      float64
	burstGapEWMA time.Duration
}

func (s *streamSmoother) len() int { return len(s.queue) - s.head }

func (s *streamSmoother) nextDelay(now time.Time) time.Duration {
	if s.len() == 0 || s.nextAt.IsZero() {
		return 0
	}
	return max(s.nextAt.Sub(now), 0)
}

func smoothBoundaryEvent(ev model.ChatEvent) bool {
	switch ev.Type {
	case model.EventToolCallDelta, model.EventToolCallDone, model.EventUsage, model.EventFinish, model.EventError:
		return true
	}
	return ev.Usage != nil || ev.ToolCall != nil || ev.Err != nil || ev.FinishReason != ""
}

func (s *streamSmoother) pop() smoothPiece {
	p := s.queue[s.head]
	s.queue[s.head] = smoothPiece{}
	s.head++
	s.bufferedBytes -= len(p.text)
	s.bufferedRunes -= p.runes
	if s.head >= len(s.queue) {
		s.queue = s.queue[:0]
		s.head = 0
		s.bufferedBytes = 0
		s.bufferedRunes = 0
	} else if s.head >= 256 && s.head*2 >= len(s.queue) {
		n := copy(s.queue, s.queue[s.head:])
		clear(s.queue[n:])
		s.queue = s.queue[:n]
		s.head = 0
	}
	return p
}

func (s *streamSmoother) pushPieces(pieces []smoothPiece) {
	for _, p := range pieces {
		s.bufferedBytes += len(p.text)
		s.bufferedRunes += p.runes
	}
	s.queue = append(s.queue, pieces...)
}

func cutByteIndex(text string, runeN int) int {
	cnt := 0
	for i := range text {
		if cnt == runeN {
			return i
		}
		cnt++
	}
	return len(text)
}

func (s *streamSmoother) popRunes(n int) []model.ChatEvent {
	var out []model.ChatEvent
	for n > 0 && s.len() > 0 {
		if s.queue[s.head].runes <= n {
			n -= s.queue[s.head].runes
			out = append(out, s.pop().event())
			continue
		}
		p := &s.queue[s.head]
		cut := cutByteIndex(p.text, n)
		headText := strings.Clone(p.text[:cut])
		restText := strings.Clone(p.text[cut:])
		out = append(out, smoothPiece{text: headText, runes: n, reasoning: p.reasoning}.event())
		p.text = restText
		p.runes -= n
		s.bufferedBytes -= len(headText)
		s.bufferedRunes -= n
		n = 0
	}
	return out
}

func splitSmoothPieces(ev model.ChatEvent, at time.Time) []smoothPiece {
	isReasoning := ev.Type == model.EventReasoningDelta
	text := ev.Text
	if isReasoning {
		text = ev.Reasoning
	}
	meta := ev
	totalRunes := utf8.RuneCountInString(text)
	pieces := make([]smoothPiece, 0, totalRunes/streamSmoothPieceRunes+1)
	start, cnt := 0, 0
	for i := 0; i < len(text); {
		_, w := utf8.DecodeRuneInString(text[i:])
		i += w
		cnt++
		if cnt == streamSmoothPieceRunes {
			pieces = append(pieces, smoothPiece{text: strings.Clone(text[start:i]), runes: cnt, reasoning: isReasoning, at: at})
			start = i
			cnt = 0
		}
	}
	if start < len(text) {
		pieces = append(pieces, smoothPiece{text: strings.Clone(text[start:]), runes: cnt, reasoning: isReasoning, at: at, meta: &meta})
	} else if len(pieces) > 0 {
		pieces[len(pieces)-1].meta = &meta
	}
	return pieces
}

func (s *streamSmoother) pruneSamples(now time.Time) {
	for s.sampleHead < len(s.samplesT) && now.Sub(s.samplesT[s.sampleHead]) > streamSmoothRateWindow {
		s.winRunes -= s.samplesN[s.sampleHead]
		s.sampleHead++
	}
	if s.sampleHead >= 32 {
		s.samplesT = append([]time.Time(nil), s.samplesT[s.sampleHead:]...)
		s.samplesN = append([]int(nil), s.samplesN[s.sampleHead:]...)
		s.sampleHead = 0
	}
}

func (s *streamSmoother) noteArrival(n int, now time.Time) {
	s.samplesT = append(s.samplesT, now)
	s.samplesN = append(s.samplesN, n)
	s.winRunes += n
	s.pruneSamples(now)
}

func (s *streamSmoother) arrivalRate(now time.Time, dt time.Duration) float64 {
	if s.arrRate <= 0 {
		s.arrRate = streamSmoothDefaultRate
	}
	s.pruneSamples(now)
	if s.winRunes <= 0 || s.sampleHead >= len(s.samplesT) {
		return s.arrRate
	}
	span := max(now.Sub(s.samplesT[s.sampleHead]), streamSmoothRateMinSpan)
	inst := min(max(float64(s.winRunes)/span.Seconds(), streamSmoothMinArrRate), streamSmoothMaxArrRate)
	alpha := min(max(dt.Seconds()/streamSmoothRateTauSeconds, 0), 1)
	s.arrRate = s.arrRate*(1-alpha) + inst*alpha
	return s.arrRate
}

func (s *streamSmoother) resetPace() {
	s.nextAt = time.Time{}
	s.lastTickAt = time.Time{}
	s.carryRunes = 0
}

func (s *streamSmoother) push(ev model.ChatEvent, now time.Time) []model.ChatEvent {
	// 网关注入的合成提示（排队/压缩中等）独立原样直通，绝不与其它分片切块合并或丢失 Synthetic 标记。
	if ev.Synthetic {
		return append(s.flush(), ev)
	}
	isTextDelta := ev.Type == model.EventTextDelta && ev.Text != ""
	isReasoningDelta := ev.Type == model.EventReasoningDelta && ev.Reasoning != ""
	if !isTextDelta && !isReasoningDelta {
		if s.len() > 0 && smoothBoundaryEvent(ev) {
			return append(s.flush(), ev)
		}
		return []model.ChatEvent{ev}
	}

	kind := smoothKindText
	text := ev.Text
	if isReasoningDelta {
		kind = smoothKindReasoning
		text = ev.Reasoning
	}

	var out []model.ChatEvent
	if s.kind != 0 && s.kind != kind {
		out = append(out, s.flush()...)
	}

	dt := time.Duration(-1)
	if !s.prevDeltaAt.IsZero() {
		dt = max(now.Sub(s.prevDeltaAt), 0)
	}
	if dt >= 0 && dt <= streamSmoothClusterDeltaGap {
		s.tightCount++
	} else {
		s.tightCount = 1
		if dt > streamSmoothClusterDeltaGap {
			cd := min(max(dt, 20*time.Millisecond), 1500*time.Millisecond)
			if s.burstGapEWMA <= 0 {
				s.burstGapEWMA = cd
			} else {
				s.burstGapEWMA = time.Duration(float64(s.burstGapEWMA)*0.7 + float64(cd)*0.3)
			}
		}
	}
	nRunes := utf8.RuneCountInString(text)
	isLarge := nRunes >= streamSmoothLargeRunes
	bursty := isLarge || s.tightCount >= streamSmoothClusterMinDeltas
	s.prevDeltaAt = now
	s.kind = kind

	hadBacklog := s.len() > 0
	if !hadBacklog && !bursty {
		s.resetPace()
		return append(out, ev)
	}

	s.noteArrival(nRunes, now)
	s.pushPieces(splitSmoothPieces(ev, now))
	if !hadBacklog && isLarge {
		if firstN := min(streamSmoothHeadRunes, s.bufferedRunes); firstN > 0 {
			out = append(out, s.popRunes(firstN)...)
		}
		s.carryRunes = 0
	}

	for s.bufferedBytes > streamSmoothMaxBufferedBytes && s.len() > 0 {
		out = append(out, s.pop().event())
	}

	if s.len() == 0 {
		s.resetPace()
	} else if s.nextAt.IsZero() {
		s.lastTickAt = now
		s.nextAt = now.Add(streamSmoothTickInterval)
	}
	return out
}

func (s *streamSmoother) tick(now time.Time) []model.ChatEvent {
	if s.len() == 0 {
		s.resetPace()
		return nil
	}
	dt := streamSmoothTickInterval
	if !s.lastTickAt.IsZero() {
		dt = min(max(now.Sub(s.lastTickAt), time.Millisecond), streamSmoothMaxTickDt)
	}
	s.lastTickAt = now

	base := s.arrivalRate(now, dt)
	lead := streamSmoothMinTargetLead
	if s.burstGapEWMA > 0 {
		lead = min(max(time.Duration(float64(s.burstGapEWMA)*streamSmoothLeadGapFactor), streamSmoothMinTargetLead), streamSmoothMaxTargetLead)
	}
	targetBuf := max(base*lead.Seconds(), 1)
	level := float64(s.bufferedRunes) / targetBuf
	var factor float64
	if level < 1 {
		factor = 0.45 + 0.55*level
	} else {
		factor = min(1.0+(level-1)*0.9, 3.0)
	}
	if age := now.Sub(s.queue[s.head].at); age > streamSmoothMaxHold*7/10 {
		factor = max(factor, 4.0)
	}
	playRate := max(base*factor, streamSmoothMinPlayRate)
	s.carryRunes = min(s.carryRunes+playRate*dt.Seconds(), 256)
	emitN := min(int(s.carryRunes), s.bufferedRunes)
	if age := now.Sub(s.queue[s.head].at); age > streamSmoothMaxHold && emitN < s.queue[s.head].runes {
		emitN = min(s.bufferedRunes, s.queue[s.head].runes)
	}
	if emitN <= 0 {
		return s.advanceNextAt(now)
	}
	out := s.popRunes(emitN)
	s.carryRunes = max(s.carryRunes-float64(emitN), 0)
	return append(out, s.advanceNextAt(now)...)
}

func (s *streamSmoother) advanceNextAt(now time.Time) []model.ChatEvent {
	if s.len() == 0 {
		s.resetPace()
		return nil
	}
	if s.nextAt.IsZero() {
		s.nextAt = now.Add(streamSmoothTickInterval)
	} else {
		s.nextAt = s.nextAt.Add(streamSmoothTickInterval)
		if now.Sub(s.nextAt) > streamSmoothMaxTickLag {
			s.nextAt = now.Add(streamSmoothTickInterval)
		}
	}
	return nil
}

// flush 立即按原顺序排空全部剩余文本，用于 EOF、错误、工具调用、Synthetic 提示与形态切换等不能延迟的边界。
func (s *streamSmoother) flush() []model.ChatEvent {
	var out []model.ChatEvent
	for s.len() > 0 {
		out = append(out, s.pop().event())
	}
	s.resetPace()
	s.prevDeltaAt = time.Time{}
	s.tightCount = 0
	s.kind = 0
	s.bufferedBytes = 0
	s.bufferedRunes = 0
	s.samplesT = nil
	s.samplesN = nil
	s.sampleHead = 0
	s.winRunes = 0
	s.arrRate = 0
	s.burstGapEWMA = 0
	return out
}

type smoothUpstreamResult struct {
	ev  model.ChatEvent
	err error
}

// streamSmoothStream 把 streamSmoother 包装为标准 ChatStream（与 postProcessStream 同一抽象）：
// 上游读取 goroutine 只负责搬运到 inCh，push/tick/flush 全部在 Next 调用方 goroutine 内串行执行；
// 边界事件与 EOF/错误先把队列排空再下发，确保不丢字、不乱序、不延迟收尾。
type streamSmoothStream struct {
	inner     model.ChatStream
	sm        streamSmoother
	inCh      chan smoothUpstreamResult
	cancel    context.CancelFunc
	closeOnce sync.Once
	closeErr  error
	pending   []model.ChatEvent
	done      bool
	termErr   error
}

func newStreamSmoothStream(ctx context.Context, inner model.ChatStream) *streamSmoothStream {
	runCtx, cancel := context.WithCancel(ctx)
	s := &streamSmoothStream{
		inner:  inner,
		inCh:   make(chan smoothUpstreamResult, streamSmoothUpstreamBuffer),
		cancel: cancel,
	}
	go func() {
		defer close(s.inCh)
		for {
			ev, err := inner.Next(runCtx)
			select {
			case s.inCh <- smoothUpstreamResult{ev: ev, err: err}:
			case <-runCtx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	return s
}

func (s *streamSmoothStream) Next(ctx context.Context) (model.ChatEvent, error) {
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		if len(s.pending) > 0 {
			ev := s.pending[0]
			s.pending[0] = model.ChatEvent{}
			s.pending = s.pending[1:]
			return ev, nil
		}
		if s.termErr != nil {
			return model.ChatEvent{}, s.termErr
		}
		if s.done {
			return model.ChatEvent{}, io.EOF
		}

		var tickC <-chan time.Time
		if s.sm.len() > 0 {
			if timer == nil {
				timer = time.NewTimer(s.sm.nextDelay(time.Now()))
			} else {
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				timer.Reset(s.sm.nextDelay(time.Now()))
			}
			tickC = timer.C
		}

		select {
		case <-ctx.Done():
			return model.ChatEvent{}, ctx.Err()
		case <-tickC:
			s.pending = append(s.pending, s.sm.tick(time.Now())...)
		case res, ok := <-s.inCh:
			if !ok {
				s.pending = append(s.pending, s.sm.flush()...)
				s.done = true
				continue
			}
			if res.err != nil {
				s.pending = append(s.pending, s.sm.flush()...)
				if errors.Is(res.err, io.EOF) {
					s.done = true
				} else {
					s.termErr = res.err
				}
				continue
			}
			s.pending = append(s.pending, s.sm.push(res.ev, time.Now())...)
		}
	}
}

func (s *streamSmoothStream) Close() error {
	s.closeOnce.Do(func() {
		s.cancel()
		if s.inner != nil {
			s.closeErr = s.inner.Close()
		}
	})
	return s.closeErr
}

// UsageSessionID 透传底层流给出的计费会话 ID。
func (s *streamSmoothStream) UsageSessionID() string {
	if p, ok := s.inner.(interface{ UsageSessionID() string }); ok {
		return p.UsageSessionID()
	}
	return ""
}

// ChannelHint 透传底层流选择的通道（v5/v3/text）。
func (s *streamSmoothStream) ChannelHint() string {
	if p, ok := s.inner.(interface{ ChannelHint() string }); ok {
		return p.ChannelHint()
	}
	return ""
}

// AfterCompaction 透传底层流是否带压缩标记。
func (s *streamSmoothStream) AfterCompaction() bool {
	if p, ok := s.inner.(interface{ AfterCompaction() bool }); ok {
		return p.AfterCompaction()
	}
	return false
}
