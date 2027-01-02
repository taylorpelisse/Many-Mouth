package gateway

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/many-mouth/many-mouth/internal/core/model"
)

func joinTexts(evs []model.ChatEvent) string {
	var sb strings.Builder
	for _, ev := range evs {
		sb.WriteString(ev.Text)
	}
	return sb.String()
}

func TestStreamSmootherBurstSplitsPreservesUTF8AndMetadata(t *testing.T) {
	var sm streamSmoother
	base := time.Unix(1000, 0)
	original := strings.Repeat("中文测试abc-", 60)
	usage := &model.Usage{PromptTokens: 12, CompletionTokens: 300}
	in := model.ChatEvent{Type: model.EventTextDelta, Text: original, Usage: usage, FinishReason: "stop", ContextCompacted: true}

	all := sm.push(in, base)
	if len(all) == 0 || sm.len() == 0 {
		t.Fatalf("expected immediate first piece and queued remainder, got immediate=%d queued=%d", len(all), sm.len())
	}
	now := base
	for sm.len() > 0 {
		now = now.Add(20 * time.Millisecond)
		all = append(all, sm.tick(now)...)
	}

	var text strings.Builder
	usageCount, finishCount, compactCount := 0, 0, 0
	lastContentIdx := -1
	for i, ev := range all {
		if !utf8.ValidString(ev.Text) {
			t.Fatalf("piece %d breaks UTF-8 boundary: %q", i, ev.Text)
		}
		text.WriteString(ev.Text)
		if ev.Usage != nil {
			usageCount++
		}
		if ev.FinishReason != "" {
			finishCount++
		}
		if ev.ContextCompacted {
			compactCount++
		}
		if ev.Text != "" {
			lastContentIdx = i
		}
	}
	if text.String() != original {
		t.Fatalf("reassembled mismatch: got %d runes want %d", utf8.RuneCountInString(text.String()), utf8.RuneCountInString(original))
	}
	if usageCount != 1 || finishCount != 1 || compactCount != 1 {
		t.Fatalf("metadata duplicated: usage=%d finish=%d compact=%d", usageCount, finishCount, compactCount)
	}
	last := len(all) - 1
	if all[last].Usage == nil || all[last].FinishReason != "stop" || lastContentIdx != last {
		t.Fatal("metadata must ride on final content piece")
	}
}

func TestStreamSmootherSmallDeltasPassThroughUnchanged(t *testing.T) {
	var sm streamSmoother
	now := time.Unix(2000, 0)
	for i := 0; i < 20; i++ {
		now = now.Add(25 * time.Millisecond)
		in := model.ChatEvent{Type: model.EventTextDelta, Text: "你好"}
		out := sm.push(in, now)
		if len(out) != 1 || out[0].Text != in.Text || sm.len() != 0 {
			t.Fatalf("steady small delta should pass through directly: %+v", out)
		}
	}
}

func TestStreamSmootherToolBoundaryAndEOFFlushImmediately(t *testing.T) {
	big := strings.Repeat("一段测试文字", 50)
	toolEv := model.ChatEvent{Type: model.EventToolCallDelta, ToolCall: &model.ToolCallDelta{ID: "c1", Name: "f", Arguments: "{}"}}

	var sm streamSmoother
	now := time.Unix(3000, 0)
	firstOut := sm.push(model.ChatEvent{Type: model.EventTextDelta, Text: big}, now)
	out := sm.push(toolEv, now.Add(5*time.Millisecond))
	if sm.len() != 0 {
		t.Fatal("tool boundary must drain queue")
	}
	if len(out) == 0 || out[len(out)-1].ToolCall == nil || out[len(out)-1].ToolCall.ID != "c1" {
		t.Fatal("tool call must come after all drained text")
	}
	got := joinTexts(firstOut) + joinTexts(out[:len(out)-1])
	if got != big {
		t.Fatalf("text mismatch across tool boundary: got %d bytes want %d", len(got), len(big))
	}

	var sm2 streamSmoother
	first2 := sm2.push(model.ChatEvent{Type: model.EventTextDelta, Text: big}, now)
	rem := sm2.flush()
	if len(rem) == 0 || sm2.len() != 0 || joinTexts(first2)+joinTexts(rem) != big {
		t.Fatal("explicit flush must drain all remaining text immediately and in order")
	}
}

func TestStreamSmootherBufferCapNeverExceeded(t *testing.T) {
	var sm streamSmoother
	now := time.Unix(4000, 0)
	burst := strings.Repeat("0123456789abcdef", 128)
	for i := 0; i < 100; i++ {
		now = now.Add(time.Millisecond)
		_ = sm.push(model.ChatEvent{Type: model.EventTextDelta, Text: burst}, now)
		if sm.bufferedBytes > streamSmoothMaxBufferedBytes {
			t.Fatalf("bufferedBytes=%d exceeds cap %d", sm.bufferedBytes, streamSmoothMaxBufferedBytes)
		}
	}
}

func TestStreamSmootherKimiCadenceBridgesInterBurstPauses(t *testing.T) {
	var sm streamSmoother
	t0 := time.Unix(6000, 0)
	gap := 620 * time.Millisecond
	const totalBursts = 16
	var want strings.Builder
	var got strings.Builder

	// 模拟真实 Kimi 节奏：首个词 firstEv 直通，随后每 ~620ms 在 3ms 内砸来 ~260 字。
	want.WriteString("The")
	got.WriteString("The")
	type arrEv struct {
		at  time.Time
		txt string
	}
	var arrivals []arrEv
	for k := 0; k < totalBursts; k++ {
		base := t0.Add(time.Duration(k) * gap)
		burst := strings.Repeat("user wants a smooth stream of tokens ", 8)[:260]
		want.WriteString(burst)
		for j := 0; j < 5; j++ {
			arrivals = append(arrivals, arrEv{base.Add(time.Duration(j) * time.Millisecond), burst[j*52 : (j+1)*52]})
		}
	}
	endAt := t0.Add(time.Duration(totalBursts)*gap + 3*time.Second)
	lastEmitAt := t0
	nextTick := t0
	ui := 0
	var steadyGaps []time.Duration
	maxPushRunes := 0

	emitNote := func(evs []model.ChatEvent, now time.Time) {
		for _, ev := range evs {
			txt := ev.Reasoning + ev.Text
			if txt == "" {
				continue
			}
			rel := now.Sub(t0)
			if rel > 2*gap && rel < time.Duration(totalBursts-1)*gap {
				steadyGaps = append(steadyGaps, now.Sub(lastEmitAt))
			}
			lastEmitAt = now
			got.WriteString(txt)
		}
	}

	for now := t0; !now.After(endAt); now = now.Add(time.Millisecond) {
		for ui < len(arrivals) && !arrivals[ui].at.After(now) {
			a := arrivals[ui]
			out := sm.push(model.ChatEvent{Type: model.EventReasoningDelta, Reasoning: a.txt}, a.at)
			if ui < 5 {
				maxPushRunes = max(maxPushRunes, utf8.RuneCountInString(joinReasoning(out)))
			}
			emitNote(out, a.at)
			ui++
		}
		if !now.Before(nextTick) {
			emitNote(sm.tick(now), now)
			nextTick = nextTick.Add(streamSmoothTickInterval)
			if now.Sub(nextTick) > streamSmoothMaxTickLag {
				nextTick = now.Add(streamSmoothTickInterval)
			}
		}
	}

	if sm.len() != 0 {
		t.Fatalf("queue should drain naturally before EOF, still %d pieces", sm.len())
	}
	if got.String() != want.String() {
		t.Fatalf("reassembled text mismatch: got %d runes want %d runes", utf8.RuneCountInString(got.String()), utf8.RuneCountInString(want.String()))
	}
	if maxPushRunes <= 0 || maxPushRunes > streamSmoothHeadRunes+52 {
		t.Fatalf("unexpected push immediate runes: %d", maxPushRunes)
	}
	maxSteadyGap := time.Duration(0)
	for _, g := range steadyGaps {
		maxSteadyGap = max(maxSteadyGap, g)
	}
	if maxSteadyGap > 200*time.Millisecond {
		t.Fatalf("steady output still stalls for %v across 620ms bursts (want <=200ms)", maxSteadyGap)
	}
}

func TestStreamSmootherIrregularGapsAndTimerJitter(t *testing.T) {
	var sm streamSmoother
	now := time.Unix(9000, 0)
	gaps := []time.Duration{480 * time.Millisecond, 720 * time.Millisecond, 550 * time.Millisecond, 640 * time.Millisecond, 510 * time.Millisecond}
	jitters := []time.Duration{7 * time.Millisecond, 31 * time.Millisecond, 11 * time.Millisecond, 47 * time.Millisecond, 18 * time.Millisecond}
	var want, got strings.Builder

	for i, g := range gaps {
		b := strings.Repeat(string(rune('甲'+i)), 300)
		want.WriteString(b)
		got.WriteString(joinTexts(sm.push(model.ChatEvent{Type: model.EventTextDelta, Text: b}, now)))
		end := now.Add(g)
		step := 0
		for now.Before(end) {
			now = now.Add(jitters[step%len(jitters)])
			step++
			if now.After(end) {
				now = end
			}
			for _, ev := range sm.tick(now) {
				if !utf8.ValidString(ev.Text) {
					t.Fatal("invalid UTF-8 emitted under jitter")
				}
				got.WriteString(ev.Text)
			}
		}
	}
	got.WriteString(joinTexts(sm.flush()))
	if got.String() != want.String() {
		t.Fatal("irregular timing broke text integrity or order")
	}
}

func TestStreamSmootherMicroClusterNeverHoldsQueuedText(t *testing.T) {
	var sm streamSmoother
	t0 := time.Unix(12000, 0)
	const clusters = 12
	const deltasPerCluster = 10
	clusterGap := 780 * time.Millisecond
	intraStep := 200 * time.Microsecond
	deltaText := strings.Repeat("溪", 6)

	type timedEv struct {
		at time.Time
		ev model.ChatEvent
	}
	var upstream []timedEv
	var want strings.Builder
	for c := 0; c < clusters; c++ {
		base := t0.Add(time.Duration(c) * clusterGap)
		for j := 0; j < deltasPerCluster; j++ {
			txt := deltaText
			if j == 0 {
				txt = strings.Repeat(string(rune('A'+c%26)), 6)
			}
			want.WriteString(txt)
			upstream = append(upstream, timedEv{at: base.Add(time.Duration(j) * intraStep), ev: model.ChatEvent{Type: model.EventTextDelta, Text: txt}})
		}
	}
	endAt := t0.Add(time.Duration(clusters)*clusterGap + 3*time.Second)

	var got strings.Builder
	ui := 0
	nextTick := t0
	lastEmitAt := t0
	hadBacklogAtLastEmit := false
	maxHoldStall := time.Duration(0)
	clusterFirstDelay := make([]time.Duration, clusters)
	for i := range clusterFirstDelay {
		clusterFirstDelay[i] = -1
	}

	noteEmit := func(evs []model.ChatEvent, at time.Time) {
		for _, ev := range evs {
			if ev.Text == "" {
				continue
			}
			if hadBacklogAtLastEmit {
				maxHoldStall = max(maxHoldStall, at.Sub(lastEmitAt))
			}
			got.WriteString(ev.Text)
			lastEmitAt = at
			hadBacklogAtLastEmit = sm.len() > 0
			gotRunes := utf8.RuneCountInString(got.String())
			clusterRunes := deltasPerCluster * utf8.RuneCountInString(deltaText)
			c := (gotRunes - 1) / clusterRunes
			if c >= 0 && c < clusters && clusterFirstDelay[c] < 0 {
				clusterFirstDelay[c] = at.Sub(t0.Add(time.Duration(c) * clusterGap))
			}
		}
	}

	for now := t0; !now.After(endAt); now = now.Add(time.Millisecond) {
		for ui < len(upstream) && !upstream[ui].at.After(now) {
			at := upstream[ui].at
			j := ui % deltasPerCluster
			out := sm.push(upstream[ui].ev, at)
			if j == 0 && len(out) == 1 && out[0].Text == upstream[ui].ev.Text {
				noteEmit(out, at)
			} else {
				noteEmit(out, at)
			}
			ui++
		}
		if !now.Before(nextTick) {
			noteEmit(sm.tick(now), now)
			nextTick = nextTick.Add(streamSmoothTickInterval)
			if now.Sub(nextTick) > streamSmoothMaxTickLag {
				nextTick = now.Add(streamSmoothTickInterval)
			}
		}
	}

	if sm.len() != 0 {
		t.Fatalf("expected natural drain before EOF, still queued %d pieces", sm.len())
	}
	if got.String() != want.String() {
		t.Fatalf("micro-cluster text mismatch: got %d runes want %d runes", utf8.RuneCountInString(got.String()), utf8.RuneCountInString(want.String()))
	}
	// 只要队列里还有积压字，smoother 就绝不能把字压着不发（单字滞留/停播上限远低于 maxHold）。
	if maxHoldStall > 120*time.Millisecond {
		t.Fatalf("smoother stalled while holding backlog: max gap between emissions %v", maxHoldStall)
	}
	for c, d := range clusterFirstDelay {
		if d < 0 || d > 15*time.Millisecond {
			t.Fatalf("cluster %d opening chars delayed: %v", c, d)
		}
	}
}

func TestStreamSmootherOpeningNoHalfSecondStall(t *testing.T) {
	var sm streamSmoother
	t0 := time.Unix(20000, 0)
	type item struct {
		at  time.Time
		txt string
	}
	var ups []item
	var want strings.Builder
	clusterGap := 550 * time.Millisecond
	const clusters = 8
	for c := 0; c < clusters; c++ {
		base := t0.Add(time.Duration(c) * clusterGap)
		for j := 0; j < 10; j++ {
			off := time.Duration(j)*3*time.Millisecond + time.Duration(j/3)*12*time.Millisecond
			ch := strings.Repeat(string(rune('a'+c%26)), 6)
			if j == 0 && c == 0 {
				ch = "春天来了呀"
			}
			want.WriteString(ch)
			ups = append(ups, item{at: base.Add(off), txt: ch})
		}
	}

	var got strings.Builder
	firstOut := sm.push(model.ChatEvent{Type: model.EventTextDelta, Text: ups[0].txt}, ups[0].at)
	if joinTexts(firstOut) != ups[0].txt {
		t.Fatalf("first piece must pass immediately without delay, got %q", joinTexts(firstOut))
	}
	got.WriteString(joinTexts(firstOut))

	ui := 1
	endAt := t0.Add(clusters*clusterGap + 3*time.Second)
	nextTick := t0.Add(streamSmoothTickInterval)
	// 跟踪「队列非空但未输出任何字」的连续时长：只要有积压就绝不能压着不发。
	lastNonEmptyQueueWithEmit := t0
	maxHoldDuration := time.Duration(0)
	for now := t0; !now.After(endAt); now = now.Add(time.Millisecond) {
		for ui < len(ups) && !ups[ui].at.After(now) {
			at := ups[ui].at
			out := sm.push(model.ChatEvent{Type: model.EventTextDelta, Text: ups[ui].txt}, at)
			if joinTexts(out) != "" {
				got.WriteString(joinTexts(out))
				lastNonEmptyQueueWithEmit = now
			}
			if sm.len() == 0 {
				lastNonEmptyQueueWithEmit = now
			} else {
				maxHoldDuration = max(maxHoldDuration, now.Sub(lastNonEmptyQueueWithEmit))
			}
			ui++
		}
		if !now.Before(nextTick) {
			out := sm.tick(now)
			if joinTexts(out) != "" {
				got.WriteString(joinTexts(out))
				lastNonEmptyQueueWithEmit = now
			}
			if sm.len() == 0 {
				lastNonEmptyQueueWithEmit = now
			} else {
				maxHoldDuration = max(maxHoldDuration, now.Sub(lastNonEmptyQueueWithEmit))
			}
			nextTick = nextTick.Add(streamSmoothTickInterval)
			if now.Sub(nextTick) > streamSmoothMaxTickLag {
				nextTick = now.Add(streamSmoothTickInterval)
			}
		}
	}
	if sm.len() != 0 {
		t.Fatalf("expected all clusters drained without flush, still %d pieces queued", sm.len())
	}
	if got.String() != want.String() {
		t.Fatalf("opening test text mismatch: got %d runes want %d runes", utf8.RuneCountInString(got.String()), utf8.RuneCountInString(want.String()))
	}
	if maxHoldDuration > 150*time.Millisecond {
		t.Fatalf("smoother held queued characters without emitting for %v (want <=150ms)", maxHoldDuration)
	}
}

type errorAfterStream struct {
	evs   []model.ChatEvent
	index int
	err   error
}

func (s *errorAfterStream) Next(ctx context.Context) (model.ChatEvent, error) {
	if s.index >= len(s.evs) {
		return model.ChatEvent{}, s.err
	}
	ev := s.evs[s.index]
	s.index++
	return ev, nil
}

func (s *errorAfterStream) Close() error { return nil }

func TestStreamSmoothStreamEOFDrainsAllContentInOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	inner := newGatedChatStream()
	var want strings.Builder
	for c := 0; c < 4; c++ {
		for j := 0; j < 8; j++ {
			txt := strings.Repeat(string(rune('甲'+c)), 6)
			if j%3 == 0 {
				txt = "簇首" + txt
			}
			want.WriteString(txt)
			inner.events <- model.ChatEvent{Type: model.EventTextDelta, Text: txt}
		}
	}
	close(inner.events)

	s := newStreamSmoothStream(ctx, inner)
	defer s.Close()

	var got strings.Builder
	for {
		ev, err := s.Next(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("unexpected error before EOF: %v", err)
		}
		if !utf8.ValidString(ev.Text) {
			t.Fatalf("invalid UTF-8 emitted: %q", ev.Text)
		}
		got.WriteString(ev.Text)
	}
	if got.String() != want.String() {
		t.Fatalf("content mismatch across smooth stream: got %d runes want %d", utf8.RuneCountInString(got.String()), utf8.RuneCountInString(want.String()))
	}
}

func TestStreamSmoothStreamToolBoundaryDoesNotWaitForEOF(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	inner := newGatedChatStream()
	want := strings.Repeat("正文段落", 40)
	inner.events <- model.ChatEvent{Type: model.EventTextDelta, Text: want}
	toolEv := model.ChatEvent{Type: model.EventToolCallDelta, ToolCall: &model.ToolCallDelta{ID: "call_1", Name: "f", Arguments: "{}"}}
	inner.events <- toolEv

	s := newStreamSmoothStream(ctx, inner)
	defer s.Close()

	var got strings.Builder
	for {
		ev, err := s.Next(ctx)
		if err != nil {
			t.Fatalf("Next failed before tool boundary: %v", err)
		}
		if ev.ToolCall != nil {
			if ev.ToolCall.ID != "call_1" {
				t.Fatalf("unexpected tool id %q", ev.ToolCall.ID)
			}
			break
		}
		got.WriteString(ev.Text)
	}
	if got.String() != want {
		t.Fatalf("text before tool boundary mismatch: got %d runes want %d", utf8.RuneCountInString(got.String()), utf8.RuneCountInString(want))
	}
}

func TestStreamSmoothStreamNonEOFErrorKeepsChainAfterDrain(t *testing.T) {
	wantErr := errors.New("upstream boom")
	body := strings.Repeat("收尾文本", 50)
	inner := &errorAfterStream{
		evs: []model.ChatEvent{
			{Type: model.EventTextDelta, Text: body},
			{Type: model.EventTextDelta, Text: body},
		},
		err: wantErr,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	s := newStreamSmoothStream(ctx, inner)
	defer s.Close()

	var got strings.Builder
	var lastErr error
	for {
		ev, err := s.Next(ctx)
		if err != nil {
			lastErr = err
			break
		}
		got.WriteString(ev.Text)
	}
	if !errors.Is(lastErr, wantErr) {
		t.Fatalf("expected wrapped upstream error, got %v", lastErr)
	}
	if got.String() != body+body {
		t.Fatalf("buffered text lost before upstream error: got %d runes want %d", utf8.RuneCountInString(got.String()), utf8.RuneCountInString(body+body))
	}
}

func TestStreamSmoothStreamCloseUnblocksPendingNext(t *testing.T) {
	inner := newGatedChatStream()
	s := newStreamSmoothStream(context.Background(), inner)

	finished := make(chan struct{})
	go func() {
		defer close(finished)
		_, _ = s.Next(context.Background())
	}()
	if err := s.Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("second Close should be idempotent: %v", err)
	}
	select {
	case <-finished:
	case <-time.After(2 * time.Second):
		t.Fatal("Next did not unblock after Close")
	}
}
