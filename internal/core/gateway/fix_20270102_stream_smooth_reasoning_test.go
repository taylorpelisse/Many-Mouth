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

func joinReasoning(evs []model.ChatEvent) string {
	var sb strings.Builder
	for _, ev := range evs {
		sb.WriteString(ev.Reasoning)
	}
	return sb.String()
}

// 带网络抖动的均匀思考细流（间隔在 8ms 上下跳动）必须原样直通，绝不进入平滑队列。
func TestStreamSmoothJitteryReasoningPassesThroughUnqueued(t *testing.T) {
	var sm streamSmoother
	t0 := time.Unix(5000, 0)
	now := t0
	gaps := []time.Duration{3, 14, 5, 19, 7, 11, 2, 25, 6, 16}
	for i := 0; i < 120; i++ {
		now = now.Add(gaps[i%len(gaps)] * time.Millisecond)
		in := model.ChatEvent{Type: model.EventReasoningDelta, Reasoning: "思考词", ContextCompacted: i == 50}
		out := sm.push(in, now)
		if len(out) != 1 || out[0].Reasoning != in.Reasoning || sm.len() != 0 {
			t.Fatalf("jittery reasoning delta %d was buffered instead of passing through: out=%+v queued=%d", i, out, sm.len())
		}
		if out[0].ContextCompacted != in.ContextCompacted {
			t.Fatalf("delta %d lost passthrough metadata", i)
		}
	}
}

// 思考停顿后恢复：大块首批与密集小簇都必须首片立即下发、短窗口内排干，绝不出现秒级干等。
func TestStreamSmoothReasoningPauseResumeNeverStalls(t *testing.T) {
	var sm streamSmoother
	t0 := time.Unix(6000, 0)
	now := t0
	for i := 0; i < 15; i++ {
		sm.push(model.ChatEvent{Type: model.EventReasoningDelta, Reasoning: "预热思考内容"}, now)
		now = now.Add(30 * time.Millisecond)
	}

	// 停顿 2 秒后到达 120 字的大块思考
	burstAt := now.Add(2 * time.Second)
	big := strings.Repeat("停顿恢复后的思考文字", 12)
	out := sm.push(model.ChatEvent{Type: model.EventReasoningDelta, Reasoning: big}, burstAt)
	if len(out) == 0 || joinReasoning(out) == "" {
		t.Fatal("large reasoning burst after pause must emit head slice immediately on push")
	}
	got := joinReasoning(out)
	lastEmitAt := burstAt
	maxGap := time.Duration(0)
	nextTick := burstAt.Add(streamSmoothTickInterval)
	for now = burstAt; now.Before(burstAt.Add(time.Second)) && sm.len() > 0; now = nextTick {
		evOut := sm.tick(nextTick)
		if sm.len() > 0 || len(evOut) > 0 {
			gap := nextTick.Sub(lastEmitAt)
			if gap > maxGap {
				maxGap = gap
			}
			lastEmitAt = nextTick
		}
		got += joinReasoning(evOut)
		nextTick = nextTick.Add(streamSmoothTickInterval)
	}
	if sm.len() != 0 || got != big {
		t.Fatalf("reasoning burst after pause not fully drained in order: queued=%d match=%v", sm.len(), got == big)
	}
	if maxGap > 2*streamSmoothTickInterval {
		t.Fatalf("emission gap %v while draining after pause, want <= %v", maxGap, 2*streamSmoothTickInterval)
	}
}

// 思考积压未排空时正文开始：思考残余必须先立即排空，正文首字同一拍紧随其后，绝不排在思考队列后面等。
func TestStreamSmoothModalitySwitchDoesNotDelayTextBehindReasoning(t *testing.T) {
	var sm streamSmoother
	t0 := time.Unix(7000, 0)
	reasoning := strings.Repeat("思考积压段落", 40)
	first := sm.push(model.ChatEvent{Type: model.EventReasoningDelta, Reasoning: reasoning}, t0)
	if sm.len() == 0 {
		t.Fatal("expected reasoning remainder queued before switch")
	}
	txtEv := model.ChatEvent{Type: model.EventTextDelta, Text: "正文首字"}
	out := sm.push(txtEv, t0.Add(2*time.Millisecond))
	if sm.len() != 0 {
		t.Fatalf("modality switch must drain reasoning queue immediately, still queued %d", sm.len())
	}
	if len(out) == 0 || out[len(out)-1].Text != "正文首字" {
		t.Fatalf("text first token must be emitted immediately after drained reasoning, last=%+v", out)
	}
	if joinReasoning(first)+joinReasoning(out) != reasoning || joinTexts(out) != "正文首字" {
		t.Fatalf("order across reasoning->text switch broken")
	}
}

// 端到端真实时钟：抖动思考细流从上游 Next 到 smoother 出队，单字附加延迟必须接近 0。
func TestStreamSmoothStreamLiveJitteryReasoningAddsNoStall(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	type feed struct {
		at time.Time
		ev model.ChatEvent
	}
	start := time.Now().Add(5 * time.Millisecond)
	var feeds []feed
	cur := start
	want := strings.Builder{}
	for i := 0; i < 60; i++ {
		gap := 4 * time.Millisecond
		if i%2 == 1 {
			gap = 20 * time.Millisecond
		}
		cur = cur.Add(gap)
		txt := "思考片段"
		want.WriteString(txt)
		feeds = append(feeds, feed{at: cur, ev: model.ChatEvent{Type: model.EventReasoningDelta, Reasoning: txt}})
	}

	ch := make(chan model.ChatEvent, 64)
	go func() {
		for _, f := range feeds {
			timer := time.NewTimer(time.Until(f.at))
			<-timer.C
			ch <- f.ev
		}
		close(ch)
	}()

	inner := &chanChatStream{ch: ch}
	s := newStreamSmoothStream(ctx, inner)
	defer s.Close()

	arrivalByRune := make([]time.Time, 0, 4096)
	gotRunes := 0
	var got strings.Builder
	maxLag := time.Duration(0)
	var lastAt time.Time
	maxGap := time.Duration(0)

	for {
		// 非阻塞收尽当前已到达的上游事件，再决定 Next 等待
		ev, err := s.Next(ctx)
		now := time.Now()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			t.Fatalf("Next failed: %v", err)
		}
		// 估算已到达输入 rune 数：按时间进度
		for len(arrivalByRune) < len(feeds)*utf8.RuneCountInString("思考片段") {
			idx := len(arrivalByRune)
			if feeds[idx/utf8.RuneCountInString("思考片段")].at.After(now) {
				break
			}
			arrivalByRune = append(arrivalByRune, feeds[idx/utf8.RuneCountInString("思考片段")].at)
		}
		if ev.Reasoning == "" {
			continue
		}
		if !lastAt.IsZero() {
			maxGap = max(maxGap, now.Sub(lastAt))
		}
		lastAt = now
		got.WriteString(ev.Reasoning)
		n := utf8.RuneCountInString(ev.Reasoning)
		for k := 0; k < n && gotRunes+k < len(arrivalByRune); k++ {
			maxLag = max(maxLag, now.Sub(arrivalByRune[gotRunes+k]))
		}
		gotRunes += n
	}
	if got.String() != want.String() {
		t.Fatalf("live reasoning text mismatch: got %d runes want %d runes", utf8.RuneCountInString(got.String()), utf8.RuneCountInString(want.String()))
	}
	if maxLag > 60*time.Millisecond {
		t.Fatalf("reasoning runes held up to %v in smoother on jittery steady flow", maxLag)
	}
	if maxGap > 80*time.Millisecond {
		t.Fatalf("reasoning emission gap %v too long on steady flow", maxGap)
	}
}

type chanChatStream struct {
	ch <-chan model.ChatEvent
}

func (s *chanChatStream) Next(ctx context.Context) (model.ChatEvent, error) {
	select {
	case ev, ok := <-s.ch:
		if !ok {
			return model.ChatEvent{}, io.EOF
		}
		return ev, nil
	case <-ctx.Done():
		return model.ChatEvent{}, ctx.Err()
	}
}

func (s *chanChatStream) Close() error { return nil }
