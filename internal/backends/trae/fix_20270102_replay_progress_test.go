package trae

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/many-mouth/many-mouth/internal/backends/trae/upstream"
	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/model"
)

type replayProgressStubStream struct {
	events []model.ChatEvent
	idx    int
}

func (s *replayProgressStubStream) Next(ctx context.Context) (model.ChatEvent, error) {
	if s.idx >= len(s.events) {
		return model.ChatEvent{}, io.EOF
	}
	ev := s.events[s.idx]
	s.idx++
	return ev, nil
}

func (s *replayProgressStubStream) Close() error { return nil }

func TestSummaryProgressStreamLazyNoticeAndCleanText(t *testing.T) {
	startedCh := make(chan struct{}, 1)
	ps := newSummaryProgressStream(context.Background(), "v3", func(ctx context.Context) (model.ChatStream, error) {
		select {
		case startedCh <- struct{}{}:
		default:
		}
		reportSummaryProgress(ctx, "压缩中…（已完成 1/2 段）")
		time.Sleep(120 * time.Millisecond)
		reportSummaryProgress(ctx, "压缩中…（已完成 2/2 段）")
		return &replayProgressStubStream{events: []model.ChatEvent{
			{Type: model.EventTextDelta, Text: "REAL_ANSWER_ONLY"},
			{Type: model.EventFinish},
		}}, nil
	})
	defer ps.Close()

	begin := time.Now()
	ev1, err := ps.Next(context.Background())
	if err != nil {
		t.Fatalf("first Next err: %v", err)
	}
	if time.Since(begin) > 50*time.Millisecond {
		t.Fatalf("first Next must return notice immediately without blocking on summary, took %v", time.Since(begin))
	}
	if ev1.Type != model.EventReasoningDelta || !ev1.Synthetic || !strings.Contains(ev1.Reasoning, "压缩中") {
		t.Fatalf("first event must be synthetic compressing notice, got %+v", ev1)
	}

	var sawProgress bool
	var text strings.Builder
	for {
		ev, err := ps.Next(context.Background())
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Next err: %v", err)
		}
		if ev.Type == model.EventReasoningDelta && ev.Synthetic && strings.Contains(ev.Reasoning, "已完成") {
			sawProgress = true
		}
		if ev.Type == model.EventTextDelta {
			if strings.Contains(ev.Text, "压缩中") {
				t.Fatalf("synthetic notice leaked into text delta: %q", ev.Text)
			}
			text.WriteString(ev.Text)
		}
		if ev.Type == model.EventFinish {
			break
		}
	}
	if !sawProgress {
		t.Fatal("expected segment progress notice during summary")
	}
	if text.String() != "REAL_ANSWER_ONLY" {
		t.Fatalf("final text = %q, want REAL_ANSWER_ONLY", text.String())
	}
}

func TestSummaryProgressStreamErrorAndCancel(t *testing.T) {
	wantErr := model.NewAPIError(502, "boom", "summary upstream failed")
	ps := newSummaryProgressStream(context.Background(), "v5", func(ctx context.Context) (model.ChatStream, error) {
		time.Sleep(20 * time.Millisecond)
		return nil, wantErr
	})
	defer ps.Close()
	if _, err := ps.Next(context.Background()); err != nil {
		t.Fatalf("first Next should emit notice without error, got %v", err)
	}
	gotErr := false
	for i := 0; i < 10; i++ {
		ev, err := ps.Next(context.Background())
		if err != nil {
			var apiErr *model.APIError
			if errors.As(err, &apiErr) && apiErr.Code == "boom" {
				gotErr = true
				break
			}
			t.Fatalf("unexpected error: %v", err)
		}
		if ev.Type == model.EventError {
			gotErr = true
			break
		}
	}
	if !gotErr {
		t.Fatal("background start error must be surfaced to caller")
	}

	// 未完成时 Close 能取消后台 start 的 ctx，不挂起。
	ps2 := newSummaryProgressStream(context.Background(), "v3", func(ctx context.Context) (model.ChatStream, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	_, _ = ps2.Next(context.Background())
	done := make(chan struct{})
	go func() { _ = ps2.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Close hung")
	}
}

// 端到端验证 V3/V5：超预算非工作轮流式请求，OpenChat 立即返回（后台压缩），客户端先收到「压缩中」思考提示与进度，最后收到模型正式回答正文。
func TestFullReplayEmitsCompressingNoticeBeforeAnswer(t *testing.T) {
	for _, tc := range []struct {
		name string
		v5   bool
	}{
		{name: "v3 stream", v5: false},
		{name: "v5 stream", v5: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.Contains(r.URL.Path, "history_state") {
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"message":"ok"}`))
					return
				}
				if tc.v5 {
					if r.URL.Path != "/api/agent/v5/generate" {
						w.WriteHeader(http.StatusNotFound)
						return
					}
					body := decodeCapturedNativeBody(t, r)
					prompt := v5rPromptText(body, "input", "user_message", "messages")
					w.Header().Set("Content-Type", "text/event-stream")
					if strings.Contains(prompt, "你是网关内部的上下文压缩器") {
						time.Sleep(80 * time.Millisecond)
						v5rWriteCompletedText(w, "ctx-sum", "内部摘要要点：已记录关键文件路径与决策原因，暗号 sumkey-123，后续按计划执行。", "hs1", "hs2")
						return
					}
					v5rWriteCompletedText(w, "ctx-main", "FINAL_ANSWER_V5", "hm1", "hm2")
					return
				}
				if r.URL.Path != upstream.NativeCreatePath {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				body := decodeCapturedNativeBody(t, r)
				prompt := capturedUserText(body, "user_input", "messages")
				w.Header().Set("Content-Type", "text/event-stream")
				if strings.Contains(prompt, "你是网关内部的上下文压缩器") {
					time.Sleep(80 * time.Millisecond)
					v3rWriteNormalReply(w, "task-sum", "内部摘要要点：已记录关键文件路径与决策原因，暗号 sumkey-123，后续按计划执行。", "hs1", "hs2")
					return
				}
				v3rWriteNormalReply(w, "task-main", "FINAL_ANSWER_V3", "hm1", "hm2")
			}))
			defer server.Close()

			p := newTestProvider(t, &config.Config{
				ModelGateway: server.URL, UsageAPIHost: server.URL, NativeTools: true, NativeV5: tc.v5,
				NativeContinuation: true, NativeRetries: 0, NativeHistoryTTL: config.SecondsPerDay,
			}, newTestDB(t))
			p.billing = nil
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			rec := addTestAccount(t, p, "user-cprog-"+t.Name(), time.Now().Unix()+3600)
			insertTestCatalog(t, p, "m1")
			acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}

			var msgs []model.Message
			for i := 0; i < 50; i++ {
				role := model.RoleUser
				if i%2 == 1 {
					role = model.RoleAssistant
				}
				msgs = append(msgs, model.Message{Role: role, Content: []model.ContentPart{{Type: "text", Text: strings.Repeat("旧对话内容", 3000)}}})
			}
			msgs = append(msgs, model.Message{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "请压缩总结以上对话"}}})
			req := &model.ChatRequest{RequestID: "prog-e2e", ConversationID: "conv-prog-e2e", Model: "ide-m1", Stream: true, Messages: msgs}

			openStart := time.Now()
			stream, err := p.OpenChat(ctx, req, acct)
			if err != nil {
				t.Fatalf("OpenChat: %v", err)
			}
			if elapsed := time.Since(openStart); elapsed > 2*time.Second {
				t.Fatalf("OpenChat must return lazy progress stream without waiting for summaries, took %v", elapsed)
			}
			defer stream.Close()

			ev1, err := stream.Next(ctx)
			if err != nil {
				t.Fatalf("first Next: %v", err)
			}
			if ev1.Type != model.EventReasoningDelta || !ev1.Synthetic || !strings.Contains(ev1.Reasoning, "压缩中") {
				t.Fatalf("first client event must be synthetic 压缩中 notice, got %+v", ev1)
			}

			var text strings.Builder
			var progressNotices int
			for {
				ev, nerr := stream.Next(ctx)
				if errors.Is(nerr, io.EOF) {
					break
				}
				if nerr != nil {
					t.Fatalf("Next err: %v", nerr)
				}
				if ev.Type == model.EventError && ev.Err != nil {
					t.Fatalf("stream error: %+v", ev.Err)
				}
				if ev.Type == model.EventReasoningDelta && ev.Synthetic && (strings.Contains(ev.Reasoning, "压缩中") || strings.Contains(ev.Reasoning, "/")) {
					progressNotices++
				}
				if ev.Type == model.EventTextDelta {
					text.WriteString(ev.Text)
				}
				if ev.Type == model.EventFinish {
					break
				}
			}
			wantText := "FINAL_ANSWER_V3"
			if tc.v5 {
				wantText = "FINAL_ANSWER_V5"
			}
			if text.String() != wantText {
				t.Fatalf("client visible answer text = %q, want %q", text.String(), wantText)
			}
			if progressNotices < 1 {
				t.Fatal("expected segment progress notices during summarization")
			}
		})
	}
}

func TestProgressNoticesIncludeProgressAndWaitingReply(t *testing.T) {
	ps := newSummaryProgressStream(context.Background(), "v5", func(ctx context.Context) (model.ChatStream, error) {
		reportSummaryProgress(ctx, "1/2...")
		reportSummaryProgress(ctx, "2/2...")
		time.Sleep(50 * time.Millisecond)
		return &replayProgressStubStream{events: []model.ChatEvent{
			{Type: model.EventTextDelta, Text: "DONE_TEXT"},
			{Type: model.EventFinish},
		}}, nil
	})
	defer ps.Close()

	var notices []string
	var text strings.Builder
	for {
		ev, err := ps.Next(context.Background())
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if ev.Type == model.EventReasoningDelta && ev.Synthetic {
			notices = append(notices, ev.Reasoning)
		}
		if ev.Type == model.EventTextDelta {
			text.WriteString(ev.Text)
		}
		if ev.Type == model.EventFinish {
			break
		}
	}
	joined := strings.Join(notices, "")
	if want := "压缩中...1/2...2/2...等待回复"; joined != want {
		t.Fatalf("progress concatenated = %q, want %q (all=%v)", joined, want, notices)
	}
	if text.String() != "DONE_TEXT" {
		t.Fatalf("text = %q", text.String())
	}
}

// 核心闭环测试：客户端 system 每轮带变化的时间戳不会触发全量重放；
// 网关压缩存好书签后，客户端把未压缩的原始全量历史塞回来，仍能直接续上游会话且不再二次压缩。
func TestResumeIgnoresChangingSystemAndAvoidsRecompressLoop(t *testing.T) {
	var mu sync.Mutex
	var bodies []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "history_state") {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"missing":[]}`))
			return
		}
		if r.URL.Path != upstream.NativeCreatePath {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		body := decodeCapturedNativeBody(t, r)
		mu.Lock()
		bodies = append(bodies, body)
		idx := len(bodies)
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		v3rWriteNormalReply(w, fmt.Sprintf("task-%d", idx), fmt.Sprintf("REPLY_%d", idx), fmt.Sprintf("h%d-a", idx), fmt.Sprintf("h%d-b", idx))
	}))
	defer server.Close()

	p := newTestProvider(t, &config.Config{
		ModelGateway: server.URL, UsageAPIHost: server.URL, NativeTools: true, NativeV5: false,
		NativeContinuation: true, NativeRetries: 0, NativeHistoryTTL: config.SecondsPerDay,
	}, newTestDB(t))
	p.billing = nil
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	rec := addTestAccount(t, p, "user-loop-check", time.Now().Unix()+3600)
	insertTestCatalog(t, p, "m1")
	acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}
	tools := v5TestTool()
	convKey := "conv-loop-check"

	// Turn 1: sys(t=1) + user q1
	req1 := &model.ChatRequest{RequestID: "lp1", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: tools,
		Messages: []model.Message{
			v3rTextMsg(model.RoleSystem, "当前时间 10:00 记忆快照A"),
			v3rTextMsg(model.RoleUser, "q1"),
		}}
	s1, err := p.OpenChat(ctx, req1, acct)
	if err != nil {
		t.Fatal(err)
	}
	_ = drainTestStream(t, ctx, s1)

	// Turn 2: sys(t=2 变了!) + user q1 + assistant REPLY_1 + user q2 -> 仍应命中续聊，只发 q2 增量
	req2 := &model.ChatRequest{RequestID: "lp2", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: tools,
		Messages: []model.Message{
			v3rTextMsg(model.RoleSystem, "当前时间 10:05 记忆快照B（变了）"),
			v3rTextMsg(model.RoleUser, "q1"),
			v3rTextMsg(model.RoleAssistant, "REPLY_1"),
			v3rTextMsg(model.RoleUser, "q2-new"),
		}}
	s2, err := p.OpenChat(ctx, req2, acct)
	if err != nil {
		t.Fatal(err)
	}
	_ = drainTestStream(t, ctx, s2)

	mu.Lock()
	if len(bodies) != 2 {
		mu.Unlock()
		t.Fatalf("expected 2 creates (turn2 must resume, not full replay), got %d", len(bodies))
	}
	b2 := bodies[1]
	mu.Unlock()
	if len(capturedStringList(b2["history_id_list"])) == 0 {
		t.Fatalf("turn2 must use server continuation (history_id_list non-empty), body=%v", b2["history_id_list"])
	}
	prompt2 := capturedUserText(b2, "user_input", "messages")
	if !strings.Contains(prompt2, "q2-new") {
		t.Fatalf("turn2 tail missing new message: %q", prompt2)
	}
}
