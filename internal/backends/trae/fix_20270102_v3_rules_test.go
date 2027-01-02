package trae

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/backends/trae/upstream"
	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/model"
)

func v3rWeatherTool() []model.Tool {
	return []model.Tool{{Type: "function", Function: model.ToolFunctionDefinition{
		Name: "get_weather", Description: "query weather",
		Parameters: []byte(`{"type":"object","properties":{"city":{"type":"string"}}}`),
	}}}
}

func v3rTextMsg(role model.Role, text string) model.Message {
	return model.Message{Role: role, Content: []model.ContentPart{{Type: "text", Text: text}}}
}

func v3rSSE(w http.ResponseWriter, event, payload string) {
	fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, payload)
}

func v3rRootHistory(w http.ResponseWriter, id string) {
	v3rSSE(w, "history", fmt.Sprintf(`{"agent_type":"solo_agent","agent_id":"solo_agent","history_data":{"history_id":%q}}`, id))
}

func v3rWriteNormalReply(w http.ResponseWriter, taskID, text, histA, histB string) {
	w.Header().Set("Content-Type", "text/event-stream")
	v3rSSE(w, "task_created", fmt.Sprintf(`{"task_id":%q,"agent_run_id":"run-root"}`, taskID))
	v3rRootHistory(w, histA)
	v3rRootHistory(w, histB)
	raw, _ := json.Marshal(text)
	v3rSSE(w, "text_delta", fmt.Sprintf(`{"delta":%s}`, raw))
	v3rSSE(w, "token_usage", `{"usage":{"prompt_tokens":500,"completion_tokens":10,"total_tokens":510}}`)
	v3rSSE(w, "turn_completion", `{"finish_reason":"stop","task_completion":true,"agent_type":"solo_agent"}`)
	v3rSSE(w, "done", `{"finish_reason":"stop"}`)
}

func v3rInsertTwoModelCatalog(t *testing.T, p *Provider) {
	t.Helper()
	payload := `{"groups":{"ide":{"models":[` +
		`{"config_name":"m1","display_name":"M1","provider_models":["m1"],"functions":["chat_v3"],"max_context":128000},` +
		`{"config_name":"m2","display_name":"M2","provider_models":["m2"],"functions":["chat_v3"],"max_context":128000}` +
		`]}}}`
	if _, err := p.db.Write().ExecContext(context.Background(),
		"INSERT INTO model_catalog_snapshot(scope, payload, fetched_at, account_id) VALUES('ide',?,?,?)",
		payload, time.Now().Unix(), "acct"); err != nil {
		t.Fatalf("insert catalog: %v", err)
	}
}

// v3rDrain 收集流文本与全部事件；遇到非 EOF 的 Next 错误或 EventError 时把 *model.APIError 记录到最后一个返回值。
func v3rDrain(ctx context.Context, stream model.ChatStream) (string, []*model.APIError, []*model.ChatEvent) {
	defer stream.Close()
	var text strings.Builder
	var errs []*model.APIError
	var events []*model.ChatEvent
	for {
		ev, err := stream.Next(ctx)
		if err != nil {
			if err != io.EOF {
				if apiErr, ok := err.(*model.APIError); ok {
					errs = append(errs, apiErr)
				} else {
					errs = append(errs, model.NewAPIError(502, "next_err", err.Error()))
				}
			}
			return text.String(), errs, events
		}
		if ev.Type == model.EventTextDelta {
			text.WriteString(ev.Text)
		}
		if ev.Type == model.EventError && ev.Err != nil {
			errs = append(errs, ev.Err)
		}
		evCopy := ev
		events = append(events, &evCopy)
	}
}

func v3rUserInputBytes(b map[string]any) int {
	raw, _ := json.Marshal(b["user_input"])
	return len(raw)
}

func TestV3RuleMultiModelContinuationSwitch(t *testing.T) {
	if os.Getenv("TRAE_MOUTH_NATIVE_MULTI_MODEL_CONTINUATION") == "" {
		loaded, err := config.Load(t.TempDir())
		if err != nil {
			t.Fatalf("config.Load: %v", err)
		}
		if !loaded.NativeMultiModelContinuation {
			t.Fatal("NativeMultiModelContinuation must default to true in config.Load")
		}
	}

	for _, tc := range []struct {
		name    string
		enabled bool
	}{
		{name: "enabled default cross model resume", enabled: true},
		{name: "disabled cross model full replay", enabled: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var bodies []map[string]any
			var queryHits atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/agent/v3/query_history_state":
					queryHits.Add(1)
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"missing":[]}`)
					return
				case "/api/agent/v3/sync_history_state":
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"message":"ok"}`)
					return
				case upstream.NativeCreatePath:
					body := decodeCapturedNativeBody(t, r)
					mu.Lock()
					bodies = append(bodies, body)
					idx := len(bodies)
					mu.Unlock()
					if idx == 1 {
						v3rWriteNormalReply(w, "task-1", "model-a-answer", "h1-a", "h1-b")
					} else {
						v3rWriteNormalReply(w, fmt.Sprintf("task-%d", idx), "model-b-answer", fmt.Sprintf("h%d-a", idx), fmt.Sprintf("h%d-b", idx))
					}
					return
				}
				w.WriteHeader(http.StatusNotFound)
			}))
			defer server.Close()

			db := newTestDB(t)
			p := newTestProvider(t, &config.Config{
				ModelGateway: server.URL, UsageAPIHost: server.URL, NativeTools: true, NativeV5: false,
				NativeContinuation: true, NativeMultiModelContinuation: tc.enabled,
				NativeRetries: 0, NativeHistoryTTL: config.SecondsPerDay,
			}, db)
			p.billing = nil
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			rec := addTestAccount(t, p, "user-mm-"+t.Name(), time.Now().Unix()+3600)
			v3rInsertTwoModelCatalog(t, p)
			acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}
			convKey := "conv-mm-" + strings.ReplaceAll(tc.name, " ", "-")
			tools := v3rWeatherTool()

			req1 := &model.ChatRequest{RequestID: "req-mm-1", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: tools,
				Messages: []model.Message{v3rTextMsg(model.RoleUser, "initial secret marker")}}
			s1, err := p.OpenChat(ctx, req1, acct)
			if err != nil {
				t.Fatalf("OpenChat turn1: %v", err)
			}
			if text, errs, _ := v3rDrain(ctx, s1); text != "model-a-answer" || len(errs) > 0 {
				t.Fatalf("turn1 got text=%q errs=%v", text, errs)
			}

			req2 := &model.ChatRequest{RequestID: "req-mm-2", ConversationID: convKey, Model: "ide-m2", Stream: true, Tools: tools,
				Messages: []model.Message{
					v3rTextMsg(model.RoleUser, "initial secret marker"),
					v3rTextMsg(model.RoleAssistant, "model-a-answer"),
					v3rTextMsg(model.RoleUser, "second question for model b"),
				}}
			s2, err := p.OpenChat(ctx, req2, acct)
			if err != nil {
				t.Fatalf("OpenChat turn2: %v", err)
			}
			if text, errs, _ := v3rDrain(ctx, s2); text != "model-b-answer" || len(errs) > 0 {
				t.Fatalf("turn2 got text=%q errs=%v", text, errs)
			}

			mu.Lock()
			defer mu.Unlock()
			if len(bodies) != 2 {
				t.Fatalf("create bodies = %d, want 2", len(bodies))
			}
			b1, b2 := bodies[0], bodies[1]
			convID1, _ := b1["conversation_id"].(string)
			if convID1 == "" {
				t.Fatal("turn1 conversation_id empty")
			}
			if queryHits.Load() != 0 {
				t.Fatalf("query_history_state hits = %d, want 0 (no pre-query)", queryHits.Load())
			}

			if tc.enabled {
				if b2["conversation_id"] != convID1 {
					t.Fatalf("enabled: turn2 conversation_id = %v, want %s", b2["conversation_id"], convID1)
				}
				if got := capturedStringList(b2["history_id_list"]); strings.Join(got, ",") != "h1-a,h1-b" {
					t.Fatalf("enabled: history_id_list = %v, want [h1-a h1-b]", got)
				}
				if _, ok := b2["message_origin"]; ok {
					t.Fatalf("enabled: resume must delete message_origin, got %v", b2["message_origin"])
				}
				if b2["config_name"] != "m2" || b2["model_name"] != "m2" {
					t.Fatalf("enabled: expected model B config/model name m2, got config=%v model=%v", b2["config_name"], b2["model_name"])
				}
				prompt := capturedUserText(b2, "user_input", "messages")
				if !strings.Contains(prompt, "second question for model b") || strings.Contains(prompt, "initial secret marker") {
					t.Fatalf("enabled: resume prompt must only carry tail, got %q", prompt)
				}
			} else {
				if b2["conversation_id"] == convID1 {
					t.Fatalf("disabled: cross-model switch must use fresh conversation_id, still %s", convID1)
				}
				if got := capturedStringList(b2["history_id_list"]); len(got) != 0 {
					t.Fatalf("disabled: full replay history_id_list must be empty, got %v", got)
				}
				prompt := capturedUserText(b2, "user_input", "messages")
				if !strings.Contains(prompt, "initial secret marker") || !strings.Contains(prompt, "second question for model b") {
					t.Fatalf("disabled: full replay must carry full history, got %q", prompt)
				}
			}
		})
	}
}

func TestV3RuleNoPreQueryHistoryState(t *testing.T) {
	var mu sync.Mutex
	var bodies []map[string]any
	var queryHits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/agent/v3/query_history_state":
			queryHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"missing":["h1-a"]}`)
			return
		case "/api/agent/v3/sync_history_state":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"message":"ok"}`)
			return
		case upstream.NativeCreatePath:
			body := decodeCapturedNativeBody(t, r)
			mu.Lock()
			bodies = append(bodies, body)
			idx := len(bodies)
			mu.Unlock()
			v3rWriteNormalReply(w, fmt.Sprintf("task-%d", idx), fmt.Sprintf("reply-%d", idx), "h1-a", "h1-b")
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{
		ModelGateway: server.URL, UsageAPIHost: server.URL, NativeTools: true, NativeV5: false,
		NativeContinuation: true, NativeRetries: 0, NativeHistoryTTL: config.SecondsPerDay,
	}, db)
	p.billing = nil
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rec := addTestAccount(t, p, "user-noquery", time.Now().Unix()+3600)
	insertTestCatalog(t, p, "m1")
	acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}
	convKey := "conv-no-prequery"
	tools := v3rWeatherTool()

	s1, err := p.OpenChat(ctx, &model.ChatRequest{RequestID: "req-nq-1", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: tools,
		Messages: []model.Message{v3rTextMsg(model.RoleUser, "q1")}}, acct)
	if err != nil {
		t.Fatalf("OpenChat turn1: %v", err)
	}
	if text, errs, _ := v3rDrain(ctx, s1); text != "reply-1" || len(errs) > 0 {
		t.Fatalf("turn1 text=%q errs=%v", text, errs)
	}

	s2, err := p.OpenChat(ctx, &model.ChatRequest{RequestID: "req-nq-2", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: tools,
		Messages: []model.Message{v3rTextMsg(model.RoleUser, "q1"), v3rTextMsg(model.RoleAssistant, "reply-1"), v3rTextMsg(model.RoleUser, "q2")}}, acct)
	if err != nil {
		t.Fatalf("OpenChat turn2: %v", err)
	}
	if text, errs, _ := v3rDrain(ctx, s2); text != "reply-2" || len(errs) > 0 {
		t.Fatalf("turn2 text=%q errs=%v (mock query returns missing, so any pre-query would have failed resume)", text, errs)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != 2 {
		t.Fatalf("creates = %d, want 2", len(bodies))
	}
	if capturedStringList(bodies[1]["history_id_list"]) == nil || len(capturedStringList(bodies[1]["history_id_list"])) != 2 {
		t.Fatalf("turn2 must be resume with history_id_list, got %v", bodies[1]["history_id_list"])
	}
	if queryHits.Load() != 0 {
		t.Fatalf("query_history_state must not be called before resume, hits=%d", queryHits.Load())
	}
}

func TestV3RuleHistoryMissingFromUpstream(t *testing.T) {
	for _, mode := range []string{"missing_history_event", "error_event_with_bad_status_override"} {
		t.Run(mode, func(t *testing.T) {
			var mu sync.Mutex
			var bodies []map[string]any
			var queryHits atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/agent/v3/query_history_state":
					queryHits.Add(1)
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"missing":[]}`)
					return
				case "/api/agent/v3/sync_history_state":
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"message":"ok"}`)
					return
				case upstream.NativeCreatePath:
					body := decodeCapturedNativeBody(t, r)
					mu.Lock()
					bodies = append(bodies, body)
					idx := len(bodies)
					mu.Unlock()
					w.Header().Set("Content-Type", "text/event-stream")
					if idx == 2 {
						if mode == "missing_history_event" {
							v3rSSE(w, "missing_history", `{"history_ids":["h1-a"]}`)
						} else {
							v3rSSE(w, "error", `{"code":"history_missing","message":"history missing upstream","status":401,"account_fault":true}`)
						}
						return
					}
					v3rWriteNormalReply(w, "task-1", "turn-one-ok", "h1-a", "h1-b")
					return
				}
				w.WriteHeader(http.StatusNotFound)
			}))
			defer server.Close()

			db := newTestDB(t)
			p := newTestProvider(t, &config.Config{
				ModelGateway: server.URL, UsageAPIHost: server.URL, NativeTools: true, NativeV5: false,
				NativeContinuation: true, NativeRetries: 0, NativeHistoryTTL: config.SecondsPerDay,
			}, db)
			p.billing = nil
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			rec := addTestAccount(t, p, "user-hm-rule", time.Now().Unix()+3600)
			insertTestCatalog(t, p, "m1")
			acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}
			convKey := "conv-hm-rule-" + mode
			tools := v3rWeatherTool()

			s1, err := p.OpenChat(ctx, &model.ChatRequest{RequestID: "req-hmr-1", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: tools,
				Messages: []model.Message{v3rTextMsg(model.RoleUser, "hello hm")}}, acct)
			if err != nil {
				t.Fatalf("OpenChat turn1: %v", err)
			}
			if _, errs, _ := v3rDrain(ctx, s1); len(errs) > 0 {
				t.Fatalf("turn1 errs=%v", errs)
			}
			if list, _ := p.nativeSessions.ListMeta(ctx, convKey); len(list) == 0 {
				t.Fatal("turn1 should have saved a bookmark")
			}

			s2, err := p.OpenChat(ctx, &model.ChatRequest{RequestID: "req-hmr-2", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: tools,
				Messages: []model.Message{
					v3rTextMsg(model.RoleUser, "hello hm"), v3rTextMsg(model.RoleAssistant, "turn-one-ok"), v3rTextMsg(model.RoleUser, "followup hm"),
				}}, acct)
			if err != nil {
				t.Fatalf("OpenChat turn2: %v", err)
			}
			_, errs, _ := v3rDrain(ctx, s2)
			if len(errs) != 1 {
				t.Fatalf("expected exactly one error event, got %v", errs)
			}
			gotErr := errs[0]
			if gotErr.Code != "history_missing" || gotErr.Status != http.StatusBadGateway {
				t.Fatalf("error = %+v, want code=history_missing status=502", gotErr)
			}
			if gotErr.AccountFault == nil || *gotErr.AccountFault {
				t.Fatalf("history_missing AccountFault must be false, got %+v", gotErr.AccountFault)
			}
			if list, lerr := p.nativeSessions.ListMeta(ctx, convKey); lerr != nil || len(list) != 0 {
				t.Fatalf("bad bookmark must be cleared after history_missing, list=%v err=%v", list, lerr)
			}
			mu.Lock()
			if len(bodies) != 2 || len(capturedStringList(bodies[1]["history_id_list"])) == 0 {
				t.Fatalf("expected resume attempt only (2 creates, 2nd with history_id_list), got %d", len(bodies))
			}
			mu.Unlock()
			if queryHits.Load() != 0 {
				t.Fatalf("query_history_state pre-query hits = %d, want 0", queryHits.Load())
			}
		})
	}
}

func TestV3RuleUnifiedReplayBudget(t *testing.T) {
	newReplayProvider := func(t *testing.T, minCredits float64) (*Provider, *[]map[string]any, *sync.Mutex, context.Context, *model.AccountRef) {
		t.Helper()
		var mu sync.Mutex
		var bodies []map[string]any
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != upstream.NativeCreatePath {
				if strings.HasSuffix(r.URL.Path, "history_state") {
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"message":"ok"}`)
					return
				}
				w.WriteHeader(http.StatusNotFound)
				return
			}
			body := decodeCapturedNativeBody(t, r)
			// 内部滚动摘要请求（带内部压缩器指令标记）不计入正式重放 bodies；回复极短文本触发无效摘要回退本地折叠。
			if strings.Contains(capturedUserText(body, "user_input", "messages"), "你是网关内部的上下文压缩器") {
				w.Header().Set("Content-Type", "text/event-stream")
				v3rWriteNormalReply(w, "task-sum", "ok", "hs-a", "hs-b")
				return
			}
			mu.Lock()
			bodies = append(bodies, body)
			mu.Unlock()
			w.Header().Set("Content-Type", "text/event-stream")
			v3rWriteNormalReply(w, "task-r", "ok", "hr-a", "hr-b")
		}))
		t.Cleanup(server.Close)

		db := newTestDB(t)
		p := newTestProvider(t, &config.Config{
			ModelGateway: server.URL, UsageAPIHost: server.URL, NativeTools: true, NativeV5: false,
			NativeContinuation: true, NativeRetries: 0, MinAccountCredits: minCredits, NativeHistoryTTL: config.SecondsPerDay,
		}, db)
		p.billing = nil
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		t.Cleanup(cancel)
		cur := addTestAccount(t, p, "user-rp-cur-"+t.Name(), time.Now().Unix()+3600)
		insertTestCatalog(t, p, "m1")
		acct := &model.AccountRef{ID: cur.ID, Provider: "trae", UserID: cur.UserID}
		return p, &bodies, &mu, ctx, acct
	}

	drainUsageFlags := func(t *testing.T, ctx context.Context, stream model.ChatStream) (compacted, gateway, trimmed, partial bool) {
		t.Helper()
		text, errs, events := v3rDrain(ctx, stream)
		if len(errs) > 0 || text != "ok" {
			t.Fatalf("replay stream text=%q errs=%v", text, errs)
		}
		for _, ev := range events {
			if ev.Usage != nil {
				return ev.ContextCompacted, ev.ContextGatewayCompacted, ev.ContextTrimmed, ev.ContextPartial
			}
		}
		t.Fatal("no usage event emitted")
		return false, false, false, false
	}

	t.Run("in budget switch account no special compress and no rebuild suffix double add", func(t *testing.T) {
		p, bodiesPtr, mu, ctx, acct := newReplayProvider(t, 25)
		prev := addTestAccount(t, p, "user-rp-prev", time.Now().Unix()+3600)
		seedSwitchTestBalance(t, p, prev.ID, 10)
		convKey := "conv-rp-inbudget-switch"
		p.router.BindConversation(ctx, convKey, prev.ID)

		var msgs []model.Message
		msgs = append(msgs, v3rTextMsg(model.RoleSystem, "SYS_IN_BUDGET"))
		for i := 0; i < 6; i++ {
			msgs = append(msgs,
				v3rTextMsg(model.RoleUser, fmt.Sprintf("q%d ", i)+strings.Repeat(fmt.Sprintf("U%d", i), 900)),
				v3rTextMsg(model.RoleAssistant, fmt.Sprintf("a%d ", i)+strings.Repeat(fmt.Sprintf("A%d", i), 900)),
			)
		}
		msgs = append(msgs, v3rTextMsg(model.RoleUser, "latest question only"))

		req := &model.ChatRequest{RequestID: "req-rp-ib", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: v3rWeatherTool(), Messages: msgs}
		resolved := &upstream.ResolvedModel{ConfigName: "m1", Channel: "ide"}
		// 直接以 rebuild=true + retryNote 触发 rebuild 全量重放，验证后缀只加一次、且积分换号也不再特殊压缩。
		st, ok := p.openNativeV3ChatWith(ctx, req, acct, "tok", account.DeviceProfile{DeviceID: "dev-rp"}, resolved, nil, true, "\n\nRETRY_NOTE_MARKER")
		if !ok || st == nil {
			t.Fatal("openNativeV3ChatWith rebuild returned not ok")
		}
		compacted, gateway, trimmed, partial := drainUsageFlags(t, ctx, st)

		mu.Lock()
		defer mu.Unlock()
		if len(*bodiesPtr) != 1 {
			t.Fatalf("creates = %d, want 1", len(*bodiesPtr))
		}
		b := (*bodiesPtr)[0]
		prompt := capturedUserText(b, "user_input", "messages")
		if strings.Count(prompt, "RETRY_NOTE_MARKER") != 1 {
			t.Fatalf("retryNote suffix must appear exactly once, got count=%d", strings.Count(prompt, "RETRY_NOTE_MARKER"))
		}
		if strings.Contains(prompt, "已压缩") || strings.Contains(prompt, "[folded") || strings.Contains(prompt, "history truncated") {
			t.Fatalf("in-budget replay must not be compressed or trimmed, markers found")
		}
		if !strings.Contains(prompt, fmt.Sprintf("q0 %s", strings.Repeat("U0", 900))) || !strings.Contains(prompt, "latest question only") {
			t.Fatalf("in-budget replay must include full history verbatim")
		}
		if n := v3rUserInputBytes(b); n > NativeV3ReplayMaxBytes {
			t.Fatalf("user_input bytes = %d > budget %d", n, NativeV3ReplayMaxBytes)
		}
		if compacted || gateway || trimmed || partial {
			t.Fatalf("expected ContextCompacted=false ContextGatewayCompacted=false ContextTrimmed=false ContextPartial=false, got %v/%v/%v/%v", compacted, gateway, trimmed, partial)
		}
	})

	t.Run("over budget tool work loop atomic trim without fold", func(t *testing.T) {
		p, bodiesPtr, mu, ctx, acct := newReplayProvider(t, 0)
		convKey := "conv-rp-workloop"
		var msgs []model.Message
		msgs = append(msgs, v3rTextMsg(model.RoleSystem, "SYS_WORK_LOOP_PROTECTED"))
		for i := 0; i < 24; i++ {
			msgs = append(msgs,
				v3rTextMsg(model.RoleUser, fmt.Sprintf("old-work-u-%02d ", i)+strings.Repeat("u", 7000)),
				v3rTextMsg(model.RoleAssistant, fmt.Sprintf("old-work-a-%02d ", i)+strings.Repeat("a", 7000)),
			)
		}
		msgs = append(msgs,
			v3rTextMsg(model.RoleUser, "current work anchor"),
			model.Message{Role: model.RoleAssistant, ToolCalls: []model.ToolCall{{ID: "call_work_tail", Type: "function", Function: model.ToolFunction{Name: "get_weather", Arguments: `{"city":"sz"}`}}}},
			model.Message{Role: model.RoleTool, ToolCallID: "call_work_tail", Content: []model.ContentPart{{Type: "text", Text: "WORK_TAIL_TOOL_SENTINEL" + strings.Repeat("t", 8000)}}},
		)
		req := &model.ChatRequest{RequestID: "req-rp-wl", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: v3rWeatherTool(), Messages: msgs}
		st, err := p.OpenChat(ctx, req, acct)
		if err != nil {
			t.Fatalf("OpenChat: %v", err)
		}
		compacted, gateway, trimmed, partial := drainUsageFlags(t, ctx, st)

		mu.Lock()
		defer mu.Unlock()
		if len(*bodiesPtr) != 1 {
			t.Fatalf("creates = %d, want 1", len(*bodiesPtr))
		}
		b := (*bodiesPtr)[0]
		prompt := capturedUserText(b, "user_input", "messages")
		if strings.Contains(prompt, "[folded") {
			t.Fatal("tool work loop must NOT fold messages into [folded ...]")
		}
		if !strings.Contains(prompt, "history truncated") {
			t.Fatal("over-budget work loop must omit middle atomic groups with history truncated marker")
		}
		for _, want := range []string{"SYS_WORK_LOOP_PROTECTED", "current work anchor", "WORK_TAIL_TOOL_SENTINEL"} {
			if !strings.Contains(prompt, want) {
				t.Fatalf("prompt missing %q", want)
			}
		}
		if !partial {
			t.Fatal("ContextPartial must be true when replay trimmed")
		}
		if !trimmed {
			t.Fatal("ContextTrimmed must be true when replay trimmed")
		}
		if compacted || gateway {
			t.Fatalf("atomic trim must not mark compaction, got compacted=%v gateway=%v", compacted, gateway)
		}
		if n := v3rUserInputBytes(b); n > NativeV3ReplayMaxBytes {
			t.Fatalf("user_input JSON bytes = %d > %d", n, NativeV3ReplayMaxBytes)
		}
	})

	t.Run("over budget user tail safe fold keeps tool pairing", func(t *testing.T) {
		p, bodiesPtr, mu, ctx, acct := newReplayProvider(t, 0)
		convKey := "conv-rp-usertail"
		var msgs []model.Message
		msgs = append(msgs, v3rTextMsg(model.RoleSystem, "SYS_USER_TURN"))
		for i := 0; i < 12; i++ {
			callID := fmt.Sprintf("call_old_%d", i)
			msgs = append(msgs,
				model.Message{Role: model.RoleAssistant, ToolCalls: []model.ToolCall{{ID: callID, Type: "function", Function: model.ToolFunction{Name: "get_weather", Arguments: `{"city":"bj"}`}}}},
				model.Message{Role: model.RoleTool, ToolCallID: callID, Content: []model.ContentPart{{Type: "text", Text: fmt.Sprintf("HEAD_MARK_%d ", i) + strings.Repeat("x", 40000)}}},
			)
		}
		msgs = append(msgs,
			v3rTextMsg(model.RoleUser, "recent followup question"),
			v3rTextMsg(model.RoleUser, "final user anchor question"),
		)
		req := &model.ChatRequest{RequestID: "req-rp-ut", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: v3rWeatherTool(), Messages: msgs}
		st, err := p.OpenChat(ctx, req, acct)
		if err != nil {
			t.Fatalf("OpenChat: %v", err)
		}
		compacted, gateway, _, _ := drainUsageFlags(t, ctx, st)

		mu.Lock()
		defer mu.Unlock()
		b := (*bodiesPtr)[0]
		prompt := capturedUserText(b, "user_input", "messages")
		if !strings.Contains(prompt, "[folded") {
			t.Fatal("user turn over-budget old tool outputs must be folded with [folded ...] marker")
		}
		if strings.Count(prompt, "[assistant tool calls]") != 12 || strings.Count(prompt, "[tool result for call_old_") != 12 {
			t.Fatalf("ToolCalls pairing must be preserved after safe fold: assistant_calls=%d tool_results=%d",
				strings.Count(prompt, "[assistant tool calls]"), strings.Count(prompt, "[tool result for call_old_"))
		}
		if !strings.Contains(prompt, "final user anchor question") {
			t.Fatal("tail user message must be kept verbatim")
		}
		if !compacted {
			t.Fatal("ContextCompacted must be true when local safe fold happened")
		}
		if !gateway {
			t.Fatal("ContextGatewayCompacted must be true when local safe fold happened")
		}
		if n := v3rUserInputBytes(b); n > NativeV3ReplayMaxBytes {
			t.Fatalf("user_input JSON bytes = %d > %d", n, NativeV3ReplayMaxBytes)
		}
	})
}

func TestV3RuleFollowupTwoStepSameConversation(t *testing.T) {
	var mu sync.Mutex
	var creates, commits []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/agent/v3/sync_history_state":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"message":"ok"}`)
			return
		case "/api/agent/v3/query_history_state":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"missing":[]}`)
			return
		case upstream.NativeCommitPath:
			body := decodeCapturedNativeBody(t, r)
			mu.Lock()
			commits = append(commits, body)
			mu.Unlock()
			w.Header().Set("Content-Type", "text/event-stream")
			v3rRootHistory(w, "h-step1-1")
			v3rRootHistory(w, "h-step1-2")
			v3rSSE(w, "text_delta", `{"delta":"STEP1_SUMMARY_SHOULD_BE_HIDDEN"}`)
			v3rSSE(w, "turn_completion", `{"finish_reason":"stop","task_completion":true,"agent_type":"solo_agent"}`)
			v3rSSE(w, "done", `{}`)
			return
		case upstream.NativeCreatePath:
			body := decodeCapturedNativeBody(t, r)
			mu.Lock()
			creates = append(creates, body)
			idx := len(creates)
			mu.Unlock()
			if idx == 1 {
				w.Header().Set("Content-Type", "text/event-stream")
				v3rSSE(w, "task_created", `{"task_id":"task-1","agent_run_id":"run-1"}`)
				v3rRootHistory(w, "h1-init")
				v3rSSE(w, "tool_call", `{"toolcall_id":"call_w1","tool_name":"get_weather","arguments":"{\"city\":\"Beijing\"}","agent_type":"solo_agent","agent_id":"solo_agent","agent_run_id":"run-1"}`)
				v3rSSE(w, "turn_completion", `{"finish_reason":"tool_calls","task_completion":false,"agent_type":"solo_agent"}`)
				return
			}
			// 第二次 create 即 Step 2 插话 resume。
			w.Header().Set("Content-Type", "text/event-stream")
			v3rSSE(w, "task_created", `{"task_id":"task-2","agent_run_id":"run-1"}`)
			v3rRootHistory(w, "h-step2-1")
			v3rRootHistory(w, "h-step2-2")
			v3rSSE(w, "text_delta", `{"delta":"STEP2_FINAL_ANSWER"}`)
			v3rSSE(w, "turn_completion", `{"finish_reason":"stop","task_completion":true,"agent_type":"solo_agent"}`)
			v3rSSE(w, "done", `{}`)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{
		ModelGateway: server.URL, UsageAPIHost: server.URL, NativeTools: true, NativeV5: false,
		NativeContinuation: true, NativeRetries: 0, NativeHistoryTTL: config.SecondsPerDay,
	}, db)
	p.billing = nil
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	rec := addTestAccount(t, p, "user-ts-main", time.Now().Unix()+3600)
	insertTestCatalog(t, p, "m1")
	acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}
	convKey := "conv-two-step-main"
	tools := v3rWeatherTool()

	s1, err := p.OpenChat(ctx, &model.ChatRequest{RequestID: "req-ts-1", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: tools,
		Messages: []model.Message{v3rTextMsg(model.RoleUser, "weather initial question")}}, acct)
	if err != nil {
		t.Fatalf("OpenChat turn1: %v", err)
	}
	if _, errs, _ := v3rDrain(ctx, s1); len(errs) > 0 {
		t.Fatalf("turn1 errs: %v", errs)
	}

	mu.Lock()
	convID, _ := creates[0]["conversation_id"].(string)
	mu.Unlock()
	if convID == "" {
		t.Fatal("turn1 conversation_id empty")
	}
	pendingList, err := p.nativeSessions.List(ctx, convKey)
	if err != nil || len(pendingList) == 0 || len(pendingList[0].Pending) == 0 {
		t.Fatalf("turn1 should persist pending bookmark, list=%v err=%v", pendingList, err)
	}
	oldChainSig := pendingList[0].ChainSig
	if !strings.HasPrefix(oldChainSig, "pp1:") {
		t.Fatalf("expected prefix-baseline chain sig pp1:..., got %q", oldChainSig)
	}

	req2 := &model.ChatRequest{
		RequestID: "req-ts-2", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: tools,
		Messages: []model.Message{
			v3rTextMsg(model.RoleUser, "weather initial question"),
			{Role: model.RoleAssistant, ToolCalls: []model.ToolCall{{ID: "call_w1", Type: "function", Function: model.ToolFunction{Name: "get_weather", Arguments: `{"city":"Beijing"}`}}}},
			{Role: model.RoleTool, ToolCallID: "call_w1", Name: "get_weather", Content: []model.ContentPart{{Type: "text", Text: "TOOL_OUT=banana-771"}}},
			v3rTextMsg(model.RoleUser, "顺便告诉我插话暗号 pineapple-992"),
		},
	}
	s2, err := p.OpenChat(ctx, req2, acct)
	if err != nil {
		t.Fatalf("OpenChat turn2: %v", err)
	}
	text, errs, _ := v3rDrain(ctx, s2)
	if len(errs) > 0 {
		t.Fatalf("turn2 error events: %v", errs)
	}
	if text != "STEP2_FINAL_ANSWER" {
		t.Fatalf("client text = %q, want only Step 2 reply (no STEP1 summary leak)", text)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(commits) != 1 {
		t.Fatalf("Step 1 commits = %d, want exactly 1", len(commits))
	}
	if len(creates) != 2 {
		t.Fatalf("create requests total = %d, want 2 (turn1 create + Step 2 resume; no full replay create)", len(creates))
	}
	c1 := commits[0]
	if c1["conversation_id"] != convID || c1["task_id"] != "task-1" {
		t.Fatalf("Step 1 commit must target original conversation/task, got conv=%v task=%v", c1["conversation_id"], c1["task_id"])
	}
	results, _ := c1["toolcall_results"].([]any)
	if len(results) != 1 {
		t.Fatalf("Step 1 commit toolcall_results = %v, want 1 entry", results)
	}
	r0, _ := results[0].(map[string]any)
	if r0["toolcall_id"] != "call_w1" || !strings.Contains(strValue(r0["toolcall_resp"]), "banana-771") {
		t.Fatalf("Step 1 must commit real client tool result banana-771, got %v", r0)
	}

	b2 := creates[1]
	if b2["conversation_id"] != convID {
		t.Fatalf("Step 2 must resume SAME upstream conversation_id %s, got %v", convID, b2["conversation_id"])
	}
	hist2 := capturedStringList(b2["history_id_list"])
	if len(hist2) < 3 || !strings.Contains(strings.Join(hist2, ","), "h-step1-1") || !strings.Contains(strings.Join(hist2, ","), "h-step1-2") {
		t.Fatalf("Step 2 history_id_list must include Step 1 new history ids, got %v", hist2)
	}
	if _, ok := b2["message_origin"]; ok {
		t.Fatal("Step 2 resume must omit message_origin")
	}
	if b2["session_id"] == creates[0]["session_id"] {
		t.Fatal("Step 2 must use a fresh session_id")
	}
	p2 := capturedUserText(b2, "user_input", "messages")
	if !strings.Contains(p2, "pineapple-992") {
		t.Fatalf("Step 2 prompt must contain followup text pineapple-992, got %q", p2)
	}
	if strings.Contains(p2, "banana-771") {
		t.Fatalf("Step 2 prompt must NOT re-send committed tool result banana-771, got %q", p2)
	}
	if strings.Contains(p2, "weather initial question") {
		t.Fatalf("Step 2 must be resume (not full history replay), got %q", p2)
	}

	// 验证书签：落库在真实 convKey 下，Pending 清空，ContSig/ChainSig 用 Step 2 回复和完整 req2.Messages 计算。
	rows, lerr := p.nativeSessions.List(ctx, convKey)
	if lerr != nil {
		t.Fatalf("list sessions: %v", lerr)
	}
	var saved *upstream.NativeSession
	for _, row := range rows {
		if row.ConversationID == convID {
			saved = row
			break
		}
	}
	if saved == nil {
		t.Fatalf("bookmark for %s missing after Step 2; rows=%d", convID, len(rows))
	}
	if len(saved.Pending) != 0 {
		t.Fatalf("saved Pending must be empty, got %v", saved.Pending)
	}
	wantCont := assistantTextSig("STEP2_FINAL_ANSWER")
	if saved.ContSig != wantCont {
		t.Fatalf("ContSig = %q, want assistantTextSig(step2 reply) = %q", saved.ContSig, wantCont)
	}
	wantChain := historyChainSigWithReply(req2.Messages, "STEP2_FINAL_ANSWER")
	if saved.ChainSig != wantChain {
		t.Fatalf("ChainSig mismatch: got %q want %q", saved.ChainSig, wantChain)
	}

	var tmpCount int
	if err := p.db.Read().QueryRowContext(ctx, "SELECT COUNT(*) FROM native_sessions WHERE conversation_key LIKE 'internal-step1:%'").Scan(&tmpCount); err != nil {
		t.Fatalf("count temp bookmarks: %v", err)
	}
	if tmpCount != 0 {
		t.Fatalf("temporary step1 bookmarks must be cleaned up, found %d rows", tmpCount)
	}
}

func TestV3RuleFollowupTwoStepStep1NewClientPendingFallsBack(t *testing.T) {
	var mu sync.Mutex
	var creates, commits []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/agent/v3/sync_history_state":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"message":"ok"}`)
			return
		case upstream.NativeCommitPath:
			body := decodeCapturedNativeBody(t, r)
			mu.Lock()
			commits = append(commits, body)
			mu.Unlock()
			// Step 1 回灌后模型又发起了新的客户端工具调用 call_w2（不能伪造结果，也不能带悬空工具 resume）。
			w.Header().Set("Content-Type", "text/event-stream")
			v3rRootHistory(w, "h-step1-np")
			v3rSSE(w, "tool_call", `{"toolcall_id":"call_w2","tool_name":"get_weather","arguments":"{\"city\":\"Shanghai\"}","agent_type":"solo_agent","agent_id":"solo_agent"}`)
			v3rSSE(w, "text_delta", `{"delta":"STEP1_INTERMEDIATE_TEXT_HIDDEN"}`)
			v3rSSE(w, "turn_completion", `{"finish_reason":"tool_calls","task_completion":false,"agent_type":"solo_agent"}`)
			return
		case upstream.NativeCreatePath:
			body := decodeCapturedNativeBody(t, r)
			mu.Lock()
			creates = append(creates, body)
			idx := len(creates)
			mu.Unlock()
			if idx == 1 {
				w.Header().Set("Content-Type", "text/event-stream")
				v3rSSE(w, "task_created", `{"task_id":"task-1","agent_run_id":"run-1"}`)
				v3rRootHistory(w, "h1-init")
				v3rSSE(w, "tool_call", `{"toolcall_id":"call_w1","tool_name":"get_weather","arguments":"{\"city\":\"Beijing\"}","agent_type":"solo_agent","agent_id":"solo_agent"}`)
				v3rSSE(w, "turn_completion", `{"finish_reason":"tool_calls","task_completion":false,"agent_type":"solo_agent"}`)
				return
			}
			v3rWriteNormalReply(w, "task-fb", "FALLBACK_REPLAY_OK", "h-fb-1", "h-fb-2")
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{
		ModelGateway: server.URL, UsageAPIHost: server.URL, NativeTools: true, NativeV5: false,
		NativeContinuation: true, NativeRetries: 0, NativeHistoryTTL: config.SecondsPerDay,
	}, db)
	p.billing = nil
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	rec := addTestAccount(t, p, "user-ts-fb", time.Now().Unix()+3600)
	insertTestCatalog(t, p, "m1")
	acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}
	convKey := "conv-two-step-fb"
	tools := v3rWeatherTool()

	s1, err := p.OpenChat(ctx, &model.ChatRequest{RequestID: "req-tsf-1", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: tools,
		Messages: []model.Message{v3rTextMsg(model.RoleUser, "weather initial question")}}, acct)
	if err != nil {
		t.Fatalf("OpenChat turn1: %v", err)
	}
	v3rDrain(ctx, s1)
	mu.Lock()
	convID := creates[0]["conversation_id"].(string)
	mu.Unlock()

	req2 := &model.ChatRequest{
		RequestID: "req-tsf-2", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: tools,
		Messages: []model.Message{
			v3rTextMsg(model.RoleUser, "weather initial question"),
			{Role: model.RoleAssistant, ToolCalls: []model.ToolCall{{ID: "call_w1", Type: "function", Function: model.ToolFunction{Name: "get_weather", Arguments: `{"city":"Beijing"}`}}}},
			{Role: model.RoleTool, ToolCallID: "call_w1", Name: "get_weather", Content: []model.ContentPart{{Type: "text", Text: "TOOL_OUT=banana-771"}}},
			v3rTextMsg(model.RoleUser, "插话 pineapple-992"),
		},
	}
	s2, err := p.OpenChat(ctx, req2, acct)
	if err != nil {
		t.Fatalf("OpenChat turn2: %v", err)
	}
	text, errs, _ := v3rDrain(ctx, s2)
	if len(errs) > 0 || text != "FALLBACK_REPLAY_OK" {
		t.Fatalf("expected clean full replay fallback reply, got text=%q errs=%v", text, errs)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(commits) != 1 {
		t.Fatalf("commits = %d, want 1 (must not commit fake result for new client tool)", len(commits))
	}
	if len(creates) != 2 {
		t.Fatalf("total creates = %d, want 2 (turn1 + fallback full replay, no Step 2 resume on pending)", len(creates))
	}
	fbBody := creates[1]
	if fbBody["conversation_id"] == convID {
		t.Fatal("fallback after new client pending must use a fresh upstream conversation, not resume old pending task")
	}
	if len(capturedStringList(fbBody["history_id_list"])) != 0 {
		t.Fatal("fallback full replay must not carry history_id_list")
	}
	prompt := capturedUserText(fbBody, "user_input", "messages")
	if !strings.Contains(prompt, "banana-771") || !strings.Contains(prompt, "pineapple-992") {
		t.Fatalf("fallback full replay prompt must carry real tool result and followup text, got %q", prompt)
	}
	if strings.Contains(text, "STEP1_INTERMEDIATE_TEXT_HIDDEN") {
		t.Fatal("Step 1 summary leaked to client")
	}
}

func TestV3RuleFollowupTwoStepStep1HistoryMissing(t *testing.T) {
	var mu sync.Mutex
	var createCount, commitCount atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/agent/v3/sync_history_state":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"message":"ok"}`)
			return
		case upstream.NativeCommitPath:
			_ = decodeCapturedNativeBody(t, r)
			commitCount.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			v3rSSE(w, "missing_history", `{"history_ids":["h1-init"]}`)
			return
		case upstream.NativeCreatePath:
			body := decodeCapturedNativeBody(t, r)
			mu.Lock()
			createCount.Add(1)
			n := createCount.Load()
			mu.Unlock()
			if n == 1 {
				w.Header().Set("Content-Type", "text/event-stream")
				v3rSSE(w, "task_created", `{"task_id":"task-1","agent_run_id":"run-1"}`)
				v3rRootHistory(w, "h1-init")
				v3rSSE(w, "tool_call", `{"toolcall_id":"call_w1","tool_name":"get_weather","arguments":"{}","agent_type":"solo_agent","agent_id":"solo_agent"}`)
				v3rSSE(w, "turn_completion", `{"finish_reason":"tool_calls","task_completion":false,"agent_type":"solo_agent"}`)
				return
			}
			_ = body
			v3rWriteNormalReply(w, "task-unexpected", "SHOULD_NOT_REACH_STEP2", "hx", "hy")
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{
		ModelGateway: server.URL, UsageAPIHost: server.URL, NativeTools: true, NativeV5: false,
		NativeContinuation: true, NativeRetries: 0, NativeHistoryTTL: config.SecondsPerDay,
	}, db)
	p.billing = nil
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	rec := addTestAccount(t, p, "user-ts-hm", time.Now().Unix()+3600)
	insertTestCatalog(t, p, "m1")
	acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}
	convKey := "conv-two-step-hm"
	tools := v3rWeatherTool()

	s1, err := p.OpenChat(ctx, &model.ChatRequest{RequestID: "req-tsh-1", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: tools,
		Messages: []model.Message{v3rTextMsg(model.RoleUser, "q")}}, acct)
	if err != nil {
		t.Fatalf("OpenChat turn1: %v", err)
	}
	v3rDrain(ctx, s1)
	list, _ := p.nativeSessions.List(ctx, convKey)
	if len(list) == 0 {
		t.Fatal("expected pending bookmark after turn1")
	}
	convID := list[0].ConversationID

	req2 := &model.ChatRequest{
		RequestID: "req-tsh-2", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: tools,
		Messages: []model.Message{
			v3rTextMsg(model.RoleUser, "q"),
			{Role: model.RoleAssistant, ToolCalls: []model.ToolCall{{ID: "call_w1", Type: "function", Function: model.ToolFunction{Name: "get_weather", Arguments: `{}`}}}},
			{Role: model.RoleTool, ToolCallID: "call_w1", Content: []model.ContentPart{{Type: "text", Text: "banana-771"}}},
			v3rTextMsg(model.RoleUser, "pineapple-992 followup"),
		},
	}
	s2, err := p.OpenChat(ctx, req2, acct)
	if err != nil {
		t.Fatalf("OpenChat turn2: %v", err)
	}
	_, errs, _ := v3rDrain(ctx, s2)
	if len(errs) != 1 || errs[0].Code != "history_missing" || errs[0].Status != http.StatusBadGateway {
		t.Fatalf("want single history_missing 502 error from step1, got %v", errs)
	}
	if errs[0].AccountFault == nil || *errs[0].AccountFault {
		t.Fatalf("history_missing AccountFault must be false, got %+v", errs[0].AccountFault)
	}
	if commitCount.Load() != 1 {
		t.Fatalf("commit count = %d, want 1", commitCount.Load())
	}
	if createCount.Load() != 1 {
		t.Fatalf("create count = %d, want 1 (must NOT run Step 2 or same-account replay on history_missing)", createCount.Load())
	}
	// 真实坏书签被清掉（网关将换号重放）。
	for _, row := range mustListSessions(t, ctx, p, convKey) {
		if row.ConversationID == convID {
			t.Fatalf("bad bookmark %s must be cleared after Step 1 history_missing", convID)
		}
	}
}

func mustListSessions(t *testing.T, ctx context.Context, p *Provider, key string) []*upstream.NativeSession {
	t.Helper()
	list, err := p.nativeSessions.List(ctx, key)
	if err != nil {
		t.Fatalf("list sessions: %v", err)
	}
	return list
}

func TestV3RuleCancelOrIncompleteKeepsGoodBookmark(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode string
	}{
		{name: "incomplete eof keeps bookmark", mode: "eof"},
		{name: "client cancel mid resume keeps bookmark", mode: "cancel"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var bodies []map[string]any
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/agent/v3/sync_history_state":
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"message":"ok"}`)
					return
				case "/api/agent/v3/query_history_state":
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"missing":[]}`)
					return
				case upstream.NativeCreatePath:
					body := decodeCapturedNativeBody(t, r)
					mu.Lock()
					bodies = append(bodies, body)
					idx := len(bodies)
					mu.Unlock()
					w.Header().Set("Content-Type", "text/event-stream")
					if idx == 2 {
						// 第 2 轮（resume）中途断流 / 客户端取消。
						v3rRootHistory(w, "h2-partial-a")
						v3rSSE(w, "text_delta", `{"delta":"partial-half-answer"}`)
						if f, ok := w.(http.Flusher); ok {
							f.Flush()
						}
						if tc.mode == "cancel" {
							select {
							case <-r.Context().Done():
							case <-time.After(3 * time.Second):
							}
						}
						// 不发 done / turn_completion，直接结束或断开。
						return
					}
					v3rWriteNormalReply(w, fmt.Sprintf("task-keep-%d", idx), "complete-answer-1", "hk-1", "hk-2")
					return
				}
				w.WriteHeader(http.StatusNotFound)
			}))
			defer server.Close()

			db := newTestDB(t)
			p := newTestProvider(t, &config.Config{
				ModelGateway: server.URL, UsageAPIHost: server.URL, NativeTools: true, NativeV5: false,
				NativeContinuation: true, NativeRetries: 0, NativeHistoryTTL: config.SecondsPerDay,
			}, db)
			p.billing = nil
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			rec := addTestAccount(t, p, "user-keep-"+tc.mode, time.Now().Unix()+3600)
			insertTestCatalog(t, p, "m1")
			acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}
			convKey := "conv-keep-bookmark-" + tc.mode
			tools := v3rWeatherTool()

			s1, err := p.OpenChat(ctx, &model.ChatRequest{RequestID: "req-kp-1", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: tools,
				Messages: []model.Message{v3rTextMsg(model.RoleUser, "q1")}}, acct)
			if err != nil {
				t.Fatalf("OpenChat turn1: %v", err)
			}
			if text, errs, _ := v3rDrain(ctx, s1); text != "complete-answer-1" || len(errs) > 0 {
				t.Fatalf("turn1 text=%q errs=%v", text, errs)
			}
			mu.Lock()
			convID, _ := bodies[0]["conversation_id"].(string)
			mu.Unlock()
			savedBefore := findSessionByConvID(t, ctx, p, convKey, convID)
			if savedBefore == nil || savedBefore.ContSig == "" || savedBefore.ChainSig == "" {
				t.Fatalf("turn1 must save a complete resumable bookmark, got %+v", savedBefore)
			}

			req2 := &model.ChatRequest{RequestID: "req-kp-2", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: tools,
				Messages: []model.Message{
					v3rTextMsg(model.RoleUser, "q1"), v3rTextMsg(model.RoleAssistant, "complete-answer-1"), v3rTextMsg(model.RoleUser, "q2"),
				}}
			if tc.mode == "cancel" {
				ctx2, cancel2 := context.WithCancel(context.Background())
				s2, err := p.OpenChat(ctx2, req2, acct)
				if err != nil {
					cancel2()
					t.Fatalf("OpenChat turn2: %v", err)
				}
				gotFirstDelta := false
				for {
					ev, nerr := s2.Next(ctx2)
					if nerr != nil {
						break
					}
					if ev.Type == model.EventTextDelta && strings.Contains(ev.Text, "partial-half-answer") {
						gotFirstDelta = true
						cancel2()
					}
				}
				_ = s2.Close()
				if !gotFirstDelta {
					t.Fatal("turn2 should have received partial text delta before client cancel")
				}
				cancel2()
				// 给流内 goroutine 的收尾分支留出执行时间（其 saveCtx 用 background）。
				time.Sleep(100 * time.Millisecond)
			} else {
				s2, err := p.OpenChat(ctx, req2, acct)
				if err != nil {
					t.Fatalf("OpenChat turn2: %v", err)
				}
				v3rDrain(ctx, s2) // 忽略预期的半截文本/stream_incomplete 错误
			}

			savedAfter := findSessionByConvID(t, ctx, p, convKey, convID)
			if savedAfter == nil {
				t.Fatal("bookmark must NOT be deleted on non-commit cancel/incomplete turn")
			}
			if savedAfter.ContSig != savedBefore.ContSig || savedAfter.ChainSig != savedBefore.ChainSig {
				t.Fatalf("bookmark ContSig/ChainSig overwritten by incomplete turn: before=(%s,%s) after=(%s,%s)",
					savedBefore.ContSig, savedBefore.ChainSig, savedAfter.ContSig, savedAfter.ChainSig)
			}

			// 下一轮带干净历史（对齐 turn1 回复）仍能继续 resume 同一个 conversation_id。
			req3 := &model.ChatRequest{RequestID: "req-kp-3", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: tools,
				Messages: []model.Message{
					v3rTextMsg(model.RoleUser, "q1"), v3rTextMsg(model.RoleAssistant, "complete-answer-1"), v3rTextMsg(model.RoleUser, "q3 clean"),
				}}
			s3, err := p.OpenChat(ctx, req3, acct)
			if err != nil {
				t.Fatalf("OpenChat turn3: %v", err)
			}
			if text, errs, _ := v3rDrain(ctx, s3); len(errs) > 0 {
				t.Fatalf("turn3 unexpected errors: %v (text=%q)", errs, text)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(bodies) != 3 {
				t.Fatalf("creates = %d, want 3", len(bodies))
			}
			b3 := bodies[2]
			if b3["conversation_id"] != convID {
				t.Fatalf("turn3 should resume original conversation_id %s, got %v", convID, b3["conversation_id"])
			}
			if got := capturedStringList(b3["history_id_list"]); strings.Join(got, ",") != "hk-1,hk-2" {
				t.Fatalf("turn3 history_id_list = %v, want [hk-1 hk-2]", got)
			}
		})
	}
}

func findSessionByConvID(t *testing.T, ctx context.Context, p *Provider, convKey, convID string) *upstream.NativeSession {
	t.Helper()
	for _, row := range mustListSessions(t, ctx, p, convKey) {
		if row.ConversationID == convID {
			return row
		}
	}
	return nil
}
