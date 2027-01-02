package trae

import (
	"context"
	"encoding/json"
	"fmt"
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

func TestFitResumePromptToBudget(t *testing.T) {
	budget := 64 * 1024
	buildWith := func(text string) string { return text + "\n[rules]" }
	measure := func(text string) int {
		raw, _ := json.Marshal(map[string]any{"text_content": text})
		return len(raw)
	}

	small := "short question"
	got, clipped := fitResumePromptToBudget(small, budget, buildWith, measure)
	if clipped || got != small {
		t.Fatalf("under budget must stay untouched, got clipped=%v len=%d", clipped, len(got))
	}

	big := strings.Repeat("<>&\"", 40_000) + "TAIL-END-ANCHOR"
	got, clipped = fitResumePromptToBudget(big, budget, buildWith, measure)
	if !clipped {
		t.Fatal("over budget must report clipped=true")
	}
	if gotBytes := measure(buildWith(got)); gotBytes > budget {
		t.Fatalf("clipped prompt field JSON = %d, exceeds budget %d", gotBytes, budget)
	}
	if !strings.HasSuffix(got, "TAIL-END-ANCHOR") {
		t.Fatal("clipped prompt must preserve tail anchor")
	}
	if !strings.Contains(got, resumePromptClipMarker) {
		t.Fatal("clipped prompt must contain in-place marker")
	}
}

func TestV3ResumeAppliesByteBudget(t *testing.T) {
	var mu sync.Mutex
	var bodies []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/agent/v3/query_history_state":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"missing":[]}`))
			return
		case "/api/agent/v3/sync_history_state":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"code":null,"message":"ok"}`))
			return
		case upstream.NativeCreatePath:
			body := decodeCapturedNativeBody(t, r)
			mu.Lock()
			bodies = append(bodies, body)
			idx := len(bodies)
			mu.Unlock()
			reply := "V3_ANSWER_ONE"
			if idx == 2 {
				reply = "V3_ANSWER_TWO"
			} else if idx > 2 {
				reply = fmt.Sprintf("V3_ANSWER_%d", idx)
			}
			v3rWriteNormalReply(w, fmt.Sprintf("task-%d", idx), reply, fmt.Sprintf("h%d-a", idx), fmt.Sprintf("h%d-b", idx))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{
		ModelGateway: server.URL, UsageAPIHost: server.URL, NativeTools: true, NativeV5: false,
		NativeContinuation: true, NativeMultiModelContinuation: true, NativeRetries: 0, NativeHistoryTTL: config.SecondsPerDay,
	}, db)
	p.billing = nil
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	rec := addTestAccount(t, p, "user-v3-rbud-"+t.Name(), time.Now().Unix()+3600)
	v3rInsertTwoModelCatalog(t, p)
	acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}
	tools := v5TestTool()
	convKey := "conv-v3-rbud"

	req1 := &model.ChatRequest{RequestID: "v3rb-1", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: tools,
		Messages: []model.Message{v3rTextMsg(model.RoleUser, "first-q")}}
	s1, err := p.OpenChat(ctx, req1, acct)
	if err != nil {
		t.Fatalf("turn1 OpenChat: %v", err)
	}
	if got, errs, _ := v3rDrain(ctx, s1); len(errs) > 0 || !strings.Contains(got, "V3_ANSWER_ONE") {
		t.Fatalf("turn1 drain text=%q errs=%+v", got, errs)
	}

	hugeTail := "HEAD_BIG_START " + strings.Repeat("<>&\"", 60_000) + " TAIL_SENTINEL_KEEP"
	req2 := &model.ChatRequest{RequestID: "v3rb-2", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: tools,
		Messages: []model.Message{
			v3rTextMsg(model.RoleUser, "first-q"),
			v3rTextMsg(model.RoleAssistant, "V3_ANSWER_ONE"),
			v3rTextMsg(model.RoleUser, hugeTail),
		}}
	s2, err := p.OpenChat(ctx, req2, acct)
	if err != nil {
		t.Fatalf("turn2 OpenChat: %v", err)
	}
	if got, errs, _ := v3rDrain(ctx, s2); len(errs) > 0 || !strings.Contains(got, "V3_ANSWER_TWO") {
		t.Fatalf("turn2 resume should succeed without upstream wall error, text=%q errs=%+v", got, errs)
	}
	mu.Lock()
	if len(bodies) != 2 {
		mu.Unlock()
		t.Fatalf("expected 2 upstream creates (resume must not retry full replay), got %d", len(bodies))
	}
	b2 := bodies[1]
	mu.Unlock()
	if got := capturedStringList(b2["history_id_list"]); len(got) == 0 {
		t.Fatalf("turn2 must still use server continuation (history_id_list non-empty), got %v", got)
	}
	if gotBytes := v3rUserInputBytes(b2); gotBytes > NativeV3ReplayMaxBytes {
		t.Fatalf("V3 resume user_input JSON = %d, exceeds budget %d", gotBytes, NativeV3ReplayMaxBytes)
	}
	prompt2 := capturedUserText(b2, "user_input", "messages")
	if !strings.Contains(prompt2, "TAIL_SENTINEL_KEEP") || !strings.Contains(prompt2, resumePromptClipMarker) {
		t.Fatalf("clipped resume tail must keep tail sentinel and marker")
	}

	req3 := &model.ChatRequest{RequestID: "v3rb-3", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: tools,
		Messages: append(append([]model.Message{}, req2.Messages...),
			v3rTextMsg(model.RoleAssistant, "V3_ANSWER_TWO"), v3rTextMsg(model.RoleUser, "small-followup-ok"))}
	s3, err := p.OpenChat(ctx, req3, acct)
	if err != nil {
		t.Fatalf("turn3 OpenChat: %v", err)
	}
	_, _, _ = v3rDrain(ctx, s3)
	mu.Lock()
	if len(bodies) != 3 {
		mu.Unlock()
		t.Fatalf("expected turn3 to resume without retry, bodies=%d", len(bodies))
	}
	b3 := bodies[2]
	mu.Unlock()
	prompt3 := capturedUserText(b3, "user_input", "messages")
	if strings.Contains(prompt3, resumePromptClipMarker) || !strings.Contains(prompt3, "small-followup-ok") {
		t.Fatalf("small resume tail must not be clipped: %q", prompt3)
	}
}

func TestV5ResumeAppliesByteBudget(t *testing.T) {
	for _, tc := range []struct {
		name      string
		model2    string
		cross     bool
		smallTail bool
	}{
		{name: "same model big tail", model2: "ide-m1"},
		{name: "cross model big tail", model2: "ide-m2", cross: true},
		{name: "same model small tail untouched", model2: "ide-m1", smallTail: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var bodies []map[string]any
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/agent/v5/generate" {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				body := decodeCapturedNativeBody(t, r)
				mu.Lock()
				bodies = append(bodies, body)
				idx := len(bodies)
				mu.Unlock()
				if idx == 1 {
					v5rWriteCompletedText(w, "ctx-A", "V5_REPLY_ONE", "hA1", "hA2")
					return
				}
				ctxID := "ctx-A"
				if tc.cross {
					ctxID = "ctx-B"
				}
				v5rWriteCompletedText(w, ctxID, "V5_REPLY_TWO", fmt.Sprintf("hX%d-a", idx), fmt.Sprintf("hX%d-b", idx))
			}))
			defer server.Close()

			db := newTestDB(t)
			p := newTestProvider(t, &config.Config{
				ModelGateway: server.URL, UsageAPIHost: server.URL,
				NativeTools: true, NativeV5: true, NativeContinuation: true, NativeMultiModelContinuation: true,
				NativeRetries: 0, NativeHistoryTTL: config.SecondsPerDay,
			}, db)
			p.billing = nil
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			rec := addTestAccount(t, p, "user-v5-rbud-"+t.Name(), time.Now().Unix()+3600)
			v5rInsertTwoModelCatalog(t, p)
			acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}
			convKey := "conv-v5-rbud-" + tc.name

			req1 := &model.ChatRequest{RequestID: "v5rb-1", ConversationID: convKey, Model: "ide-m1", Stream: true,
				Messages: []model.Message{v5rUserMsg("q1-small")}}
			s1, err := p.OpenChat(ctx, req1, acct)
			if err != nil {
				t.Fatalf("turn1 OpenChat: %v", err)
			}
			_, errs1, _ := v3rDrain(ctx, s1)
			if len(errs1) > 0 {
				t.Fatalf("turn1 errors: %+v", errs1)
			}

			tail := strings.Repeat("<>&\"", 220_000) + "V5_TAIL_SENTINEL"
			if tc.smallTail {
				tail = "small-tail-ok"
			}
			req2 := &model.ChatRequest{RequestID: "v5rb-2", ConversationID: convKey, Model: tc.model2, Stream: true,
				Messages: []model.Message{
					v5rUserMsg("q1-small"), v5rAssistantMsg("V5_REPLY_ONE"), v5rUserMsg(tail),
				}}
			s2, err := p.OpenChat(ctx, req2, acct)
			if err != nil {
				t.Fatalf("turn2 OpenChat: %v", err)
			}
			_, errs2, _ := v3rDrain(ctx, s2)
			if len(errs2) > 0 {
				t.Fatalf("turn2 resume must succeed, got errors: %+v", errs2)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(bodies) != 2 {
				t.Fatalf("expected 2 V5 generates, got %d", len(bodies))
			}
			b2 := bodies[1]
			if got := v5rUserMessageJSONBytes(t, b2); got > NativeV5ReplayMaxBytes {
				t.Fatalf("V5 resume user_message JSON = %d, exceeds budget %d", got, NativeV5ReplayMaxBytes)
			}
			promptText := v5rPromptText(b2, "input", "user_message", "messages")
			if tc.smallTail {
				if strings.Contains(promptText, resumePromptClipMarker) || !strings.Contains(promptText, "small-tail-ok") {
					t.Fatalf("small tail must stay untouched, got %q", promptText)
				}
			} else {
				if !strings.Contains(promptText, "V5_TAIL_SENTINEL") || !strings.Contains(promptText, resumePromptClipMarker) {
					t.Fatalf("big tail must be clipped with tail sentinel preserved")
				}
			}
			if tc.cross {
				if _, ok := b2["context_id"]; ok {
					t.Fatal("cross-model resume must not carry old context_id")
				}
			} else if b2["context_id"] != "ctx-A" {
				t.Fatalf("same-model resume must keep context_id ctx-A, got %#v", b2["context_id"])
			}
		})
	}
}
