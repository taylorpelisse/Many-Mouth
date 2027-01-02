package trae

import (
	"context"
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

// 切换模型后仍能续聊同一服务端会话：会话列表不再按 Model 过滤，
// pickV3ResumeSession 只看同账号、无待回传、有 history ids、cont_sig + chain_sig 匹配。
func TestV3ResumeSessionAcceptsDifferentModel(t *testing.T) {
	messages := []model.Message{
		{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "q1"}}},
		{Role: model.RoleAssistant, Content: []model.ContentPart{{Type: "text", Text: "a1"}}},
		{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "q2"}}},
	}
	sig := assistantTextSig("a1")
	session := &upstream.NativeSession{
		ConversationKey: "conv-xm", ConversationID: "conv-xm-1", AccountID: "acct-1",
		Protocol: "v3", Model: "ide-old-model", HistoryIDs: []string{"h1", "h2"}, ContSig: sig,
		ChainSig:  historyChainSig(messages[:2]),
		UpdatedAt: time.Now().Unix(),
	}
	picker := &Provider{cfg: &config.Config{NativeContinuation: true}}
	got, release := picker.pickV3ResumeSession([]*upstream.NativeSession{session}, messages, "acct-1")
	if got != session {
		t.Fatalf("pickV3ResumeSession rejected session with different model: %+v", got)
	}
	if release == nil {
		t.Fatal("expected non-nil lease release")
	}
	release()
	if got, _ := picker.pickV3ResumeSession([]*upstream.NativeSession{session}, messages, "acct-other"); got != nil {
		t.Fatalf("pickV3ResumeSession must still require same account, got %+v", got)
	}

	// 端到端：上一轮模型 A，本轮模型 B，应复用 conversation_id 并带 history_id_list。
	var mu sync.Mutex
	var bodies []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if replyNativeState(w, r) {
			return
		}
		body := decodeCapturedNativeBody(t, r)
		mu.Lock()
		idx := len(bodies)
		bodies = append(bodies, body)
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "event: task_created\ndata: {\"task_id\":\"task-%d\",\"agent_run_id\":\"run-1\"}\n\n", idx+1)
		fmt.Fprintf(w, "event: history\ndata: {\"agent_type\":\"solo_agent\",\"agent_run_id\":\"run-1\",\"history_data\":{\"history_id\":\"h%d-a\",\"source\":\"user_input\"}}\n\n", idx+1)
		fmt.Fprintf(w, "event: history\ndata: {\"agent_type\":\"solo_agent\",\"agent_run_id\":\"run-1\",\"history_data\":{\"history_id\":\"h%d-b\",\"source\":\"llm_default\"}}\n\n", idx+1)
		_, _ = io.WriteString(w, "event: text_delta\ndata: {\"delta\":\"ok\"}\n\n")
		_, _ = io.WriteString(w, "event: done\ndata: {}\n\n")
	}))
	defer server.Close()

	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{
		ModelGateway: server.URL, UsageAPIHost: server.URL, NativeTools: true, NativeV5: false,
		NativeContinuation: true, NativeMultiModelContinuation: true, NativeRetries: 0, NativeHistoryTTL: config.SecondsPerDay,
	}, db)
	p.billing = nil
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rec := addTestAccount(t, p, "user-xm", time.Now().Unix()+3600)
	// 目录里同时有 m1 / m2，第二轮切换到 ide-m2 仍应续聊同一服务端会话。
	catalogPayload := `{"groups":{"ide":{"models":[` +
		`{"config_name":"m1","display_name":"M1","provider_models":["m1"],"functions":["chat_v3"],"max_context":128000},` +
		`{"config_name":"m2","display_name":"M2","provider_models":["m2"],"functions":["chat_v3"],"max_context":128000}` +
		`]}}}`
	if _, err := db.Write().ExecContext(ctx,
		"INSERT INTO model_catalog_snapshot(scope, payload, fetched_at, account_id) VALUES('ide',?,?,?)",
		catalogPayload, time.Now().Unix(), "acct"); err != nil {
		t.Fatalf("insert catalog: %v", err)
	}
	acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}
	tools := v5TestTool()
	convKey := "conv-xm"

	req1 := &model.ChatRequest{RequestID: "req-xm-1", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: tools,
		Messages: []model.Message{{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "q1"}}}}}
	stream1, err := p.OpenChat(ctx, req1, acct)
	if err != nil {
		t.Fatalf("OpenChat turn1: %v", err)
	}
	drainTestStream(t, ctx, stream1)
	convID, _ := bodies[0]["conversation_id"].(string)

	// 第二轮：切换到 ide-m2，历史里的助手回复要与第一轮真实回复（"ok"）一致才能续聊。
	messages[1] = model.Message{Role: model.RoleAssistant, Content: []model.ContentPart{{Type: "text", Text: "ok"}}}
	req2 := &model.ChatRequest{RequestID: "req-xm-2", ConversationID: convKey, Model: "ide-m2", Stream: true, Tools: tools, Messages: messages}
	stream2, err := p.OpenChat(ctx, req2, acct)
	if err != nil {
		t.Fatalf("OpenChat turn2 (model switched): %v", err)
	}
	drainTestStream(t, ctx, stream2)
	b2 := bodies[1]
	if got, _ := b2["conversation_id"].(string); got != convID || convID == "" {
		t.Fatalf("turn2 with different model should resume conversation %q, got %q", convID, got)
	}
	if got := capturedStringList(b2["history_id_list"]); len(got) != 2 || got[0] != "h1-a" || got[1] != "h1-b" {
		t.Fatalf("turn2 history_id_list = %v, want [h1-a h1-b]", got)
	}
	prompt := capturedUserText(b2, "user_input", "messages")
	if prompt == "" || !strings.Contains(prompt, "q2") || strings.Contains(prompt, "q1") {
		t.Fatalf("turn2 prompt should carry only the new message, got %q", prompt)
	}
}
