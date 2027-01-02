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

	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/model"
)

func seedSwitchTestBalance(t *testing.T, p *Provider, accountID string, balance float64) {
	t.Helper()
	if _, err := p.db.Write().ExecContext(context.Background(),
		"INSERT INTO credit_balance(account_id, balance, updated_at) VALUES(?,?,?) ON CONFLICT(account_id) DO UPDATE SET balance=excluded.balance",
		accountID, balance, 1); err != nil {
		t.Fatalf("seed balance: %v", err)
	}
}

// runV3SwitchCompressReplay 让对话粘在 prev 账号上（余额 boundBalance，<0 表示不写余额记录），
// 然后用 cur 账号发起全量重放，返回发往上游的 prompt 与用量事件的 ContextCompacted。
func runV3SwitchCompressReplay(t *testing.T, boundBalance float64) (string, bool) {
	t.Helper()
	var mu sync.Mutex
	var bodies []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.URL.Path, "/api/agent/v3/create_agent_task") {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		body := decodeCapturedNativeBody(t, r)
		mu.Lock()
		bodies = append(bodies, body)
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: task_created\ndata: {\"task_id\":\"t-sc\",\"agent_run_id\":\"ar-1\"}\n\n")
		_, _ = io.WriteString(w, "event: token_usage\ndata: {\"usage\":{\"prompt_tokens\":900,\"completion_tokens\":20,\"total_tokens\":920}}\n\n")
		_, _ = io.WriteString(w, "event: text_delta\ndata: {\"delta\":\"ok\"}\n\n")
		_, _ = io.WriteString(w, "event: done\ndata: {}\n\n")
	}))
	defer server.Close()

	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{
		ModelGateway: server.URL, UsageAPIHost: server.URL, NativeTools: true, NativeV5: false,
		NativeContinuation: true, NativeRetries: 0, MinAccountCredits: 25,
	}, db)
	p.billing = nil
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	prev := addTestAccount(t, p, "user-sc-prev-"+t.Name(), time.Now().Unix()+3600)
	cur := addTestAccount(t, p, "user-sc-cur-"+t.Name(), time.Now().Unix()+3600)
	insertTestCatalog(t, p, "m1")
	if boundBalance >= 0 {
		seedSwitchTestBalance(t, p, prev.ID, boundBalance)
	}
	convKey := "conv-switch-compress-" + t.Name()
	p.router.BindConversation(ctx, convKey, prev.ID)

	msgs := []model.Message{{Role: model.RoleSystem, Content: []model.ContentPart{{Type: "text", Text: "system prompt"}}}}
	for i := 0; i < 6; i++ {
		msgs = append(msgs,
			model.Message{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: fmt.Sprintf("question-%d ", i) + strings.Repeat("长", 200)}}},
			model.Message{Role: model.RoleAssistant, Content: []model.ContentPart{{Type: "text", Text: fmt.Sprintf("answer-%d ", i) + strings.Repeat("答", 200)}}},
		)
	}
	msgs = append(msgs, model.Message{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "current question"}}})
	req := &model.ChatRequest{RequestID: "req-sc-" + t.Name(), ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: v5TestTool(), Messages: msgs}
	acct := &model.AccountRef{ID: cur.ID, Provider: "trae", UserID: cur.UserID}
	stream, err := p.OpenChat(ctx, req, acct)
	if err != nil {
		t.Fatalf("OpenChat: %v", err)
	}
	var foundUsage, compacted bool
	for {
		ev, nerr := stream.Next(ctx)
		if nerr == io.EOF {
			break
		}
		if nerr != nil {
			t.Fatalf("Next: %v", nerr)
		}
		if ev.Type == model.EventError {
			t.Fatalf("unexpected stream error: %+v", ev.Err)
		}
		if ev.Usage != nil && !foundUsage {
			foundUsage = true
			compacted = ev.ContextCompacted
		}
	}
	_ = stream.Close()
	if !foundUsage {
		t.Fatal("no usage event emitted")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(bodies) == 0 {
		t.Fatal("no create body captured")
	}
	return capturedUserText(bodies[0], "user_input", "messages"), compacted
}

// 统一规则：所有全量重放（含积分换号）先量字节预算；预算装得下时原样重放，不因低余额提前压缩。
func TestV3SwitchCompressMarksContextCompactedAndCondensesOldHistory(t *testing.T) {
	prompt, compacted := runV3SwitchCompressReplay(t, 10)
	if compacted {
		t.Fatal("under-budget switch replay must not mark ContextCompacted")
	}
	if strings.Contains(prompt, "已压缩") || strings.Contains(prompt, "[folded") {
		t.Fatalf("under-budget switch replay must not compress history, got %q", prompt)
	}
	if !strings.Contains(prompt, "question-0 "+strings.Repeat("长", 200)) {
		t.Fatal("old message should be replayed in full when under budget")
	}
	if !strings.Contains(prompt, "question-5 "+strings.Repeat("长", 200)) {
		t.Fatal("recent messages should still be replayed in full")
	}
	if !strings.Contains(prompt, "system prompt") || !strings.Contains(prompt, "current question") {
		t.Fatalf("system prompt and current turn must stay intact, got %q", prompt)
	}
}

func TestV3HealthyAccountReplayDoesNotCompress(t *testing.T) {
	prompt, compacted := runV3SwitchCompressReplay(t, 100)
	if compacted {
		t.Fatal("non-threshold switch must not mark ContextCompacted")
	}
	if strings.Contains(prompt, "已压缩") {
		t.Fatal("non-threshold switch must not compress history")
	}
	if !strings.Contains(prompt, strings.Repeat("长", 200)) {
		t.Fatal("healthy switch should replay history in full")
	}
}
