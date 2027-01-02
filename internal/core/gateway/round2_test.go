package gateway

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/many-mouth/many-mouth/internal/backends/trae"
	"github.com/many-mouth/many-mouth/internal/core/model"
	"github.com/many-mouth/many-mouth/internal/core/provider"
	"github.com/many-mouth/many-mouth/internal/core/store"
)

type delayedStream struct {
	events []model.ChatEvent
	delays []time.Duration
	idx    int
}

func (s *delayedStream) Next(ctx context.Context) (model.ChatEvent, error) {
	if s.idx >= len(s.events) {
		return model.ChatEvent{}, io.EOF
	}
	if s.idx < len(s.delays) && s.delays[s.idx] > 0 {
		select {
		case <-time.After(s.delays[s.idx]):
		case <-ctx.Done():
			return model.ChatEvent{}, ctx.Err()
		}
	}
	ev := s.events[s.idx]
	s.idx++
	return ev, nil
}

func (s *delayedStream) Close() error { return nil }

func waitUsageRow(t *testing.T, db *store.DB, requestID string) map[string]any {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if row, err := queryRowMap(db.Read(), "SELECT * FROM usage_events WHERE request_id = ? ORDER BY id DESC LIMIT 1", requestID); err == nil && row != nil {
			return row
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("usage row for %s not found", requestID)
	return nil
}

func TestInputFloorOnlyRaisesClientUsage(t *testing.T) {
	cfg := testConfig()
	db := newTestDB(t)
	reg := provider.NewRegistry()
	mp := &mockProvider{id: "mock", order: []string{"a1"}}
	mp.open = func(req *model.ChatRequest, acct *model.AccountRef) (model.ChatStream, error) {
		return &mockStream{events: []model.ChatEvent{
			{Type: model.EventTextDelta, Text: "ok"},
			{Type: model.EventUsage, Usage: &model.Usage{PromptTokens: 1, CompletionTokens: 2, TotalTokens: 3}},
			{Type: model.EventFinish, FinishReason: "stop"},
		}}, nil
	}
	_ = reg.Register(mp)
	g := New(cfg, db, reg, nil)
	mux := http.NewServeMux()
	g.Routes(mux)
	body := `{"model":"mock/test","messages":[{"role":"user","content":"hello"}]}`
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer sk-static")
	req.Header.Set("X-Request-Id", "client-supplied-id")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	requestID := rec.Header().Get("X-Request-Id")
	if requestID == "" || requestID == "client-supplied-id" {
		t.Fatalf("request id should be generated internally, got %q", requestID)
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	usage := resp["usage"].(map[string]any)
	floorPrompt := int(usage["prompt_tokens"].(float64))
	if floorPrompt <= 1 {
		t.Fatalf("client usage prompt should be raised, got %d", floorPrompt)
	}
	row := waitUsageRow(t, db, requestID)
	if asInt64(row["prompt_tokens"]) != 1 || asInt64(row["total_tokens"]) != 3 {
		t.Fatalf("usage_events should keep raw upstream usage, got %+v", row)
	}
}

func TestInputFloorSkippedOnContextPartial(t *testing.T) {
	cfg := testConfig()
	db := newTestDB(t)
	reg := provider.NewRegistry()
	mp := &mockProvider{id: "mock", order: []string{"a1"}}
	mp.open = func(req *model.ChatRequest, acct *model.AccountRef) (model.ChatStream, error) {
		return &mockStream{events: []model.ChatEvent{
			{Type: model.EventTextDelta, Text: "ok"},
			{Type: model.EventUsage, Usage: &model.Usage{PromptTokens: 1, CompletionTokens: 2, TotalTokens: 3}, ContextPartial: true},
			{Type: model.EventFinish, FinishReason: "stop"},
		}}, nil
	}
	_ = reg.Register(mp)
	g := New(cfg, db, reg, nil)
	mux := http.NewServeMux()
	g.Routes(mux)
	body := `{"model":"mock/test","messages":[{"role":"user","content":"hello"}]}`
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer sk-static")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	usage := resp["usage"].(map[string]any)
	if got := int(usage["prompt_tokens"].(float64)); got != 1 {
		t.Fatalf("context partial should return real upstream prompt tokens, got %d", got)
	}
}

func TestPostProcessStreamForwardsToolEventsImmediately(t *testing.T) {
	req := &model.ChatRequest{
		Model: "m", Stream: true,
		Tools: []model.Tool{{Type: "function", Function: model.ToolFunctionDefinition{
			Name: "f", Parameters: json.RawMessage(`{"type":"object","properties":{"a":{"type":"string"}}}`),
		}}},
	}
	inner := &mockStream{events: []model.ChatEvent{
		{Type: model.EventToolCallDelta, ToolCall: &model.ToolCallDelta{Index: 0, ID: "c1", Name: "f"}},
		{Type: model.EventToolCallDelta, ToolCall: &model.ToolCallDelta{Index: 0, Arguments: `{"a":"x`}},
		{Type: model.EventToolCallDelta, ToolCall: &model.ToolCallDelta{Index: 0, Arguments: `y"}`}},
		{Type: model.EventFinish, FinishReason: "tool_calls"},
	}}
	pp := newPostProcessStream(req, inner, nil)
	ctx := context.Background()
	ev1, err := pp.Next(ctx)
	if err != nil || ev1.Type != model.EventToolCallDelta || ev1.ToolCall == nil || ev1.ToolCall.ID != "c1" || ev1.ToolCall.Name != "f" {
		t.Fatalf("expected immediate tool header, got %+v err=%v", ev1, err)
	}
	ev2, _ := pp.Next(ctx)
	if ev2.ToolCall == nil || ev2.ToolCall.Arguments != `{"a":"x` {
		t.Fatalf("expected first args fragment, got %+v", ev2)
	}
	ev3, _ := pp.Next(ctx)
	if ev3.ToolCall == nil || ev3.ToolCall.Arguments != `y"}` {
		t.Fatalf("expected second args fragment, got %+v", ev3)
	}
	ev4, _ := pp.Next(ctx)
	if ev4.Type != model.EventToolCallDone {
		t.Fatalf("expected done marker, got %+v", ev4)
	}
	ev5, _ := pp.Next(ctx)
	if ev5.Type != model.EventFinish || ev5.FinishReason != "tool_calls" {
		t.Fatalf("expected finish tool_calls, got %+v", ev5)
	}
}

func TestPreflightQueueEvents(t *testing.T) {
	g := New(testConfig(), nil, nil, nil)
	ctx := context.Background()
	stream := &delayedStream{
		events: []model.ChatEvent{
			{Type: model.EventQueueWait},
			{Type: model.EventTextDelta, Text: "ok"},
			{Type: model.EventFinish, FinishReason: "stop"},
		},
		delays: []time.Duration{0, 50 * time.Millisecond, 0},
	}
	buffered, ok, apiErr := g.preflightStream(ctx, stream, 10*time.Millisecond)
	if apiErr != nil || !ok {
		t.Fatalf("queue wait should disable first-token timeout: ok=%v err=%+v buffered=%+v", ok, apiErr, buffered)
	}

	continueStream := &mockStream{events: []model.ChatEvent{{Type: model.EventQueueContinue}}}
	_, ok, apiErr = g.preflightStream(ctx, continueStream, time.Second)
	if ok || apiErr == nil || apiErr.Status != http.StatusServiceUnavailable || apiErr.AccountFault == nil || *apiErr.AccountFault {
		t.Fatalf("queue_continue should be 503 non-account-fault, got ok=%v err=%+v", ok, apiErr)
	}
}

func TestPreflightTimeoutIsAccountFault(t *testing.T) {
	g := New(testConfig(), nil, nil, nil)
	stream := &delayedStream{
		events: []model.ChatEvent{{Type: model.EventTextDelta, Text: "late"}},
		delays: []time.Duration{80 * time.Millisecond},
	}
	_, _, apiErr := g.preflightStream(context.Background(), stream, 10*time.Millisecond)
	if apiErr == nil || apiErr.Status != http.StatusGatewayTimeout || apiErr.AccountFault == nil || !*apiErr.AccountFault {
		t.Fatalf("timeout should default account_fault=true, got %+v", apiErr)
	}
}

func TestFailedRequestEstimatedBillingAndTruncatedSemantics(t *testing.T) {
	cfg := testConfig()
	db := newTestDB(t)
	now := time.Now().Unix()
	catalog := map[string]any{"groups": map[string]any{"ide": map[string]any{"models": []any{map[string]any{
		"config_name": "test", "usage_cost": 2.0,
	}}}}}
	rawCatalog, _ := json.Marshal(catalog)
	if _, err := db.Write().Exec("INSERT INTO model_catalog_snapshot(scope,payload,fetched_at,account_id) VALUES(?,?,?,?)", "ide", string(rawCatalog), now, "a1"); err != nil {
		t.Fatal(err)
	}
	reg := provider.NewRegistry()
	mp := &mockProvider{id: "mock", order: []string{"a1"}}
	mp.open = func(req *model.ChatRequest, acct *model.AccountRef) (model.ChatStream, error) {
		return &mockStream{events: []model.ChatEvent{
			{Type: model.EventTextDelta, Text: "partial"},
			{Type: model.EventUsage, Usage: &model.Usage{PromptTokens: 1000, CompletionTokens: 100, TotalTokens: 1100}},
			{Type: model.EventError, Err: model.NewAPIError(http.StatusBadGateway, "boom", "boom")},
		}}, nil
	}
	_ = reg.Register(mp)
	g := New(cfg, db, reg, nil)
	mux := http.NewServeMux()
	g.Routes(mux)
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"mock/test","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer sk-static")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	requestID := rec.Header().Get("X-Request-Id")
	deadline := time.Now().Add(2 * time.Second)
	var row map[string]any
	for time.Now().Before(deadline) {
		if r, err := queryRowMap(db.Read(), "SELECT * FROM usage_events WHERE request_id = ? ORDER BY id DESC LIMIT 1", requestID); err == nil && r != nil {
			if asString(r["billing_type"]) == "estimated" {
				row = r
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	if row == nil {
		t.Fatal("failed request was not estimated billed")
	}
	if asInt64(row["billing_ok"]) != 0 || asFloat(row["credits"]) <= 0 || asInt64(row["truncated"]) != 0 {
		t.Fatalf("estimated billing row mismatch: %+v", row)
	}

	// max_tokens 截断不置 usage_events.truncated
	mp.open = func(req *model.ChatRequest, acct *model.AccountRef) (model.ChatStream, error) {
		return &mockStream{events: []model.ChatEvent{
			{Type: model.EventTextDelta, Text: "你好世界"},
			{Type: model.EventUsage, Usage: &model.Usage{PromptTokens: 10, CompletionTokens: 5, TotalTokens: 15}},
			{Type: model.EventFinish, FinishReason: "stop"},
		}}, nil
	}
	req2 := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"mock/test","max_tokens":1,"messages":[{"role":"user","content":"hi"}]}`))
	req2.Header.Set("Authorization", "Bearer sk-static")
	rec2 := httptest.NewRecorder()
	mux.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec2.Code, rec2.Body.String())
	}
	row2 := waitUsageRow(t, db, rec2.Header().Get("X-Request-Id"))
	if asInt64(row2["truncated"]) != 0 {
		t.Fatalf("max_tokens truncation must not set usage truncated: %+v", row2)
	}
}

func TestModelsFiltersUnavailableAccounts(t *testing.T) {
	cfg := testConfig()
	cfg.MinAccountCredits = 5
	db := newTestDB(t)
	now := time.Now().Unix()
	payload := map[string]any{
		"groups": map[string]any{"ide": map[string]any{"models": []any{map[string]any{"config_name": "m1", "display_name": "M1"}}}},
	}
	raw, _ := json.Marshal(payload)
	if _, err := db.Write().Exec("INSERT INTO model_catalog_snapshot(scope,payload,fetched_at,account_id) VALUES(?,?,?,?)", "ide", string(raw), now, "a1"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Write().Exec("INSERT INTO accounts(id,user_id,label,status,concurrency_limit,model_requests_enabled,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?)", "a1", "u1", "A", "active", 2, 0, now, now); err != nil {
		t.Fatal(err)
	}
	reg := provider.NewRegistry()
	_ = reg.Register(trae.NewProvider(cfg, db))
	g := New(cfg, db, reg, nil)
	mux := http.NewServeMux()
	g.Routes(mux)
	getModels := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest("GET", "/v1/models", nil)
		req.Header.Set("Authorization", "Bearer sk-static")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}
	if rec := getModels(); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("disabled model requests should yield 503, got %d %s", rec.Code, rec.Body.String())
	}
	if _, err := db.Write().Exec("UPDATE accounts SET model_requests_enabled = 1 WHERE id = 'a1'"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Write().Exec("INSERT INTO credit_balance(account_id,balance,updated_at) VALUES(?,?,?)", "a1", 1.0, now); err != nil {
		t.Fatal(err)
	}
	if rec := getModels(); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("low credit account should yield 503, got %d %s", rec.Code, rec.Body.String())
	}
	if _, err := db.Write().Exec("UPDATE credit_balance SET balance = 10 WHERE account_id = 'a1'"); err != nil {
		t.Fatal(err)
	}
	if rec := getModels(); rec.Code != http.StatusOK {
		t.Fatalf("available account should yield 200, got %d %s", rec.Code, rec.Body.String())
	}
}
