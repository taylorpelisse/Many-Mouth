package gateway

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/many-mouth/many-mouth/internal/core/model"
	"github.com/many-mouth/many-mouth/internal/core/provider"
)

func TestEstimateStaleCreditsSyncsSpent(t *testing.T) {
	db := newTestDB(t)
	g := New(testConfig(), db, nil, nil)
	defer g.Close()
	now := time.Now().Unix()
	catalog := map[string]any{
		"groups": map[string]any{"ide": map[string]any{"models": []any{map[string]any{
			"config_name": "deepseek-x", "usage_cost": 2.0,
		}}}},
	}
	rawCatalog, _ := json.Marshal(catalog)
	if _, err := db.Write().Exec("INSERT INTO model_catalog_snapshot(scope,payload,fetched_at,account_id) VALUES(?,?,?,?)", "ide", string(rawCatalog), now, "a1"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Write().Exec(`INSERT INTO credit_balance(account_id,balance,spent,updated_at) VALUES(?,?,?,?)`, "a1", 100.0, 0.0, now); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Write().Exec(`INSERT INTO usage_events(request_id,api_key_id,account_id,model,endpoint,status,prompt_tokens,completion_tokens,total_tokens,first_token_ms,latency_ms,error,source_ip,client,reasoning_effort,context_window,cached_tokens,credits,conversation_key,tools_used,tool_calls,transport,truncated,billing_ok,billing_type,created_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		"req_est_spent", "", "a1", "ide-deepseek-x", "/v1/chat/completions", 200, 1000, 500, 1500, 10, 20, "", "127.0.0.1", "api", "", 0, 0, 0, "conv", 0, 0, "raw", 0, 0, "unknown", now-120); err != nil {
		t.Fatal(err)
	}
	if n := g.estimateStaleCredits(context.Background(), 60); n != 1 {
		t.Fatalf("estimated count=%d, want 1", n)
	}
	row, err := queryRowMap(db.Read(), "SELECT credits FROM usage_events WHERE request_id = 'req_est_spent'")
	if err != nil {
		t.Fatal(err)
	}
	credits := asFloat(row["credits"])
	var spent float64
	if err := db.Read().QueryRow("SELECT spent FROM credit_balance WHERE account_id = 'a1'").Scan(&spent); err != nil {
		t.Fatal(err)
	}
	if credits <= 0 || math.Abs(spent-credits) > 1e-9 {
		t.Fatalf("spent=%v credits=%v, want equal", spent, credits)
	}
}

func TestAuthorizeDBKeyReservesInflightQuota(t *testing.T) {
	db := newTestDB(t)
	token := "sk-inflight-quota"
	insertUsageTestKey(t, db, "k_inflight", token, 0, 1)
	g := New(testConfig(), db, nil, nil)
	defer g.Close()

	makeReq := func() *http.Request {
		req := httptest.NewRequest("GET", "/v1/models", nil)
		req.RemoteAddr = "127.0.0.1:1234"
		req.Header.Set("x-api-key", token)
		return req
	}
	first, apiErr := g.authorize(makeReq())
	if apiErr != nil {
		t.Fatalf("first authorize failed: %v", apiErr)
	}
	if _, apiErr := g.authorize(makeReq()); apiErr == nil || apiErr.Status != http.StatusTooManyRequests {
		t.Fatalf("second concurrent authorize should be quota exceeded, got %v", apiErr)
	}
	first.ReleaseQuota()
	second, apiErr := g.authorize(makeReq())
	if apiErr != nil {
		t.Fatalf("authorize after release failed: %v", apiErr)
	}
	second.ReleaseQuota()

	// 并发同时进入时只能放行一个。
	results := make(chan *Auth, 2)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			auth, err := g.authorize(makeReq())
			if err != nil {
				results <- nil
				return
			}
			results <- auth
		}()
	}
	wg.Wait()
	close(results)
	passed := 0
	for auth := range results {
		if auth != nil {
			passed++
			auth.ReleaseQuota()
		}
	}
	if passed != 1 {
		t.Fatalf("concurrent authorize passed=%d, want 1", passed)
	}
}

func TestPreflightReturnsSyntheticQueueNoticeImmediately(t *testing.T) {
	g := New(testConfig(), nil, nil, nil)
	inner := &delayedStream{
		events: []model.ChatEvent{
			{Type: model.EventQueueWait, QueuePosition: 3},
			{Type: model.EventTextDelta, Text: "ok"},
			{Type: model.EventFinish, FinishReason: "stop"},
		},
		delays: []time.Duration{0, 300 * time.Millisecond, 0},
	}
	req := &model.ChatRequest{RequestID: "req-queue-notice", Stream: true}
	pp := newPostProcessStream(req, inner, testConfig())
	start := time.Now()
	buffered, ok, apiErr := g.preflightStream(context.Background(), pp, time.Second)
	if apiErr != nil || !ok {
		t.Fatalf("queue notice should preflight ok, ok=%v err=%+v", ok, apiErr)
	}
	if time.Since(start) > 150*time.Millisecond {
		t.Fatalf("preflight waited for real payload: %v", time.Since(start))
	}
	if len(buffered) == 0 || buffered[0].Type != model.EventReasoningDelta || !buffered[0].Synthetic || buffered[0].Reasoning != queueNoticeText {
		t.Fatalf("buffered = %+v, want synthetic queue notice", buffered)
	}
}

func TestPreflightQueueContinueStillQueued(t *testing.T) {
	g := New(testConfig(), nil, nil, nil)
	req := &model.ChatRequest{RequestID: "req-queue-continue", Stream: true}
	pp := newPostProcessStream(req, &mockStream{events: []model.ChatEvent{{Type: model.EventQueueContinue}}}, testConfig())
	_, ok, apiErr := g.preflightStream(context.Background(), pp, time.Second)
	if ok || apiErr == nil || apiErr.Status != http.StatusServiceUnavailable || apiErr.Code != "queued" {
		t.Fatalf("queue_continue should return 503 queued, got ok=%v err=%+v", ok, apiErr)
	}
}

func TestQueueNoticeFlushedBeforeRealPayload(t *testing.T) {
	cfg := testConfig()
	db := newTestDB(t)
	reg := provider.NewRegistry()
	mp := &mockProvider{id: "mock", order: []string{"a1"}}
	mp.open = func(req *model.ChatRequest, acct *model.AccountRef) (model.ChatStream, error) {
		return &delayedStream{
			events: []model.ChatEvent{
				{Type: model.EventQueueWait, QueuePosition: 2},
				{Type: model.EventTextDelta, Text: "real-first"},
				{Type: model.EventFinish, FinishReason: "stop"},
			},
			delays: []time.Duration{0, 350 * time.Millisecond, 0},
		}, nil
	}
	_ = reg.Register(mp)
	g := New(cfg, db, reg, nil)
	defer g.Close()
	mux := http.NewServeMux()
	g.Routes(mux)
	body := `{"model":"mock/test","messages":[{"role":"user","content":"hello"}],"stream":true}`
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer sk-static")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	txt := rec.Body.String()
	qi := strings.Index(txt, queueNoticeText)
	ri := strings.Index(txt, "real-first")
	if qi < 0 || ri < 0 || qi > ri {
		t.Fatalf("queue notice should precede real content, body=%q", txt)
	}
	row := waitUsageRow(t, db, rec.Header().Get("X-Request-Id"))
	if got := asInt64(row["first_token_ms"]); got >= 300 {
		t.Fatalf("first_token_ms=%d, want early queue notice", got)
	}
	if got := asInt64(row["latency_ms"]); got < 300 {
		t.Fatalf("latency_ms=%d, want delayed real payload", got)
	}
}

func TestAnthropicUsageMetadataDoesNotSetFirstToken(t *testing.T) {
	oldBytes, oldInterval := streamFlushBytes, streamFlushInterval
	streamFlushBytes = 1 << 30
	streamFlushInterval = 5 * time.Second
	t.Cleanup(func() {
		streamFlushBytes, streamFlushInterval = oldBytes, oldInterval
	})

	db := newTestDB(t)
	g := New(testConfig(), db, nil, nil)
	stream := newGatedChatStream()
	t0 := time.Now()
	writer := newFlushTestWriter()
	prov := &mockProvider{id: "mock", order: []string{"a1"}}
	chatReq := &model.ChatRequest{RequestID: "req_stream_test", Model: "test", Stream: true}
	opts := chatOptions{endpoint: "/v1/messages", responseModel: "test", maxTokens: 100}
	acct := &model.AccountRef{ID: "a1", Provider: "mock"}
	done := make(chan struct{})
	go func() {
		defer close(done)
		g.streamResponse(writer, streamTestRequest(context.Background()), chatReq, prov, "mock", acct, stream,
			model.ChatEvent{Type: model.EventUsage, Usage: &model.Usage{PromptTokens: 10}}, time.Now(), &Auth{}, opts, 1)
	}()
	writer.waitBody(t, 2*time.Second, func(b string) bool { return strings.Contains(b, "message_start") })
	time.Sleep(150 * time.Millisecond)
	sentAt := time.Now()
	stream.events <- model.ChatEvent{Type: model.EventTextDelta, Text: "real-first"}
	writer.waitBody(t, 300*time.Millisecond, func(b string) bool { return strings.Contains(b, "real-first") })
	close(stream.events)
	waitDone(t, done, time.Second)
	g.Close()

	row, err := queryRowMap(db.Read(), "SELECT first_token_ms FROM usage_events WHERE request_id = 'req_stream_test'")
	if err != nil {
		t.Fatalf("query usage: %v", err)
	}
	got := asInt64(row["first_token_ms"])
	sentElapsed := sentAt.Sub(t0).Milliseconds()
	if sentElapsed > 0 && got < sentElapsed-100 {
		t.Fatalf("first_token_ms=%d polluted by usage metadata (sentElapsed=%d)", got, sentElapsed)
	}
}
