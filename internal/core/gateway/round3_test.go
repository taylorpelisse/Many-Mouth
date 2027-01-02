package gateway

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

	"github.com/many-mouth/many-mouth/internal/backends/trae"
	"github.com/many-mouth/many-mouth/internal/core/model"
	"github.com/many-mouth/many-mouth/internal/core/provider"
	"github.com/many-mouth/many-mouth/internal/core/security"
	"github.com/many-mouth/many-mouth/internal/core/update"
)

func TestToolChoiceNormalizedOnlyForTrae(t *testing.T) {
	cfg := testConfig()
	db := newTestDB(t)
	var mu sync.Mutex
	var captured *model.ChatRequest
	open := func(req *model.ChatRequest, acct *model.AccountRef) (model.ChatStream, error) {
		mu.Lock()
		captured = req
		mu.Unlock()
		return &mockStream{events: []model.ChatEvent{
			{Type: model.EventTextDelta, Text: "ok"},
			{Type: model.EventFinish, FinishReason: "stop"},
		}}, nil
	}
	body := `{"model":"%s/test","messages":[{"role":"user","content":"hi"}],"tool_choice":"required"}`

	// 非 Trae 后端：未声明工具也保留客户端 tool_choice，不做改写。
	reg := provider.NewRegistry()
	mp := &mockProvider{id: "mock", order: []string{"a1"}, open: open}
	_ = reg.Register(mp)
	g := New(cfg, db, reg, nil)
	mux := http.NewServeMux()
	g.Routes(mux)
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(fmt.Sprintf(body, "mock")))
	req.Header.Set("Authorization", "Bearer sk-static")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	mu.Lock()
	got := captured
	mu.Unlock()
	if got == nil || got.ToolChoice == nil || got.ToolChoice.Mode != "required" {
		t.Fatalf("non-trae provider must keep client tool_choice: %+v", got)
	}

	// Trae：未声明工具时忽略 tool_choice。
	treg := provider.NewRegistry()
	tmp := &mockProvider{id: "trae", order: []string{"a1"}, open: open}
	_ = treg.Register(tmp)
	tg := New(cfg, db, treg, nil)
	tmux := http.NewServeMux()
	tg.Routes(tmux)
	treq := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(fmt.Sprintf(body, "trae")))
	treq.Header.Set("Authorization", "Bearer sk-static")
	trec := httptest.NewRecorder()
	tmux.ServeHTTP(trec, treq)
	if trec.Code != http.StatusOK {
		t.Fatalf("trae status=%d body=%s", trec.Code, trec.Body.String())
	}
	mu.Lock()
	defer mu.Unlock()
	if captured == nil || captured.ToolChoice != nil {
		t.Fatalf("trae must clear tool_choice without tools: %+v", captured)
	}
}

func TestMidStreamAndNonStreamErrorsReportAccountFailure(t *testing.T) {
	cfg := testConfig()
	db := newTestDB(t)
	reg := provider.NewRegistry()
	mp := &mockProvider{id: "mock", order: []string{"a1"}}
	_ = reg.Register(mp)
	g := New(cfg, db, reg, nil)
	mux := http.NewServeMux()
	g.Routes(mux)

	// 流式中途 502：默认 AccountFault=true，应上报失败。
	mp.open = func(req *model.ChatRequest, acct *model.AccountRef) (model.ChatStream, error) {
		return &mockStream{events: []model.ChatEvent{
			{Type: model.EventTextDelta, Text: "partial"},
			{Type: model.EventError, Err: model.NewAPIError(http.StatusBadGateway, "boom", "boom")},
		}}, nil
	}
	sreq := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"mock/test","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	sreq.Header.Set("Authorization", "Bearer sk-static")
	mux.ServeHTTP(httptest.NewRecorder(), sreq)
	if len(mp.failures) != 1 || mp.failures[0] != "a1" {
		t.Fatalf("stream error should report failure: %+v", mp.failures)
	}

	// 非流式 4031 + 非账号故障：4031 摘除模型，不冷却账号。
	mp.failures = nil
	mp.open = func(req *model.ChatRequest, acct *model.AccountRef) (model.ChatStream, error) {
		fault := false
		return &mockStream{events: []model.ChatEvent{
			{Type: model.EventTextDelta, Text: "partial"},
			{Type: model.EventError, Err: &model.APIError{Status: 400, Code: "4031", Message: "model detached (code 4031)", AccountFault: &fault}},
		}}, nil
	}
	nreq := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"mock/detached-model","messages":[{"role":"user","content":"hi"}]}`))
	nreq.Header.Set("Authorization", "Bearer sk-static")
	mux.ServeHTTP(httptest.NewRecorder(), nreq)
	if len(mp.failures) != 0 {
		t.Fatalf("non-account fault must not cool down account: %+v", mp.failures)
	}
	if got := DetachedModelsFor("a1"); len(got) == 0 {
		t.Fatal("4031 should mark model detached")
	}

	// 积分耗尽即使 AccountFault=false 也必须上报（由 provider 置零余额并冷却）。
	mp.failures = nil
	mp.open = func(req *model.ChatRequest, acct *model.AccountRef) (model.ChatStream, error) {
		fault := false
		return &mockStream{events: []model.ChatEvent{
			{Type: model.EventTextDelta, Text: "partial"},
			{Type: model.EventError, Err: &model.APIError{Status: 400, Code: "1008", Message: "quota exceeded", AccountFault: &fault}},
		}}, nil
	}
	creq := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"mock/test","messages":[{"role":"user","content":"hi"}]}`))
	creq.Header.Set("Authorization", "Bearer sk-static")
	mux.ServeHTTP(httptest.NewRecorder(), creq)
	if len(mp.failures) != 1 || mp.failures[0] != "a1" {
		t.Fatalf("credits exhausted must report failure: %+v", mp.failures)
	}
}

func TestRepeatedFailureFailsOverWithinLimit(t *testing.T) {
	cfg := testConfig()
	cfg.AccountFailoverLimit = 2
	db := newTestDB(t)
	reg := provider.NewRegistry()
	mp := &mockProvider{id: "mock", order: []string{"a1", "a2", "a3"}}
	calls := 0
	mp.open = func(req *model.ChatRequest, acct *model.AccountRef) (model.ChatStream, error) {
		calls++
		return nil, model.NewAPIError(http.StatusBadGateway, "upstream_error", "same boom")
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
	if calls != 3 {
		t.Fatalf("expected failover across accounts within limit (3 calls), got %d", calls)
	}
}

func TestModelsCooldownRestoreAndProviderFilter(t *testing.T) {
	cfg := testConfig()
	db := newTestDB(t)
	now := time.Now().Unix()
	payload := map[string]any{
		"groups": map[string]any{"ide": map[string]any{"models": []any{map[string]any{"config_name": "m1", "display_name": "M1"}}}},
	}
	raw, _ := json.Marshal(payload)
	if _, err := db.Write().Exec("INSERT INTO model_catalog_snapshot(scope,payload,fetched_at,account_id) VALUES(?,?,?,?)", "ide", string(raw), now, "a1"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Write().Exec("INSERT INTO accounts(id,user_id,label,status,status_reason,cooldown_until,concurrency_limit,model_requests_enabled,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
		"a1", "u1", "A", "cooldown", "boom", now-10, 2, 1, now, now); err != nil {
		t.Fatal(err)
	}
	reg := provider.NewRegistry()
	_ = reg.Register(trae.NewProvider(cfg, db))
	g := New(cfg, db, reg, nil)
	mux := http.NewServeMux()
	g.Routes(mux)
	getModels := func(query string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("GET", "/v1/models"+query, nil)
		req.Header.Set("Authorization", "Bearer sk-static")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}
	rec := getModels("")
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var status, reason string
	var cooldown *int64
	if err := db.Read().QueryRow("SELECT status, status_reason, cooldown_until FROM accounts WHERE id = 'a1'").Scan(&status, &reason, &cooldown); err != nil {
		t.Fatal(err)
	}
	if status != "active" || reason != "" || (cooldown != nil && *cooldown != 0) {
		t.Fatalf("cooldown should be persisted as active: status=%s reason=%q cooldown=%v", status, reason, cooldown)
	}
	// provider 过滤
	filtered := getModels("?provider=other")
	if filtered.Code != http.StatusOK {
		t.Fatalf("filtered status=%d body=%s", filtered.Code, filtered.Body.String())
	}
	var resp struct {
		Data []map[string]any `json:"data"`
	}
	_ = json.Unmarshal(filtered.Body.Bytes(), &resp)
	if len(resp.Data) != 0 {
		t.Fatalf("provider=other should return empty list: %+v", resp.Data)
	}
	matched := getModels("?provider=trae")
	resp.Data = nil
	_ = json.Unmarshal(matched.Body.Bytes(), &resp)
	if len(resp.Data) == 0 {
		t.Fatal("provider=trae should return models")
	}
}

func TestTruncatedEventPropagatesToUsage(t *testing.T) {
	cfg := testConfig()
	db := newTestDB(t)
	reg := provider.NewRegistry()
	mp := &mockProvider{id: "mock", order: []string{"a1"}}
	mp.open = func(req *model.ChatRequest, acct *model.AccountRef) (model.ChatStream, error) {
		return &mockStream{events: []model.ChatEvent{
			{Type: model.EventTextDelta, Text: "hi"},
			{Type: model.EventFinish, FinishReason: "stop", Truncated: true},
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
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	row := waitUsageRow(t, db, rec.Header().Get("X-Request-Id"))
	if asInt64(row["truncated"]) != 1 {
		t.Fatalf("truncated should be recorded: %+v", row)
	}
}

func TestExplicitAccountOverridesPoolBinding(t *testing.T) {
	cfg := testConfig()
	db := newTestDB(t)
	now := time.Now().Unix()
	token := "sk-pool-key"
	if _, err := db.Write().Exec(`INSERT INTO api_keys(id,name,key_hash,scopes,allowed_ips,pool_id,quota_tokens,quota_requests,used_tokens,used_requests,created_at,updated_at,expires_at,disabled)
		VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)`, "k1", "pool", security.HashToken(token), "chat,models", "", "pool-1", 0, 0, 0, 0, now, now, now+3600, 0); err != nil {
		t.Fatal(err)
	}
	reg := provider.NewRegistry()
	mp := &mockProvider{id: "mock", order: []string{"a1", "a2"}}
	mp.open = func(req *model.ChatRequest, acct *model.AccountRef) (model.ChatStream, error) {
		return &mockStream{events: []model.ChatEvent{{Type: model.EventTextDelta, Text: "ok"}, {Type: model.EventFinish, FinishReason: "stop"}}}, nil
	}
	_ = reg.Register(mp)
	g := New(cfg, db, reg, nil)
	mux := http.NewServeMux()
	g.Routes(mux)
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"mock/test","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("x-api-key", token)
	req.Header.Set("x-account-id", "a2")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("X-Trae-Account-Id") != "a2" {
		t.Fatalf("status=%d account=%s body=%s", rec.Code, rec.Header().Get("X-Trae-Account-Id"), rec.Body.String())
	}
	mp.mu.Lock()
	policy := mp.lastPolicy
	mp.mu.Unlock()
	if policy.PoolID != "" || len(policy.AllowedAccounts) != 1 || policy.AllowedAccounts[0] != "a2" {
		t.Fatalf("explicit account should clear pool binding: %+v", policy)
	}
}

// TestAllowedAccountsAppliesToAllProviders 断言 Key 的账号绑定会传给所有后端，
// 各后端按自己的账号 ID 套用白名单。
func TestAllowedAccountsAppliesToAllProviders(t *testing.T) {
	cfg := testConfig()
	db := newTestDB(t)
	now := time.Now().Unix()
	token := "sk-allowed-key"
	if _, err := db.Write().Exec(`INSERT INTO api_keys(id,name,key_hash,scopes,allowed_ips,allowed_accounts,pool_id,quota_tokens,quota_requests,used_tokens,used_requests,created_at,updated_at,expires_at,disabled)
		VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`, "k1", "allowed", security.HashToken(token), "chat,models", "", "a2", "", 0, 0, 0, 0, now, now, now+3600, 0); err != nil {
		t.Fatal(err)
	}
	reg := provider.NewRegistry()
	mp := &mockProvider{id: "mock", order: []string{"a1", "a2"}}
	mp.open = func(req *model.ChatRequest, acct *model.AccountRef) (model.ChatStream, error) {
		return &mockStream{events: []model.ChatEvent{{Type: model.EventTextDelta, Text: "ok"}, {Type: model.EventFinish, FinishReason: "stop"}}}, nil
	}
	_ = reg.Register(mp)
	g := New(cfg, db, reg, nil)
	mux := http.NewServeMux()
	g.Routes(mux)
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"mock/test","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("X-Trae-Account-Id") != "a2" {
		t.Fatalf("status=%d account=%s body=%s", rec.Code, rec.Header().Get("X-Trae-Account-Id"), rec.Body.String())
	}
	mp.mu.Lock()
	policy := mp.lastPolicy
	mp.mu.Unlock()
	if len(policy.AllowedAccounts) != 1 || policy.AllowedAccounts[0] != "a2" {
		t.Fatalf("provider must receive account binding: %+v", policy)
	}
}

func TestModelOutputErrorsNotAccountFault(t *testing.T) {
	// 这些错误码由后端转译层（如 Trae）产出：属于模型输出问题，不惩罚账号、不换号。
	for _, code := range []string{"tool_required", "reasoning_only", "tool_call_failed", "unrecognized_tool_call", "empty_response"} {
		t.Run(code, func(t *testing.T) {
			err := model.NewAPIError(http.StatusBadGateway, code, code)
			fault := false
			err.AccountFault = &fault
			if !isModelOutputFaultCode(err) {
				t.Fatalf("%s must be a model output fault", code)
			}
			if shouldReportFailure(err) {
				t.Fatalf("%s must not report account failure", code)
			}
			if shouldFailoverAPI(err) {
				t.Fatalf("%s must not failover to another account", code)
			}
		})
	}
}

func TestConversationFamilyPassedToProvider(t *testing.T) {
	cfg := testConfig()
	db := newTestDB(t)
	reg := provider.NewRegistry()
	mp := &mockProvider{id: "mock", order: []string{"a1"}}
	var mu sync.Mutex
	families := []string{}
	convs := []string{}
	headers := []*http.Header{}
	mp.open = func(req *model.ChatRequest, acct *model.AccountRef) (model.ChatStream, error) {
		mu.Lock()
		families = append(families, req.ConversationFamily)
		convs = append(convs, req.ConversationID)
		mu.Unlock()
		return &mockStream{events: []model.ChatEvent{
			{Type: model.EventTextDelta, Text: "ok"},
			{Type: model.EventFinish, FinishReason: "stop"},
		}}, nil
	}
	_ = reg.Register(mp)
	g := New(cfg, db, reg, nil)
	mux := http.NewServeMux()
	g.Routes(mux)
	for _, modelName := range []string{"mock/test", "mock/other"} {
		body := `{"model":"` + modelName + `","messages":[{"role":"user","content":"hi"}]}`
		req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer sk-static")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("model=%s status=%d body=%s", modelName, rec.Code, rec.Body.String())
		}
		h := rec.Header()
		headers = append(headers, &h)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(families) != 2 || families[0] == "" || families[0] != families[1] {
		t.Fatalf("conversation family mismatch: %+v", families)
	}
	// 隐式会话键不再包含模型名：切换模型后同一对话仍落在同一会话键上，才能接上同一服务端会话。
	if len(convs) != 2 || convs[0] == "" || convs[0] != convs[1] {
		t.Fatalf("implicit conversation key should be model-independent: %+v", convs)
	}
	// 响应头 X-Trae-Conversation-Id 必须回传网关实际使用的会话键（隐式会话下即 conversationKey）。
	if got := headers[0].Get("X-Trae-Conversation-Id"); got != convs[0] {
		t.Fatalf("X-Trae-Conversation-Id=%q, want conversation key %q", got, convs[0])
	}
}

func TestImageScopePassedToProvider(t *testing.T) {
	cfg := testConfig()
	db := newTestDB(t)
	reg := provider.NewRegistry()
	mp := &mockProvider{id: "mock", order: []string{"a1"}}
	var mu sync.Mutex
	scopes := []string{}
	convs := []string{}
	mp.open = func(req *model.ChatRequest, acct *model.AccountRef) (model.ChatStream, error) {
		mu.Lock()
		scopes = append(scopes, req.ImageScope)
		convs = append(convs, req.ConversationID)
		mu.Unlock()
		return &mockStream{events: []model.ChatEvent{
			{Type: model.EventTextDelta, Text: "ok"},
			{Type: model.EventFinish, FinishReason: "stop"},
		}}, nil
	}
	_ = reg.Register(mp)
	g := New(cfg, db, reg, nil)
	mux := http.NewServeMux()
	g.Routes(mux)
	body := `{"model":"mock/test","messages":[{"role":"user","content":"hi"}]}`
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer sk-static")
	req.RemoteAddr = "203.0.113.9:12345"
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(scopes) != 1 || scopes[0] == "" {
		t.Fatalf("image scope not passed: %+v", scopes)
	}
	if scopes[0] == convs[0] {
		t.Fatalf("implicit session image scope should include client ip: scope=%s conv=%s", scopes[0], convs[0])
	}
}

type refreshMockProvider struct {
	*mockProvider
	calls int
}

func (p *refreshMockProvider) ForceRefreshToken(ctx context.Context, accountID string, force bool) (bool, error) {
	p.calls++
	return true, nil
}

func TestRefreshAccountTokenHonorsDisabledSwitch(t *testing.T) {
	cfg := testConfig()
	cfg.TokenRefreshEnabled = false
	mp := &refreshMockProvider{mockProvider: &mockProvider{id: "mock", order: []string{"a1"}}}
	g := &Gateway{cfg: cfg}
	if g.refreshAccountToken(context.Background(), mp, "a1") {
		t.Fatal("disabled switch must not refresh token")
	}
	if mp.calls != 0 {
		t.Fatalf("refresh called %d times while disabled", mp.calls)
	}
	cfg.TokenRefreshEnabled = true
	if !g.refreshAccountToken(context.Background(), mp, "a1") || mp.calls != 1 {
		t.Fatalf("enabled switch should refresh once: calls=%d", mp.calls)
	}
}

func TestModelsAggregateProviders(t *testing.T) {
	cfg := testConfig()
	db := newTestDB(t)
	now := time.Now().Unix()
	payload := map[string]any{
		"groups": map[string]any{"ide": map[string]any{"models": []any{map[string]any{"config_name": "trae-m", "display_name": "Trae M"}}}},
	}
	raw, _ := json.Marshal(payload)
	if _, err := db.Write().Exec("INSERT INTO model_catalog_snapshot(scope,payload,fetched_at,account_id) VALUES(?,?,?,?)", "ide", string(raw), now, "a1"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Write().Exec("INSERT INTO accounts(id,user_id,label,status,concurrency_limit,model_requests_enabled,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?)", "a1", "u1", "A", "active", 2, 1, now, now); err != nil {
		t.Fatal(err)
	}
	reg := provider.NewRegistry()
	if err := reg.Register(trae.NewProvider(cfg, db)); err != nil {
		t.Fatal(err)
	}
	xp := &mockProvider{
		id: "xhx", order: []string{"x1"},
		models: []model.Model{{
			ID: "x-model", Name: "X Model", Provider: "xhx",
			ContextWindow: 128000, MaxOutput: 8192, Multimodal: true, ToolsSupported: true,
			ReasoningLevels: []string{"low", "high"}, DefaultReasoningLevel: "low",
		}},
	}
	if err := reg.Register(xp); err != nil {
		t.Fatal(err)
	}
	g := New(cfg, db, reg, nil)
	mux := http.NewServeMux()
	g.Routes(mux)
	getModels := func(query string) []map[string]any {
		req := httptest.NewRequest("GET", "/v1/models"+query, nil)
		req.Header.Set("Authorization", "Bearer sk-static")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("query=%s status=%d body=%s", query, rec.Code, rec.Body.String())
		}
		var resp struct {
			Data []map[string]any `json:"data"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}
		return resp.Data
	}
	index := func(list []map[string]any) map[string]map[string]any {
		out := map[string]map[string]any{}
		for _, item := range list {
			out[anyString(item["id"])] = item
		}
		return out
	}
	all := index(getModels(""))
	if _, ok := all["ide-trae-m"]; !ok {
		t.Fatalf("missing trae model: %+v", all)
	}
	xm, ok := all["xhx-x-model"]
	if !ok {
		t.Fatalf("missing prefixed xhx model: %+v", all)
	}
	if anyString(xm["provider"]) != "xhx" || anyString(xm["owned_by"]) != "xhx" {
		t.Fatalf("xhx provider fields mismatch: %+v", xm)
	}
	if len(getModels("?provider=all")) != len(all) {
		t.Fatal("provider=all should return all models")
	}
	if got := index(getModels("?provider=xhx")); len(got) != 1 || got["xhx-x-model"] == nil {
		t.Fatalf("provider=xhx filter mismatch: %+v", got)
	}
	if got := index(getModels("?provider=trae")); len(got) != 1 || got["ide-trae-m"] == nil {
		t.Fatalf("provider=trae filter mismatch: %+v", got)
	}
	if got := getModels("?provider=other"); len(got) != 0 {
		t.Fatalf("provider=other should be empty: %+v", got)
	}
	// provider/model 前缀路由到对应 provider，并去掉路由前缀。
	var gotModel string
	xp.open = func(req *model.ChatRequest, acct *model.AccountRef) (model.ChatStream, error) {
		gotModel = req.Model
		return &mockStream{events: []model.ChatEvent{
			{Type: model.EventTextDelta, Text: "ok"},
			{Type: model.EventFinish, FinishReason: "stop"},
		}}, nil
	}
	chatReq := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"xhx-x-model","messages":[{"role":"user","content":"hi"}]}`))
	chatReq.Header.Set("Authorization", "Bearer sk-static")
	chatRec := httptest.NewRecorder()
	mux.ServeHTTP(chatRec, chatReq)
	if chatRec.Code != http.StatusOK || gotModel != "x-model" {
		t.Fatalf("provider routing failed: status=%d model=%q body=%s", chatRec.Code, gotModel, chatRec.Body.String())
	}
	// 兼容旧 provider/model 前缀写法。
	gotModel = ""
	chatReq = httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"xhx/x-model","messages":[{"role":"user","content":"hi"}]}`))
	chatReq.Header.Set("Authorization", "Bearer sk-static")
	chatRec = httptest.NewRecorder()
	mux.ServeHTTP(chatRec, chatReq)
	if chatRec.Code != http.StatusOK || gotModel != "x-model" {
		t.Fatalf("legacy provider routing failed: status=%d model=%q body=%s", chatRec.Code, gotModel, chatRec.Body.String())
	}
}

func TestAutoUpdateTracksRequestActivity(t *testing.T) {
	cfg := testConfig()
	cfg.AutoUpdate = true
	db := newTestDB(t)
	oldInterval := requestActivityInterval
	requestActivityInterval = 20 * time.Millisecond
	t.Cleanup(func() { requestActivityInterval = oldInterval })

	reg := provider.NewRegistry()
	mp := &mockProvider{id: "mock", order: []string{"a1"}}
	started := make(chan struct{})
	release := make(chan struct{})
	mp.open = func(req *model.ChatRequest, acct *model.AccountRef) (model.ChatStream, error) {
		close(started)
		<-release
		return &mockStream{events: []model.ChatEvent{
			{Type: model.EventTextDelta, Text: "ok"},
			{Type: model.EventFinish, FinishReason: "stop"},
		}}, nil
	}
	_ = reg.Register(mp)
	g := New(cfg, db, reg, nil)
	mux := http.NewServeMux()
	g.Routes(mux)
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"mock/test","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer sk-static")
	rec := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		mux.ServeHTTP(rec, req)
		close(done)
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("request did not reach provider")
	}
	if idle := update.IdleSeconds(context.Background(), db); idle > 2 {
		t.Fatalf("request start idle = %f, want ~0", idle)
	}

	// 模拟长流式请求已持续 120 秒：进行中刷新应把最近请求时间拉回当前。
	stale := fmt.Sprintf("%.6f", float64(time.Now().Add(-120*time.Second).UnixNano())/1e9)
	if err := db.SetSetting(context.Background(), update.LastRequestKey, stale); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	refreshed := false
	for time.Now().Before(deadline) {
		if idle := update.IdleSeconds(context.Background(), db); idle < 2 {
			refreshed = true
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !refreshed {
		t.Fatal("in-progress request activity was not refreshed")
	}

	close(release)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("request did not finish")
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	rawAfterStop, ok, err := db.GetSetting(context.Background(), update.LastRequestKey)
	if err != nil || !ok {
		t.Fatalf("setting after stop: %v ok=%v", err, ok)
	}
	if idle := update.IdleSeconds(context.Background(), db, time.Now().Add(120*time.Second)); idle < 100 {
		t.Fatalf("after request end idle = %f, want >=100", idle)
	}
	time.Sleep(3 * requestActivityInterval)
	rawLater, _, _ := db.GetSetting(context.Background(), update.LastRequestKey)
	if rawLater != rawAfterStop {
		t.Fatalf("activity goroutine kept writing after stop: %q -> %q", rawAfterStop, rawLater)
	}
}

func TestBuddyModelRateLimitDetachesUntilResetAndFailsOver(t *testing.T) {
	cfg := testConfig()
	db := newTestDB(t)
	reg := provider.NewRegistry()
	mp := &mockProvider{id: "buddy", order: []string{"b1", "b2"}}
	resetZone := time.FixedZone("UTC+8", 8*3600)
	resetAt := time.Now().Add(time.Hour).Truncate(time.Second)
	resetMsg := "您的使用量已超出频率限制，将在 " + resetAt.In(resetZone).Format("2006-01-02 15:04:05") + " UTC+8 重置，您也可以切换其他模型继续使用。"
	var calls []string
	mp.open = func(req *model.ChatRequest, acct *model.AccountRef) (model.ChatStream, error) {
		calls = append(calls, acct.ID)
		if acct.ID == "b1" {
			return nil, model.NewAPIError(http.StatusTooManyRequests, "6004", resetMsg)
		}
		return &mockStream{events: []model.ChatEvent{
			{Type: model.EventTextDelta, Text: "ok"},
			{Type: model.EventFinish, FinishReason: "stop"},
		}}, nil
	}
	if err := reg.Register(mp); err != nil {
		t.Fatal(err)
	}
	g := New(cfg, db, reg, nil)
	mux := http.NewServeMux()
	g.Routes(mux)
	t.Cleanup(func() {
		detachedState.Lock()
		delete(detachedState.items, "b1")
		detachedState.Unlock()
	})
	post := func(modelName string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"`+modelName+`","messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("Authorization", "Bearer sk-static")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}
	rec := post("buddy-deepseek-v4.1-flash")
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	if len(calls) != 2 || calls[0] != "b1" || calls[1] != "b2" {
		t.Fatalf("calls=%v, want b1 then b2", calls)
	}
	if len(mp.failures) != 0 {
		t.Fatalf("buddy model rate limit must not report account failure: %+v", mp.failures)
	}
	wantUntil := resetAt.Unix()
	detachedState.Lock()
	gotUntil := detachedState.items["b1"]["deepseek-v4.1-flash"]
	detachedState.Unlock()
	if gotUntil != wantUntil {
		t.Fatalf("detached until=%d, want %d", gotUntil, wantUntil)
	}
	if !isModelDetached("b1", "deepseek-v4.1-flash") {
		t.Fatal("b1 model should be detached")
	}
	if got := DetachedUntilFor("b1")["deepseek-v4.1-flash"]; got != wantUntil {
		t.Fatalf("DetachedUntilFor=%d, want %d", got, wantUntil)
	}

	// 同账号的其他模型不受影响，仍优先选 b1。
	calls = nil
	mp.open = func(req *model.ChatRequest, acct *model.AccountRef) (model.ChatStream, error) {
		calls = append(calls, acct.ID)
		return &mockStream{events: []model.ChatEvent{
			{Type: model.EventTextDelta, Text: "ok"},
			{Type: model.EventFinish, FinishReason: "stop"},
		}}, nil
	}
	if rec = post("buddy-other-model"); rec.Code != http.StatusOK {
		t.Fatalf("other model status=%d body=%s", rec.Code, rec.Body.String())
	}
	if len(calls) != 1 || calls[0] != "b1" {
		t.Fatalf("other model calls=%v, want b1", calls)
	}
}

func TestModelDetachedStatePersistsAcrossGatewayRestart(t *testing.T) {
	cfg := testConfig()
	db := newTestDB(t)
	reg := provider.NewRegistry()
	g := New(cfg, db, reg, nil)
	defer g.Close()
	until := time.Now().Add(time.Hour).Unix()
	noteModelDetachedUntil("p1", "persist-model", until)

	// 模拟进程重启：清空内存状态，再用同一数据库创建新网关。
	detachedState.Lock()
	detachedState.items = map[string]map[string]int64{}
	detachedState.db = nil
	detachedState.Unlock()
	g2 := New(cfg, db, reg, nil)
	defer g2.Close()
	if !isModelDetached("p1", "persist-model") {
		t.Fatal("detached model must be restored from database")
	}
	if got := DetachedModelsFor("p1"); len(got) != 1 || got[0] != "persist-model" {
		t.Fatalf("DetachedModelsFor=%v, want [persist-model]", got)
	}
	// 过期记录不应被恢复。
	if _, err := db.Write().Exec("INSERT INTO model_detached(account_id, model, until) VALUES(?,?,?)", "p2", "expired-model", time.Now().Add(-time.Minute).Unix()); err != nil {
		t.Fatal(err)
	}
	g3 := New(cfg, db, reg, nil)
	defer g3.Close()
	if isModelDetached("p2", "expired-model") {
		t.Fatal("expired detached model must not be restored")
	}
}

// TestPoolBindingFallbackForProviderWithoutAccountBinding 断言未实现 AccountBinding 的后端
// （Buddy/Xhx）在 /v1/models?account_id= 场景下按本地账号表解析池内账号，不再误拒。
func TestPoolBindingFallbackForProviderWithoutAccountBinding(t *testing.T) {
	db := newTestDB(t)
	g := New(testConfig(), db, provider.NewRegistry(), nil)
	if _, err := db.Write().Exec(
		"INSERT INTO xhx_accounts(uid, nickname, pool_id) VALUES(?,?,?),(?,?,?)",
		"x1", "x1", "pool-x", "x2", "x2", "",
	); err != nil {
		t.Fatalf("insert xhx accounts: %v", err)
	}
	auth := &Auth{ServiceBackend: "xhx", PoolID: "pool-x"}
	allowed := g.allowedAccountSet(context.Background(), auth, "xhx")
	if allowed == nil || !allowed["x1"] || allowed["x2"] {
		t.Fatalf("allowedAccountSet = %v, want only x1", allowed)
	}
}
