package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/many-mouth/many-mouth/internal/core/model"
	"github.com/many-mouth/many-mouth/internal/core/provider"
)

func TestReasoningAsContentMirror(t *testing.T) {
	cfg := testConfig()
	cfg.ReasoningAsContent = true
	db := newTestDB(t)
	reg := provider.NewRegistry()
	mp := &mockProvider{id: "mock", order: []string{"a1"}}
	mp.open = func(req *model.ChatRequest, acct *model.AccountRef) (model.ChatStream, error) {
		return &mockStream{events: []model.ChatEvent{
			{Type: model.EventReasoningDelta, Reasoning: "只有思考"},
			{Type: model.EventFinish, FinishReason: "stop"},
		}}, nil
	}
	_ = reg.Register(mp)
	g := New(cfg, db, reg, nil)
	mux := http.NewServeMux()
	g.Routes(mux)

	// 非流式
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"mock/test","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer sk-static")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var resp map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)
	msg := resp["choices"].([]any)[0].(map[string]any)["message"].(map[string]any)
	if msg["content"] != "只有思考" || msg["reasoning_content"] != "只有思考" {
		t.Fatalf("reasoning mirror mismatch: %+v", msg)
	}

	// 流式
	sreq := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"mock/test","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	sreq.Header.Set("Authorization", "Bearer sk-static")
	srec := httptest.NewRecorder()
	mux.ServeHTTP(srec, sreq)
	if !strings.Contains(srec.Body.String(), `"content":"只有思考"`) {
		t.Fatalf("stream missing mirrored content: %s", srec.Body.String())
	}

	// 带工具但只出思考：核心层不做裁决，照常镜像为正文（Trae 的 reasoning_only 由后端转译层产生）
	treq := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"mock/test","messages":[{"role":"user","content":"hi"}],"tools":[{"type":"function","function":{"name":"f","parameters":{"type":"object","properties":{}}}}]}`))
	treq.Header.Set("Authorization", "Bearer sk-static")
	trec := httptest.NewRecorder()
	mux.ServeHTTP(trec, treq)
	if trec.Code != http.StatusOK || !strings.Contains(trec.Body.String(), "只有思考") {
		t.Fatalf("expected reasoning mirrored without tool adjudication, got %d %s", trec.Code, trec.Body.String())
	}
}

func TestBillingEstimateAndCalibration(t *testing.T) {
	cfg := testConfig()
	db := newTestDB(t)
	g := New(cfg, db, nil, nil)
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
	// 一条超过窗口仍未结算的成功请求
	if _, err := db.Write().Exec(`INSERT INTO usage_events(request_id,api_key_id,account_id,model,endpoint,status,prompt_tokens,completion_tokens,total_tokens,first_token_ms,latency_ms,error,source_ip,client,reasoning_effort,context_window,cached_tokens,credits,conversation_key,tools_used,tool_calls,transport,truncated,billing_ok,billing_type,created_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		"req_est", "", "a1", "ide-deepseek-x", "/v1/chat/completions", 200, 1000, 500, 1500, 10, 20, "", "127.0.0.1", "api", "", 0, 0, 0, "conv", 0, 0, "raw", 0, 0, "unknown", now-120); err != nil {
		t.Fatal(err)
	}
	if n := g.estimateStaleCredits(context.Background(), 60); n != 1 {
		t.Fatalf("estimated count=%d", n)
	}
	row, err := queryRowMap(db.Read(), "SELECT * FROM usage_events WHERE request_id = 'req_est'")
	if err != nil {
		t.Fatal(err)
	}
	if asString(row["billing_type"]) != "estimated" || asInt64(row["billing_ok"]) != 0 || asFloat(row["credits"]) <= 0 {
		t.Fatalf("estimate row mismatch: %+v", row)
	}
	// 模型倍率：cost 2.0 * (570*1000 + 1600*500) * 1e-6 = 2.74
	if got := asFloat(row["credits"]); got < 2.7 || got > 2.8 {
		t.Fatalf("credits=%v want ~2.74", got)
	}

	// 校准：30 条真实账单样本
	for i := 0; i < 30; i++ {
		prompt := 10000 + i*137
		cached := (i*i*53 + i*11) % 2000
		completion := 500 + (i*i*97+i*13)%3000
		credits := 2.0 * (570*float64(prompt-cached) + 14*float64(cached) + 1600*float64(completion)) * 1e-6
		if _, err := db.Write().Exec(`INSERT INTO usage_events(request_id,api_key_id,account_id,model,endpoint,status,prompt_tokens,completion_tokens,total_tokens,first_token_ms,latency_ms,error,source_ip,client,reasoning_effort,context_window,cached_tokens,credits,conversation_key,tools_used,tool_calls,transport,truncated,billing_ok,billing_type,created_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
			"req_bill_"+string(rune('a'+i%26)), "", "a1", "ide-deepseek-x", "/v1/chat/completions", 200, prompt, completion, prompt+completion, 10, 20, "", "127.0.0.1", "api", "", 0, cached, credits, "conv", 0, 0, "raw", 0, 1, "bill", now-10); err != nil {
			t.Fatal(err)
		}
	}
	res := g.calibrateEstimateCoefficients(context.Background())
	if updated, _ := res["updated"].(bool); !updated {
		t.Fatalf("calibration failed: %+v", res)
	}
	coef := g.estimateCoefficients()
	if coef["a"] < 500 || coef["a"] > 650 || coef["b"] < 10 || coef["b"] > 20 || coef["c"] < 1500 || coef["c"] > 1700 {
		t.Fatalf("coef mismatch: %+v", coef)
	}
	median, _ := res["median_error"].(float64)
	within, _ := res["within_20pct"].(float64)
	if median > 10 || within < 90 {
		t.Fatalf("calibration metrics mismatch: median_error=%v within_20pct=%v", res["median_error"], res["within_20pct"])
	}
}

func TestTruncateStrKeepsUTF8(t *testing.T) {
	got := truncateStr("你好世界", 2)
	if got != "你好" || !utf8.ValidString(got) {
		t.Fatalf("truncateStr = %q valid=%v", got, utf8.ValidString(got))
	}
	if got := truncateStr("abcdef", 3); got != "abc" {
		t.Fatalf("truncateStr ascii = %q", got)
	}
	if got := truncateStr("短", 5); got != "短" {
		t.Fatalf("truncateStr short = %q", got)
	}
}

func TestMediaPublicBaseTrustProxyProto(t *testing.T) {
	cfg := testConfig()
	g := &Gateway{cfg: cfg}
	req := httptest.NewRequest("GET", "/v1/media/job1", nil)
	req.Host = "example.com"
	req.Header.Set("X-Forwarded-Proto", "https")
	if got := g.publicBase(req); got != "http://example.com" {
		t.Fatalf("untrusted forwarded proto should be ignored, got %q", got)
	}
	cfg.TrustProxy = true
	if got := g.publicBase(req); got != "https://example.com" {
		t.Fatalf("trusted https proto mismatch: %q", got)
	}
	req.Header.Set("X-Forwarded-Proto", "ftp")
	if got := g.publicBase(req); got != "http://example.com" {
		t.Fatalf("invalid proto should be ignored, got %q", got)
	}
	req.Header.Set("X-Forwarded-Proto", "http")
	if got := g.publicBase(req); got != "http://example.com" {
		t.Fatalf("trusted http proto mismatch: %q", got)
	}
}

func TestMediaUsageBillingTypes(t *testing.T) {
	cfg := testConfig()
	db := newTestDB(t)
	g := New(cfg, db, nil, nil)
	now := time.Now().Unix()
	g.recordMediaUsageOnce(context.Background(), map[string]any{
		"id": "job_ok", "kind": "video", "status": "succeeded", "model": "doubao-seedance-2-0-mini",
		"account_id": "a1", "api_key_id": "", "credits": 1.25, "billing_type": "observed",
		"created_at": now - 5, "finished_at": now,
	})
	g.recordMediaUsageOnce(context.Background(), map[string]any{
		"id": "job_fail", "kind": "image", "status": "failed", "error": "boom",
		"account_id": "a1", "credits": 0.0, "billing_type": "unknown",
		"created_at": now - 5, "finished_at": now,
	})
	row, err := queryRowMap(db.Read(), "SELECT * FROM usage_events WHERE request_id = 'job_ok'")
	if err != nil {
		t.Fatal(err)
	}
	if asString(row["billing_type"]) != "observed" || asInt64(row["billing_ok"]) != 1 || asInt64(row["status"]) != 200 {
		t.Fatalf("observed row mismatch: %+v", row)
	}
	row2, err := queryRowMap(db.Read(), "SELECT * FROM usage_events WHERE request_id = 'job_fail'")
	if err != nil {
		t.Fatal(err)
	}
	if asString(row2["billing_type"]) != "unknown" || asInt64(row2["status"]) != 500 {
		t.Fatalf("failed row mismatch: %+v", row2)
	}
	// 重复调用不重复记录
	g.recordMediaUsageOnce(context.Background(), map[string]any{"id": "job_ok", "kind": "video", "status": "succeeded", "credits": 1.25, "billing_type": "observed", "created_at": now - 5, "finished_at": now})
	var count int
	_ = db.Read().QueryRow("SELECT COUNT(*) FROM usage_events WHERE request_id = 'job_ok'").Scan(&count)
	if count != 1 {
		t.Fatalf("duplicate media usage count=%d", count)
	}
	_ = time.Now()
}

func TestParseRawExtrasOnlyKeepsTopLevelFields(t *testing.T) {
	raw := []byte(`{"model":"m","messages":[{"role":"user","content":"` + strings.Repeat("测", 1000) + `"}],"conversation_id":"conv-1","user":"u1","account_id":"acc-1","previous_response_id":"resp-1","store":false,"parallel_tool_calls":true,"unknown":"x"}`)
	extras := parseRawExtras(raw)
	if extras["conversation_id"] != "conv-1" || extras["user"] != "u1" || extras["account_id"] != "acc-1" || extras["previous_response_id"] != "resp-1" {
		t.Fatalf("extras = %#v", extras)
	}
	if v, ok := extras["store"].(bool); !ok || v {
		t.Fatalf("store = %#v", extras["store"])
	}
	if v, ok := extras["parallel_tool_calls"].(bool); !ok || !v {
		t.Fatalf("parallel_tool_calls = %#v", extras["parallel_tool_calls"])
	}
	if _, ok := extras["model"]; ok {
		t.Fatalf("unexpected field kept: %#v", extras["model"])
	}
	// 单个字段类型不符时，其余合法顶层字段仍应可用（走完整 map 回退）。
	mixed := parseRawExtras([]byte(`{"user":123,"conversation_id":"conv-2","account_id":"acc-2"}`))
	if mixed["conversation_id"] != "conv-2" || mixed["account_id"] != "acc-2" {
		t.Fatalf("fallback extras = %#v", mixed)
	}
}

func TestResponsesCustomToolsSkipsLargeInput(t *testing.T) {
	raw := []byte(`{"input":"` + strings.Repeat("x", 200000) + `","tools":[{"type":"custom","name":"apply_patch"},{"type":"function","name":"f"},{"type":"custom","name":" "}]}`)
	tools := responsesCustomTools(raw)
	if len(tools) != 1 || tools[0] != "apply_patch" {
		t.Fatalf("tools = %v", tools)
	}
}
