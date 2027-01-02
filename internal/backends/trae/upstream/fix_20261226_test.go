package upstream

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/core/config"
)

var (
	traceparentRe     = regexp.MustCompile(`^00-[0-9a-f]{32}-[0-9a-f]{16}-01$`)
	requestIDUUIDRe   = regexp.MustCompile(`^req_[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	traeRequestID24Re = regexp.MustCompile(`^req_[0-9a-f]{24}$`)
)

func TestV3NativeHeadersMatchRound3Capture(t *testing.T) {
	clearHeaderEnv(t)
	cfg := &config.Config{IDEVersion: "3.4.46"}
	ep := DefaultEndpoints()
	device := account.DeviceProfile{DeviceID: "dev", MachineID: "machine", DeviceModel: "82RC", OSName: "windows"}
	headers := nativeHeadersForPath(context.Background(), cfg, ep, "tok", "uid", device, "pin", 100, 100000, NativeCreatePath)
	checks := map[string]string{
		"accept":                        "*/*",
		"x-bridge-transport":            "aha",
		"x-trae-exec-review-capability": "exec_review_v1",
		"referer":                       "https://trae-api-cn.mchost.guru/api/agent/v3/create_agent_task",
		"x-ahanet-timeout":              "86400",
		"x-app-version":                 "3.4.46",
		"x-ide-version-code":            "20261224",
		"x-app-version-code":            "20261224",
		"package-type":                  "stable_cn",
		"x-lgw-req-sdk-type":            "3",
		"x-lscbd-aid":                   "787976",
		"x-lscbd-platform":              "windows",
		"x-ss-dp":                       "787976",
		"x-user-region":                 "CN",
		"x-harness":                     "1",
		"x-agent-host-type":             "0",
		"user-agent":                    "TraeClient/TTNet",
	}
	for key, want := range checks {
		if headers[key] != want {
			t.Fatalf("V3 header %s = %q, want %q", key, headers[key], want)
		}
	}
	for _, removed := range []string{"x-ide-function", "x-plugin-channel", "request-traffic-type", "connection"} {
		if v, ok := headers[removed]; ok {
			t.Fatalf("V3 header %s should be absent, got %q", removed, v)
		}
	}
	if headers["sec-fetch-dest"] != "empty" || headers["sec-fetch-mode"] != "no-cors" || headers["sec-fetch-site"] != "none" || len(headers["x-tt-trace-id"]) != 55 {
		t.Fatalf("V3 trace/sec-fetch headers mismatch: sec=%v/%v/%v tt=%q", headers["sec-fetch-dest"], headers["sec-fetch-mode"], headers["sec-fetch-site"], headers["x-tt-trace-id"])
	}
	if !traceparentRe.MatchString(headers["traceparent"]) {
		t.Fatalf("traceparent = %q", headers["traceparent"])
	}
	if wantFlow := "04-" + strings.TrimPrefix(headers["traceparent"], "00-"); headers["x-flow-traceparent"] != wantFlow {
		t.Fatalf("x-flow-traceparent = %q, want %q (shared trace/span)", headers["x-flow-traceparent"], wantFlow)
	}
	reqID := headers["x-request-id"]
	if len(reqID) != 40 || !requestIDUUIDRe.MatchString(reqID) {
		t.Fatalf("x-request-id = %q (len %d), want req_+UUID len 40", reqID, len(reqID))
	}
	traeReqID := headers["x-trae-request-id"]
	if len(traeReqID) != 28 || !traeRequestID24Re.MatchString(traeReqID) {
		t.Fatalf("x-trae-request-id = %q (len %d), want req_+24hex len 28", traeReqID, len(traeReqID))
	}

	commit := nativeHeadersForPath(context.Background(), cfg, ep, "tok", "uid", device, "pin", 100, 100000, NativeCommitPath)
	if commit["x-ahanet-timeout"] != "86400" {
		t.Fatalf("commit x-ahanet-timeout = %q, want 86400", commit["x-ahanet-timeout"])
	}
	// round4 工具轮动态实测：commit_toolcall_result 也携带 req_+24hex。
	if got := commit["x-trae-request-id"]; len(got) != 28 || !traeRequestID24Re.MatchString(got) {
		t.Fatalf("commit x-trae-request-id = %q (len %d), want req_+24hex len 28", got, len(got))
	}
	llmUtils := nativeHeadersForPath(context.Background(), cfg, ep, "tok", "uid", device, "pin", 100, 100000, "/api/agent/v3/llm_utils_chat")
	if llmUtils["x-ahanet-timeout"] != "86400" {
		t.Fatalf("llm_utils_chat x-ahanet-timeout = %q, want 86400", llmUtils["x-ahanet-timeout"])
	}
	if v, ok := llmUtils["x-trae-request-id"]; ok {
		t.Fatalf("llm_utils_chat should not send x-trae-request-id, got %q", v)
	}

	query := nativeHeadersForPath(context.Background(), cfg, ep, "tok", "uid", device, "pin", 100, 100000, "/api/agent/v3/query_history_state")
	if v, ok := query["x-ahanet-timeout"]; ok {
		t.Fatalf("query_history_state should not send x-ahanet-timeout, got %q", v)
	}
	if v, ok := query["x-trae-request-id"]; ok {
		t.Fatalf("query_history_state should not send x-trae-request-id, got %q", v)
	}
}

func TestV5NativeHeadersUseV3Shape(t *testing.T) {
	clearHeaderEnv(t)
	cfg := &config.Config{IDEVersion: "3.4.46"}
	ep := DefaultEndpoints()
	device := account.DeviceProfile{DeviceID: "dev", MachineID: "machine"}
	headers := nativeHeadersForPath(context.Background(), cfg, ep, "tok", "uid", device, "pin", 100, 100000, "/api/agent/v5/generate")
	checks := map[string]string{
		"accept":                        "*/*",
		"x-bridge-transport":            "aha",
		"x-trae-exec-review-capability": "exec_review_v1",
		"referer":                       "https://trae-api-cn.mchost.guru/api/agent/v5/generate",
		"x-ahanet-timeout":              "86400",
		"user-agent":                    "TraeClient/TTNet",
		"authorization":                 "Cloud-IDE-JWT tok",
		"x-ide-token":                   "tok",
	}
	for key, want := range checks {
		if headers[key] != want {
			t.Fatalf("V5 header %s = %q, want %q", key, headers[key], want)
		}
	}
	for _, removed := range []string{"x-ide-function", "x-plugin-channel", "request-traffic-type", "x-cloudide-token"} {
		if v, ok := headers[removed]; ok {
			t.Fatalf("V5 header %s should be absent, got %q", removed, v)
		}
	}
	if got := headers["x-request-id"]; !requestIDUUIDRe.MatchString(got) {
		t.Fatalf("V5 x-request-id = %q, want req_+UUID", got)
	}
	if !traceparentRe.MatchString(headers["traceparent"]) || len(headers["x-tt-trace-id"]) != 55 {
		t.Fatalf("V5 trace headers mismatch: traceparent=%q x-tt-trace-id=%q", headers["traceparent"], headers["x-tt-trace-id"])
	}
}

func TestV5StreamWireHeadersMatchV3(t *testing.T) {
	clearHeaderEnv(t)
	var got http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: turn_completion\ndata: {\"task_id\":\"t1\"}\n\n")
	}))
	defer srv.Close()

	cfg := &config.Config{IDEVersion: "3.4.46", ModelGateway: srv.URL, UsageAPIHost: srv.URL}
	device := account.DeviceProfile{DeviceID: "dev", MachineID: "machine"}
	ctx, scopeKey := withNativeRequestScope(context.Background())
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	defer nativeRequestIDs.Delete(scopeKey)

	events, closeFn, err := NativeStream(ctx, srv.Client(), cfg, DefaultEndpoints(), "tok", "uid", device, map[string]any{"a": 1}, V5GeneratePath, 0)
	if err != nil {
		t.Fatalf("NativeStream: %v", err)
	}
	defer closeFn()
	for range events {
	}
	if got == nil {
		t.Fatal("server did not receive V5 stream request")
	}
	if got.Get("Accept") != "*/*" || got.Get("x-bridge-transport") != "aha" || got.Get("User-Agent") != "TraeClient/TTNet" {
		t.Fatalf("V5 wire base headers mismatch: accept=%q bridge=%q ua=%q", got.Get("Accept"), got.Get("x-bridge-transport"), got.Get("User-Agent"))
	}
	for _, k := range []string{"x-ide-function", "x-plugin-channel", "request-traffic-type", "x-cloudide-token"} {
		if v := got.Get(k); v != "" {
			t.Fatalf("V5 wire should not send %s, got %q", k, v)
		}
	}
	if got.Get("Authorization") != "Cloud-IDE-JWT tok" || got.Get("x-ide-token") != "tok" {
		t.Fatalf("V5 wire auth headers mismatch")
	}
	if reqID := got.Get("x-trae-request-id"); !traeRequestID24Re.MatchString(reqID) {
		t.Fatalf("V5 wire x-trae-request-id = %q, want req_+24hex", reqID)
	}
	if stored, ok := nativeRequestIDs.Load(scopeKey); !ok || stored.(string) != got.Get("x-trae-request-id") {
		t.Fatalf("nativeRequestIDs should record wire x-trae-request-id, got %v", stored)
	}
}

func TestV5RunContextToolListPassesRiskMinimum(t *testing.T) {
	rc := v5BuildRunContext(&ResolvedModel{ConfigName: "cfg"}, nil, "")
	caps := rc["capabilities"].(map[string]any)
	list, ok := caps["available_tool_list"].([]string)
	if !ok || len(list) < 10 {
		t.Fatalf("V5 available_tool_list must have >=10 items to pass risk check, got len=%d", len(list))
	}
	seen := map[string]bool{}
	for _, n := range list {
		seen[n] = true
	}
	if !seen[V5SearchTool] || !seen[V5DeferTool] || seen["Read"] || seen["Shell"] {
		t.Fatalf("V5 available_tool_list should include ToolSearch/Defer without bare builtins: ToolSearch=%v Defer=%v Read=%v Shell=%v", seen[V5SearchTool], seen[V5DeferTool], seen["Read"], seen["Shell"])
	}
}

func TestHTTP403With4011MappedToRateLimitNotAccountFault(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, `{"code":4011,"message":"access_rejected [U002]"}`)
	}))
	defer srv.Close()
	cfg := &config.Config{IDEVersion: "3.4.46", ModelGateway: srv.URL, UsageAPIHost: srv.URL}
	_, _, err := NativeStream(context.Background(), srv.Client(), cfg, DefaultEndpoints(), "tok", "uid", account.DeviceProfile{DeviceID: "dev"}, map[string]any{"x": 1}, V5GeneratePath, 0)
	if err == nil {
		t.Fatal("expected error from 403 response")
	}
	var ue *UpstreamError
	if !errors.As(err, &ue) {
		t.Fatalf("expected UpstreamError, got %T: %v", err, err)
	}
	if ue.Status != http.StatusTooManyRequests || ue.AccountFault || ue.Code != "4011" {
		t.Fatalf("4011 over HTTP 403 should be 429 non-account-fault, got status=%d fault=%v code=%q", ue.Status, ue.AccountFault, ue.Code)
	}
}

func TestModelCatalogEndpointHeaders(t *testing.T) {
	clearHeaderEnv(t)
	ep := DefaultEndpoints()
	device := account.DeviceProfile{DeviceID: "dev", MachineID: "machine", DeviceModel: "82RC", CPU: "Intel", OSName: "windows"}

	detail := detailParamHeaders(ep, "tok", "uid", device, "cue_builder")
	if detail["X-Ide-Version-Code"] != "20260212" {
		t.Fatalf("detail X-Ide-Version-Code = %q, want 20260212", detail["X-Ide-Version-Code"])
	}
	if v, ok := detail["X-App-Version-Code"]; ok {
		t.Fatalf("detail should not send X-App-Version-Code, got %q", v)
	}
	if detail["X-Plugin-Channel"] != "icube-ai" || detail["Accept"] != "*/*" {
		t.Fatalf("detail plugin/accept = %q/%q", detail["X-Plugin-Channel"], detail["Accept"])
	}
	if detail["User-Agent"] != DesktopUA {
		t.Fatalf("detail UA = %q, want Electron %q", detail["User-Agent"], DesktopUA)
	}
	for _, removed := range []string{"X-Ide-Function", "request-traffic-type", "X-App-Version", "X-Ide-Version", "X-Ide-Version-Type"} {
		if v, ok := detail[removed]; ok {
			t.Fatalf("detail header %s should be absent, got %q", removed, v)
		}
	}
	if detail["x-ss-dp"] != "787976" || detail["package-type"] != "stable_cn" {
		t.Fatalf("detail sdk headers = %#v", detail)
	}
	if detail["X-Os-Version"] != "Windows%2011%20Pro" || len(detail["x-tt-trace-id"]) != 55 || detail["sec-fetch-mode"] != "no-cors" {
		t.Fatalf("detail os/trace/fetch headers = os:%q tt:%q sec:%q", detail["X-Os-Version"], detail["x-tt-trace-id"], detail["sec-fetch-mode"])
	}

	batch := batchDetailHeaders(ep, "tok", "uid", device)
	if batch["X-App-Version-Code"] != "20261224" || batch["X-Ide-Version-Code"] != "20261224" {
		t.Fatalf("batch version codes = %q/%q", batch["X-App-Version-Code"], batch["X-Ide-Version-Code"])
	}
	if batch["x-harness"] != "1" || batch["x-agent-host-type"] != "0" || batch["x-bridge-transport"] != "aha" || batch["x-user-region"] != "CN" || batch["x-ss-dp"] != "787976" {
		t.Fatalf("batch headers = %#v", batch)
	}
	if batch["User-Agent"] != DefaultCloudUA {
		t.Fatalf("batch UA = %q, want %q", batch["User-Agent"], DefaultCloudUA)
	}
	for _, removed := range []string{"X-Ide-Function", "X-Plugin-Channel", "request-traffic-type"} {
		if v, ok := batch[removed]; ok {
			t.Fatalf("batch header %s should be absent, got %q", removed, v)
		}
	}
	if got := batch["X-Request-Id"]; len(got) != 40 || !requestIDUUIDRe.MatchString(got) {
		t.Fatalf("batch X-Request-Id = %q (len %d)", got, len(got))
	}
	if batch["x-requested-at-ms"] == "" {
		t.Fatal("batch x-requested-at-ms missing")
	}
	if batch["Referer"] != "https://trae-api-cn.mchost.guru/api/ide/v1/batch_get_detail_param" || len(batch["x-tt-trace-id"]) != 55 {
		t.Fatalf("batch referer/tt-trace headers = %q / %q", batch["Referer"], batch["x-tt-trace-id"])
	}
}

func TestCreditUsageRequest(t *testing.T) {
	clearHeaderEnv(t)
	type recorded struct {
		path    string
		body    map[string]any
		headers http.Header
	}
	var got []recorded
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		body := map[string]any{}
		_ = json.Unmarshal(raw, &body)
		got = append(got, recorded{path: r.URL.Path, body: body, headers: r.Header.Clone()})
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"code":0,"data":{}}`)
	}))
	defer srv.Close()
	opts := ActivityOptions{AuthHost: srv.URL, UsageAPIHost: srv.URL, IDEVersion: "3.4.44"}
	device := &account.DeviceProfile{DeviceID: "dev-1", DeviceModel: "82RC", CPU: "Intel", OSName: "windows", MachineID: "machine-1"}

	if res := CreditUsage(context.Background(), srv.Client(), opts, "tok", device); !res.OK {
		t.Fatalf("CreditUsage = %+v", res)
	}
	credit := got[0]
	if credit.headers.Get("X-Device-Id") != "" || credit.headers.Get("X-User-Region") != "CN" || credit.headers.Get("App-Version") != "3.4.44" {
		t.Fatalf("CreditUsage headers = %#v", credit.headers)
	}
	if credit.body["require_usage"] != true || credit.body["req_source"] != float64(1) {
		t.Fatalf("CreditUsage body = %#v", credit.body)
	}
}
