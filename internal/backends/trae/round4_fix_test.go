package trae

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/backends/trae/upstream"
	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/model"
)

func TestV3CommitNativeUnavailableFallsBackNoRetry(t *testing.T) {
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("boom"))
	}))
	defer server.Close()
	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{ModelGateway: server.URL, NativeTools: true, NativeRetries: 2}, db)
	p.billing = nil
	ctx := context.Background()
	turn := &upstream.NativeTurn{ConversationID: "conv-commit-fb", SessionID: "conv-commit-fb", TaskID: "task-1", RequestSeq: 2, Protocol: "v3"}
	req := &model.ChatRequest{ConversationID: "conv-commit-fb", RequestID: "req-commit-fb", Model: "ide-m"}
	acct := &model.AccountRef{ID: "acct-1", UserID: "user-1"}
	fallback := &fakeEventStream{events: []model.ChatEvent{{Type: model.EventTextDelta, Text: "fallback"}}}
	stream, ok := p.startNativeV3Stream(ctx, req, acct, "tok", account.DeviceProfile{DeviceID: "dev"}, "conv-commit-fb", "ide-m", turn, map[string]any{}, upstream.NativeCommitPath, true, nil, nil, 2, false, false, func() (model.ChatStream, error) {
		return fallback, nil
	}, nil)
	if !ok || stream != fallback {
		t.Fatalf("commit NativeUnavailable should fall back to text bridge: ok=%v stream=%v", ok, stream)
	}
	if hits.Load() != 1 {
		t.Fatalf("commit path must not retry: hits=%d want 1", hits.Load())
	}
}

func TestNativeRewriteStreamCallsBeforeReopen(t *testing.T) {
	order := []string{}
	inner := &fakeEventStream{events: []model.ChatEvent{{Type: model.EventError, Err: &model.APIError{Status: 502, Code: "reasoning_only", Message: "no tool"}}}}
	next := &fakeEventStream{events: []model.ChatEvent{{Type: model.EventTextDelta, Text: "ok"}}}
	s := &nativeRewriteStream{
		inner: inner, max: 2,
		beforeReopen: func() { order = append(order, "drop") },
		reopen: func(attempt int) (model.ChatStream, bool) {
			order = append(order, "reopen")
			return next, true
		},
	}
	ev, err := s.Next(context.Background())
	if err != nil || ev.Type != model.EventTextDelta || ev.Text != "ok" {
		t.Fatalf("rewrite event = %+v err=%v", ev, err)
	}
	if len(order) != 2 || order[0] != "drop" || order[1] != "reopen" {
		t.Fatalf("rewrite order = %#v, want drop before reopen", order)
	}
}

func TestNativeErrorFaultModelOutputCodes(t *testing.T) {
	for _, code := range []string{"tool_required", "reasoning_only", "tool_call_failed", "unrecognized_tool_call", "empty_response"} {
		if nativeErrorFault(map[string]any{}, code, "model output issue") {
			t.Fatalf("code %q must not be account fault", code)
		}
	}
	if !nativeErrorFault(map[string]any{}, "429", "rate limit") {
		t.Fatal("429 should remain account fault")
	}
}

func TestPlaygroundExplicitAccountKeepsInflight(t *testing.T) {
	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{}, db)
	ctx := context.Background()
	rec := addTestAccount(t, p, "user-pg", time.Now().Unix()+3600)
	payload := `{"groups":{"ide":{"models":[{"config_name":"m1","display_name":"M1","functions":["chat_v3"],"max_context":128000}]}}}`
	if _, err := db.Write().ExecContext(ctx,
		"INSERT INTO model_catalog_snapshot(scope, payload, fetched_at, account_id) VALUES('ide',?,?,?)",
		payload, time.Now().Unix(), rec.ID); err != nil {
		t.Fatalf("insert catalog: %v", err)
	}
	picked, err := p.PickAccount(ctx, &model.ChatRequest{Model: "ide-m1"}, model.PickPolicy{})
	if err != nil {
		t.Fatalf("pick: %v", err)
	}
	if picked.ID != rec.ID {
		t.Fatalf("picked %s, want %s", picked.ID, rec.ID)
	}
	defer p.ReleaseAccount(rec.ID)
	if got := p.Inflight(rec.ID); got != 1 {
		t.Fatalf("inflight after pick = %d, want 1", got)
	}
	_, err = p.PlaygroundChat(ctx, &model.ChatRequest{
		RequestID: "pg-explicit", Model: "ide-missing-model",
		Messages: []model.Message{{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "hi"}}}},
	}, rec.ID)
	if err == nil {
		t.Fatal("expected model_not_found error")
	}
	if got := p.Inflight(rec.ID); got != 1 {
		t.Fatalf("explicit playground path must not release router inflight: got %d want 1", got)
	}
}

func TestPlaygroundExplicitAccountReturnsUnwrappedStream(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "event: text_delta\ndata: {\"delta\":\"ok\"}\n\nevent: done\ndata: {}\n\n")
	}))
	defer server.Close()
	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{ModelGateway: server.URL}, db)
	ctx := context.Background()
	rec := addTestAccount(t, p, "user-pg-ok", time.Now().Unix()+3600)
	payload := `{"groups":{"ide":{"models":[{"config_name":"m1","display_name":"M1","provider_models":["m1"],"functions":["chat_v3"],"max_context":128000}]}}}`
	if _, err := db.Write().ExecContext(ctx,
		"INSERT INTO model_catalog_snapshot(scope, payload, fetched_at, account_id) VALUES('ide',?,?,?)",
		payload, time.Now().Unix(), rec.ID); err != nil {
		t.Fatalf("insert catalog: %v", err)
	}
	stream, err := p.PlaygroundChat(ctx, &model.ChatRequest{
		RequestID: "pg-explicit-ok", Model: "ide-m1", Stream: true,
		Messages: []model.Message{{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "hi"}}}},
	}, rec.ID)
	if err != nil {
		t.Fatalf("PlaygroundChat: %v", err)
	}
	if _, wrapped := stream.(*accountReleasingStream); wrapped {
		t.Fatal("explicit account playground must return stream directly")
	}
	_ = stream.Close()
	if got := p.Inflight(rec.ID); got != 0 {
		t.Fatalf("inflight = %d, want 0", got)
	}
}

func TestTestAccountReturnsIDEDetailConfigList(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Path, "get_detail_param") {
			_, _ = w.Write([]byte(`{"config_info_list":[{"config_name":"m1","usage":"chat_completion","model_detail_list":[{"model_name":"p1"}]}]}`))
			return
		}
		_, _ = w.Write([]byte(`{"data":{"list":[{"models":[{"config_name":"web-m1"}]}]}}`))
	}))
	defer server.Close()
	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{ModelGateway: server.URL}, db)
	ctx := context.Background()
	rec := addTestAccount(t, p, "user-test-acct", time.Now().Unix()+3600)
	result, err := p.TestAccount(ctx, rec.ID)
	if err != nil {
		t.Fatalf("TestAccount: %v", err)
	}
	ide, _ := result["ide"].(map[string]any)
	configs, ok := ide["configs"].([]map[string]any)
	if !ok || len(configs) != 1 {
		t.Fatalf("ide.configs = %#v, want list of 1 config", ide["configs"])
	}
	if configs[0]["config_name"] != "m1" {
		t.Fatalf("config_name = %#v", configs[0]["config_name"])
	}
	names, _ := configs[0]["model_names"].([]string)
	if len(names) != 1 || names[0] != "p1" {
		t.Fatalf("model_names = %#v", configs[0]["model_names"])
	}
}

func TestPlaygroundEmptyCatalogRefreshesBeforeResolve(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(r.URL.Path, "llm_raw_chat"):
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: text_delta\ndata: {\"delta\":\"ok\"}\n\nevent: done\ndata: {}\n\n")
		case strings.Contains(r.URL.Path, "/models"):
			_, _ = w.Write([]byte(`{"data":{"list":[{"function":"solo_agent_remote","models":[{"config_name":"web-m1"}]}]}}`))
		case strings.Contains(r.URL.Path, "batch_get_detail_param"):
			_, _ = w.Write([]byte(`{"function_configs":[{"function":"chat_v3","config_info_list":[{"usage":"chat_completion","config_name":"m1","model_detail_list":[{"model_name":"m1"}]}]},{"function":"solo_agent","config_info_list":[]},{"function":"builder_v3","config_info_list":[]}]}`))
		default:
			_, _ = w.Write([]byte(`{"config_info_list":[]}`))
		}
	}))
	defer server.Close()
	db := newTestDB(t)
	cfg := &config.Config{
		ModelGateway: server.URL, UsageAPIHost: server.URL,
		IDEVersionCode: "20261216"}
	p := newTestProvider(t, cfg, db)
	ctx := context.Background()
	rec := addTestAccount(t, p, "user-pg-catalog", time.Now().Unix()+3600)
	stream, err := p.PlaygroundChat(ctx, &model.ChatRequest{
		RequestID: "pg-empty-catalog", Model: "ide-m1", Stream: true,
		Messages: []model.Message{{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "hi"}}}},
	}, rec.ID)
	if err != nil {
		t.Fatalf("PlaygroundChat should refresh empty catalog first: %v", err)
	}
	_ = stream.Close()
	var count int
	if err := db.Read().QueryRowContext(ctx, "SELECT COUNT(*) FROM model_catalog_snapshot").Scan(&count); err != nil {
		t.Fatalf("count snapshot: %v", err)
	}
	if count == 0 {
		t.Fatal("catalog snapshot was not refreshed for empty playground catalog")
	}
}

func TestImportVersionsUseConfig(t *testing.T) {
	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{LoginAppVersion: "3.5.0", IDEVersion: "3.5.1", IDEVersionCode: "20270101"}, db)
	app, ide, code := p.importVersions()
	if app != "3.5.0" || ide != "3.5.1" || code != "20270101" {
		t.Fatalf("importVersions = %q/%q/%q", app, ide, code)
	}
}

type nativeFeedStep struct {
	name string
	data map[string]any
}

func runNativeChatStream(tr *upstream.Translator, steps []nativeFeedStep) []model.ChatEvent {
	s := &nativeChatStream{out: make(chan model.ChatEvent, 64)}
	for _, step := range steps {
		for _, ev := range tr.FeedEvent(step.name, step.data) {
			s.emit(ev)
		}
	}
	close(s.out)
	var out []model.ChatEvent
	for ev := range s.out {
		out = append(out, ev)
	}
	return out
}

func nativeTestSchemas() map[string]map[string]any {
	return map[string]map[string]any{
		"f": {"properties": map[string]any{
			"a": map[string]any{"type": "string"},
			"b": map[string]any{"type": "string"},
		}},
	}
}

func TestNativeChatStreamToolIndexStableSingleTool(t *testing.T) {
	tr := &upstream.Translator{ToolsExpected: true, StreamToolArgs: true, ToolSchemas: nativeTestSchemas()}
	events := runNativeChatStream(tr, []nativeFeedStep{
		{"tool_call_start", map[string]any{"tool_call": map[string]any{"id": "c1", "name": "f"}}},
		{"tool_call_params", map[string]any{"id": "c1", "name": "f", "params": map[string]any{"a": "he"}}},
		{"tool_call_params", map[string]any{"id": "c1", "name": "f", "params": map[string]any{"a": "hello"}}},
		{"tool_call_params", map[string]any{"id": "c1", "name": "f", "params": map[string]any{"a": "hello", "b": "wo"}}},
		{"tool_call_done", map[string]any{"id": "c1", "name": "f", "arguments": `{"a":"hello","b":"world"}`}},
		{"done", map[string]any{}},
	})
	var args strings.Builder
	sawStart := false
	for _, ev := range events {
		if ev.Type != model.EventToolCallDelta || ev.ToolCall == nil {
			continue
		}
		if ev.ToolCall.ID != "" {
			if ev.ToolCall.ID == "c1" {
				sawStart = true
			}
			if ev.ToolCall.Index != 0 {
				t.Fatalf("start %s index = %d, want 0", ev.ToolCall.ID, ev.ToolCall.Index)
			}
			continue
		}
		if ev.ToolCall.Index != 0 {
			t.Fatalf("argument fragment index = %d, want 0", ev.ToolCall.Index)
		}
		args.WriteString(ev.ToolCall.Arguments)
	}
	if !sawStart {
		t.Fatal("missing tool call start event")
	}
	if got := args.String(); got != `{"a":"hello","b":"world"}` {
		t.Fatalf("streamed arguments = %q, want complete JSON", got)
	}
}

func TestNativeChatStreamToolIndexStableMultipleTools(t *testing.T) {
	tr := &upstream.Translator{ToolsExpected: true, StreamToolArgs: true, ToolSchemas: nativeTestSchemas()}
	events := runNativeChatStream(tr, []nativeFeedStep{
		{"tool_call_start", map[string]any{"tool_call": map[string]any{"id": "c1", "name": "f"}}},
		{"tool_call_start", map[string]any{"tool_call": map[string]any{"id": "c2", "name": "f"}}},
		{"tool_call_params", map[string]any{"id": "c1", "name": "f", "params": map[string]any{"a": "x"}}},
		{"tool_call_params", map[string]any{"id": "c2", "name": "f", "params": map[string]any{"a": "y"}}},
		{"tool_call_done", map[string]any{"id": "c1", "name": "f", "arguments": `{"a":"x"}`}},
		{"tool_call_done", map[string]any{"id": "c2", "name": "f", "arguments": `{"a":"y"}`}},
		{"done", map[string]any{}},
	})
	starts := map[string]int{}
	args := map[int]*strings.Builder{}
	for _, ev := range events {
		if ev.Type != model.EventToolCallDelta || ev.ToolCall == nil {
			continue
		}
		tc := ev.ToolCall
		if tc.ID != "" {
			starts[tc.ID] = tc.Index
			continue
		}
		if args[tc.Index] == nil {
			args[tc.Index] = &strings.Builder{}
		}
		args[tc.Index].WriteString(tc.Arguments)
	}
	if starts["c1"] != 0 || starts["c2"] != 1 {
		t.Fatalf("start indexes = %#v, want c1=0 c2=1", starts)
	}
	if got := args[0].String(); got != `{"a":"x"}` {
		t.Fatalf("tool 0 arguments = %q", got)
	}
	if got := args[1].String(); got != `{"a":"y"}` {
		t.Fatalf("tool 1 arguments = %q", got)
	}
}

func TestNativeV5ErrorAPIErrorPreservesHTTPStatus(t *testing.T) {
	for _, status := range []int{401, 403, 429} {
		err := nativeV5ErrorAPIError(map[string]any{
			"code": "", "message": "native HTTP error", "status": status, "account_fault": true,
		})
		if err.Status != status {
			t.Fatalf("status = %d, want %d", err.Status, status)
		}
		if err.AccountFault == nil || !*err.AccountFault {
			t.Fatalf("account fault = %v, want true", err.AccountFault)
		}
	}
	for _, status := range []int{401, 403, 429} {
		if got := classifyNativeError("", fmt.Sprintf("native HTTP %d: boom", status)); got != status {
			t.Fatalf("classifyNativeError HTTP %d = %d", status, got)
		}
	}
}

func TestImageHistoryKeyClientIPScope(t *testing.T) {
	conv := "conv-1"
	a := imageHistoryKey(&model.ChatRequest{ConversationID: conv, ClientIP: "1.1.1.1"}, conv)
	b := imageHistoryKey(&model.ChatRequest{ConversationID: conv, ClientIP: "2.2.2.2"}, conv)
	if a == conv || b == conv || a == b {
		t.Fatalf("implicit image keys = %q/%q, want distinct and IP-scoped", a, b)
	}
	explicit := imageHistoryKey(&model.ChatRequest{
		ConversationID: conv, ConversationFamily: "explicit:" + conv, ClientIP: "1.1.1.1",
	}, conv)
	if explicit != conv {
		t.Fatalf("explicit image key = %q, want conversation key", explicit)
	}
	noIP := imageHistoryKey(&model.ChatRequest{ConversationID: conv}, conv)
	if noIP != conv {
		t.Fatalf("no-IP image key = %q, want conversation key", noIP)
	}
}

func TestV5FallbackStopsContextAndClearsSession(t *testing.T) {
	var stopHits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if strings.Contains(r.URL.Path, "/stop") {
			stopHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"code":0}`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: error\ndata: {\"code\":\"4001\",\"message\":\"param is invalid\"}\n\n")
	}))
	defer server.Close()
	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{
		ModelGateway: server.URL, NativeTools: true, NativeV5: true,
		NativeContinuation: true, NativeRetries: 0,
	}, db)
	p.billing = nil
	ctx := context.Background()
	convKey := "conv-v5-stop"
	if err := p.nativeSessions.Save(ctx, &upstream.NativeSession{
		ConversationKey: convKey, ConversationID: "conv-old", AccountID: "acct-1",
		Protocol: "v5", ContextID: "ctx-old", UserMessageID: "m-old",
		HistoryIDs: []string{"h1"}, Histories: []map[string]any{{"history_id": "h1"}},
		Pending: []map[string]any{{"id": "tc1", "name": "f", "v5_name": upstream.V5DeferTool}},
		Model:   "ide-m",
	}); err != nil {
		t.Fatalf("save native session: %v", err)
	}
	tool := model.Tool{Type: "function", Function: model.ToolFunctionDefinition{
		Name: "f", Parameters: []byte(`{"type":"object","properties":{}}`),
	}}
	req := &model.ChatRequest{
		RequestID: "req-v5-stop", ConversationID: convKey, Model: "ide-m",
		Tools: []model.Tool{tool},
		Messages: []model.Message{
			{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "hi"}}},
			{Role: model.RoleTool, ToolCallID: "tc1", Content: []model.ContentPart{{Type: "text", Text: "ok"}}},
		},
	}
	acct := &model.AccountRef{ID: "acct-1", UserID: "user-1"}
	stream, ok := p.openNativeV5Chat(ctx, req, acct, "tok", account.DeviceProfile{DeviceID: "dev"}, &upstream.ResolvedModel{ConfigName: "m1"}, nil)
	if ok || stream != nil {
		t.Fatalf("expected fallback failure, ok=%v stream=%v", ok, stream)
	}
	// 上游未产出本轮内容直接报错时不发 stop，避免误杀同上下文任务。
	if stopHits.Load() != 0 {
		t.Fatalf("rejected v5 turn stop hits = %d, want 0", stopHits.Load())
	}
	list, err := p.nativeSessions.List(ctx, convKey)
	if err != nil || len(list) != 0 {
		t.Fatalf("session list = %+v err=%v, want cleared", list, err)
	}
}

func TestNativeFailureDoesNotFallbackToText(t *testing.T) {
	var nativeHits, textHits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if strings.Contains(r.URL.Path, "llm_raw_chat") {
			textHits.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: text_delta\ndata: {\"delta\":\"ok\"}\n\nevent: done\ndata: {}\n\n")
			return
		}
		if strings.Contains(r.URL.Path, "/api/agent/") {
			nativeHits.Add(1)
		}
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, "not found")
	}))
	defer server.Close()
	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{ModelGateway: server.URL, NativeV5: false, NativeRetries: 0}, db)
	p.billing = nil
	ctx := context.Background()
	rec := addTestAccount(t, p, "user-native-cache", time.Now().Unix()+3600)
	insertTestCatalog(t, p, "m1")
	tool := model.Tool{Type: "function", Function: model.ToolFunctionDefinition{
		Name: "echo", Parameters: []byte(`{"type":"object","properties":{"text":{"type":"string"}}}`),
	}}
	acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}
	for i := 0; i < 2; i++ {
		req := &model.ChatRequest{
			RequestID: fmt.Sprintf("native-cache-%d", i), ConversationID: fmt.Sprintf("conv-nc-%d", i), Model: "ide-m1", Stream: true,
			Tools:    []model.Tool{tool},
			Messages: []model.Message{{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "hi"}}}},
		}
		stream, err := p.OpenChat(ctx, req, acct)
		if err == nil && stream != nil {
			for {
				if _, nerr := stream.Next(ctx); nerr != nil {
					break
				}
			}
			_ = stream.Close()
		}
	}
	if nativeHits.Load() < 2 || textHits.Load() != 0 {
		t.Fatalf("want native retried and zero text hits, native=%d text=%d", nativeHits.Load(), textHits.Load())
	}
}

func TestRequestRejectedDoesNotFallbackToText(t *testing.T) {
	var nativeHits, textHits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if strings.Contains(r.URL.Path, "llm_raw_chat") {
			textHits.Add(1)
			return
		}
		if strings.Contains(r.URL.Path, "/api/agent/") {
			nativeHits.Add(1)
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, "{\"code\":4001,\"message\":\"param is invalid\"}")
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()
	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{ModelGateway: server.URL, NativeV5: false, NativeRetries: 0}, db)
	p.billing = nil
	ctx := context.Background()
	rec := addTestAccount(t, p, "user-native-req-err", time.Now().Unix()+3600)
	insertTestCatalog(t, p, "m1")
	tool := model.Tool{Type: "function", Function: model.ToolFunctionDefinition{
		Name: "echo", Parameters: []byte(`{"type":"object","properties":{}}`),
	}}
	acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}
	for i := 0; i < 2; i++ {
		req := &model.ChatRequest{
			RequestID: fmt.Sprintf("req-err-%d", i), ConversationID: fmt.Sprintf("conv-re-%d", i), Model: "ide-m1", Stream: true,
			Tools:    []model.Tool{tool},
			Messages: []model.Message{{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "hi"}}}},
		}
		stream, err := p.OpenChat(ctx, req, acct)
		if err == nil && stream != nil {
			for {
				if _, nerr := stream.Next(ctx); nerr != nil {
					break
				}
			}
			_ = stream.Close()
		}
	}
	if nativeHits.Load() < 2 || textHits.Load() != 0 {
		t.Fatalf("want native retried and zero text hits, native=%d text=%d", nativeHits.Load(), textHits.Load())
	}
}

func TestV5RewriteReusesExistingContext(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "event: request_completion\ndata: {\"status\":\"completed\",\"finish_reason\":\"stop\"}\n\n")
	}))
	defer server.Close()
	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{
		ModelGateway: server.URL, NativeTools: true, NativeV5: true,
		NativeContinuation: true, NativeRetries: 0,
	}, db)
	p.billing = nil
	ctx := context.Background()
	convKey := "conv-rewrite-v5"
	if err := p.nativeSessions.Save(ctx, &upstream.NativeSession{
		ConversationKey: convKey, ConversationID: "old-conv", AccountID: "acct-1",
		Protocol: "v5", ContextID: "ctx-old", UserMessageID: "m-old",
		HistoryIDs: []string{"h1"}, Histories: []map[string]any{{"history_id": "h1"}},
		Pending: []map[string]any{{"id": "tc1", "name": "f", "v5_name": upstream.V5DeferTool}},
		Model:   "ide-m",
	}); err != nil {
		t.Fatalf("save native session: %v", err)
	}
	tool := model.Tool{Type: "function", Function: model.ToolFunctionDefinition{
		Name: "f", Parameters: []byte(`{"type":"object","properties":{}}`),
	}}
	req := &model.ChatRequest{
		RequestID: "req-rewrite-v5", ConversationID: convKey, Model: "ide-m",
		Tools: []model.Tool{tool},
		Messages: []model.Message{
			{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "hi"}}},
			{Role: model.RoleTool, ToolCallID: "tc1", Content: []model.ContentPart{{Type: "text", Text: "ok"}}},
		},
	}
	acct := &model.AccountRef{ID: "acct-1", UserID: "user-1"}
	var outTurn *upstream.NativeTurn
	stream, ok := p.openNativeV5ChatWith(ctx, req, acct, "tok", account.DeviceProfile{DeviceID: "dev"}, &upstream.ResolvedModel{ConfigName: "m1"}, nil, true, "", 0, &outTurn, nil, nil)
	if !ok || stream == nil || outTurn == nil {
		t.Fatalf("openNativeV5ChatWith ok=%v stream=%v turn=%v", ok, stream, outTurn)
	}
	_ = stream.Close()
	if outTurn.ContextID != "ctx-old" || outTurn.ConversationID != "old-conv" {
		t.Fatalf("rewrite turn context = %q conv = %q, want existing v5 context", outTurn.ContextID, outTurn.ConversationID)
	}
}

type blockingPeekStream struct {
	calls   atomic.Int32
	release chan struct{}
}

func (s *blockingPeekStream) Next(ctx context.Context) (model.ChatEvent, error) {
	s.calls.Add(1)
	select {
	case <-s.release:
		return model.ChatEvent{Type: model.EventTextDelta, Text: "first"}, nil
	case <-ctx.Done():
		return model.ChatEvent{}, ctx.Err()
	}
}

func (s *blockingPeekStream) Close() error { return nil }

func TestBoundedPeekStreamPreservesPendingOnCancel(t *testing.T) {
	release := make(chan struct{})
	inner := &blockingPeekStream{release: release}
	_, gotFirst, wrapped, err := firstNativeEvent(context.Background(), inner, 20*time.Millisecond)
	if err != nil || gotFirst {
		t.Fatalf("firstNativeEvent gotFirst=%v err=%v, want timeout wrapper", gotFirst, err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := wrapped.Next(canceled); err != context.Canceled {
		t.Fatalf("Next with canceled ctx err = %v, want context.Canceled", err)
	}
	if inner.calls.Load() != 1 {
		t.Fatalf("inner.Next calls = %d, want 1 (must not start concurrent read)", inner.calls.Load())
	}
	close(release)
	ev, err := wrapped.Next(context.Background())
	if err != nil || ev.Type != model.EventTextDelta || ev.Text != "first" {
		t.Fatalf("pending event = %+v err=%v, want first text delta", ev, err)
	}
	if inner.calls.Load() != 1 {
		t.Fatalf("consuming pending called inner.Next again: %d", inner.calls.Load())
	}
	_ = wrapped.Close()
}

func TestOpenChatPreReadStallDoesNotBlock(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "event: model_config\ndata: {\"model\":\"m1\"}\n\n")
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer func() { close(release); server.Close() }()
	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{
		ModelGateway: server.URL, NativeTools: true, NativeRetries: 0,
	}, db)
	p.billing = nil
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	rec := addTestAccount(t, p, "user-stall", time.Now().Unix()+3600)
	payload := `{"groups":{"ide":{"models":[{"config_name":"m1","display_name":"M1","provider_models":["m1"],"functions":["chat_v3"],"max_context":128000}]}}}`
	if _, err := db.Write().ExecContext(ctx,
		"INSERT INTO model_catalog_snapshot(scope, payload, fetched_at, account_id) VALUES('ide',?,?,?)",
		payload, time.Now().Unix(), rec.ID); err != nil {
		t.Fatalf("insert catalog: %v", err)
	}
	tool := model.Tool{Type: "function", Function: model.ToolFunctionDefinition{
		Name: "echo", Parameters: []byte(`{"type":"object","properties":{}}`),
	}}
	acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}
	req := &model.ChatRequest{
		RequestID: "req-stall", ConversationID: "conv-stall", Model: "ide-m1", Stream: true,
		Tools:    []model.Tool{tool},
		Messages: []model.Message{{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "hi"}}}},
	}
	type openResult struct {
		stream model.ChatStream
		err    error
	}
	done := make(chan openResult, 1)
	go func() {
		stream, err := p.OpenChat(ctx, req, acct)
		done <- openResult{stream: stream, err: err}
	}()
	select {
	case res := <-done:
		if res.err != nil {
			t.Fatalf("OpenChat: %v", res.err)
		}
		if res.stream == nil {
			t.Fatal("OpenChat returned nil stream")
		}
		_ = res.stream.Close()
	case <-time.After(1200 * time.Millisecond):
		cancel()
		t.Fatal("OpenChat blocked by native pre-read stall")
	}
}

func insertTestCatalog(t *testing.T, p *Provider, modelID string) {
	t.Helper()
	ctx := context.Background()
	payload := fmt.Sprintf(`{"groups":{"ide":{"models":[{"config_name":"%s","display_name":"M1","provider_models":["%s"],"functions":["chat_v3"],"max_context":128000}]}}}`, modelID, modelID)
	if _, err := p.db.Write().ExecContext(ctx,
		"INSERT INTO model_catalog_snapshot(scope, payload, fetched_at, account_id) VALUES('ide',?,?,?)",
		payload, time.Now().Unix(), "acct"); err != nil {
		t.Fatalf("insert catalog: %v", err)
	}
}

func drainTestStream(t *testing.T, ctx context.Context, stream model.ChatStream) string {
	t.Helper()
	defer stream.Close()
	var text strings.Builder
	for {
		ev, err := stream.Next(ctx)
		if err != nil {
			if err == io.EOF {
				return text.String()
			}
			t.Fatalf("stream.Next: %v", err)
		}
		if ev.Type == model.EventError && ev.Err != nil {
			t.Fatalf("unexpected error event: status=%d code=%s message=%s", ev.Err.Status, ev.Err.Code, ev.Err.Message)
		}
		if ev.Type == model.EventTextDelta {
			text.WriteString(ev.Text)
		}
	}
}

func TestV3DelayedFailureDoesNotFallbackToText(t *testing.T) {
	var nativeHits, textHits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if strings.Contains(r.URL.Path, "/api/agent/v3/") {
			nativeHits.Add(1)
			time.Sleep(500 * time.Millisecond)
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: error\ndata: {\"code\":\"4001\",\"message\":\"invalid parameter\"}\n\n")
			return
		}
		if strings.Contains(r.URL.Path, "llm_raw_chat") {
			textHits.Add(1)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "event: done\ndata: {}\n\n")
	}))
	defer server.Close()
	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{ModelGateway: server.URL, UsageAPIHost: server.URL, NativeV5: false, NativeRetries: 0}, db)
	p.billing = nil
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	rec := addTestAccount(t, p, "user-v3-delayed", time.Now().Unix()+3600)
	insertTestCatalog(t, p, "m1")
	tool := model.Tool{Type: "function", Function: model.ToolFunctionDefinition{Name: "echo", Parameters: []byte(`{"type":"object","properties":{}}`)}}
	req := &model.ChatRequest{
		RequestID: "req-v3-delayed", ConversationID: "conv-v3-delayed", Model: "ide-m1", Stream: true, Tools: []model.Tool{tool},
		Messages: []model.Message{{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "hi"}}}},
	}
	acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}
	stream, err := p.OpenChat(ctx, req, acct)
	if err != nil {
		t.Fatalf("OpenChat: %v", err)
	}
	defer stream.Close()
	text := ""
	for {
		ev, nerr := stream.Next(ctx)
		if nerr != nil {
			break
		}
		if ev.Type == model.EventTextDelta {
			text += ev.Text
		}
	}
	if textHits.Load() != 0 || strings.Contains(text, "v3-fallback-ok") || nativeHits.Load() < 1 {
		t.Fatalf("native=%d text=%d text=%q, want native only", nativeHits.Load(), textHits.Load(), text)
	}
}

func TestV3ContinuationFallbackClearsNativeSession(t *testing.T) {
	cases := []struct {
		name  string
		delay time.Duration
	}{
		{name: "direct"},
		{name: "delayed", delay: 450 * time.Millisecond},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var phase, commitHits, createHits atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				if strings.Contains(r.URL.Path, "commit_toolcall_result") {
					commitHits.Add(1)
				}
				if strings.Contains(r.URL.Path, "create_agent_task") {
					createHits.Add(1)
				}
				if phase.Load() == 1 {
					if tc.delay > 0 {
						time.Sleep(tc.delay)
					}
					w.Header().Set("Content-Type", "text/event-stream")
					_, _ = fmt.Fprint(w, "event: error\ndata: {\"code\":\"4001\",\"message\":\"invalid parameter\"}\n\n")
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = fmt.Fprint(w, "event: text_delta\ndata: {\"delta\":\"native-create-ok\"}\n\nevent: done\ndata: {}\n\n")
			}))
			defer server.Close()
			db := newTestDB(t)
			p := newTestProvider(t, &config.Config{ModelGateway: server.URL, NativeTools: true, NativeContinuation: true, NativeRetries: 0}, db)
			p.billing = nil
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			convKey := "conv-v3-cont-fallback-" + tc.name
			if err := p.nativeSessions.Save(ctx, &upstream.NativeSession{
				ConversationKey: convKey, ConversationID: "old-conv", TaskID: "task-old", AgentRunID: "run-old",
				AccountID: "acct-1", RequestSeq: 1, Protocol: "v3",
				Pending: []map[string]any{{"id": "tc1", "name": "echo", "arguments": "{}"}},
				Model:   "ide-m",
			}); err != nil {
				t.Fatalf("save native session: %v", err)
			}
			tool := model.Tool{Type: "function", Function: model.ToolFunctionDefinition{
				Name: "echo", Parameters: []byte(`{"type":"object","properties":{}}`),
			}}
			makeReq := func(id string) *model.ChatRequest {
				return &model.ChatRequest{
					RequestID: id, ConversationID: convKey, Model: "ide-m",
					Tools: []model.Tool{tool},
					Messages: []model.Message{
						{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "hi"}}},
						{Role: model.RoleTool, ToolCallID: "tc1", Content: []model.ContentPart{{Type: "text", Text: "ok"}}},
					},
				}
			}
			acct := &model.AccountRef{ID: "acct-1", UserID: "user-1"}
			phase.Store(1)
			fallback := &fakeEventStream{events: []model.ChatEvent{{Type: model.EventTextDelta, Text: "fb-ok"}}}
			stream, ok := p.openNativeV3Chat(ctx, makeReq("req-fb"), acct, "tok", account.DeviceProfile{DeviceID: "dev"}, &upstream.ResolvedModel{ConfigName: "m"}, func() (model.ChatStream, error) {
				return fallback, nil
			})
			if !ok || stream == nil {
				t.Fatalf("openNativeV3Chat ok=%v stream=%v", ok, stream)
			}
			hintOf := func(s model.ChatStream) string {
				if hs, ok := s.(interface{ ChannelHint() string }); ok {
					return hs.ChannelHint()
				}
				return ""
			}
			if tc.delay > 0 {
				if hint := hintOf(stream); hint != "v3" {
					t.Fatalf("channel hint before delayed fallback = %q, want v3", hint)
				}
			}
			var text strings.Builder
			for {
				ev, err := stream.Next(ctx)
				if err != nil {
					if err == io.EOF {
						break
					}
					t.Fatalf("first stream.Next: %v", err)
				}
				if ev.Type == model.EventTextDelta {
					text.WriteString(ev.Text)
				}
			}
			_ = stream.Close()
			if !strings.Contains(text.String(), "fb-ok") {
				t.Fatalf("fallback text = %q, want fb-ok", text.String())
			}
			if tc.delay > 0 {
				if hint := hintOf(stream); hint != "text" && hint != "raw" {
					t.Fatalf("channel hint after delayed fallback = %q, want text/raw", hint)
				}
			}
			list, err := p.nativeSessions.List(ctx, convKey)
			if err != nil || len(list) != 0 {
				t.Fatalf("session list = %+v err=%v, want cleared after fallback", list, err)
			}

			// 后续同会话新工具结果不得再匹配旧 pending 提交旧工具结果。
			phase.Store(2)
			commitHits.Store(0)
			createHits.Store(0)
			next, ok := p.openNativeV3Chat(ctx, makeReq("req-next"), acct, "tok", account.DeviceProfile{DeviceID: "dev"}, &upstream.ResolvedModel{ConfigName: "m"}, func() (model.ChatStream, error) {
				return &fakeEventStream{events: []model.ChatEvent{{Type: model.EventTextDelta, Text: "fb-next"}}}, nil
			})
			if !ok || next == nil {
				t.Fatalf("second openNativeV3Chat ok=%v stream=%v", ok, next)
			}
			var nextText strings.Builder
			for {
				ev, err := next.Next(ctx)
				if err != nil {
					if err == io.EOF {
						break
					}
					t.Fatalf("second stream.Next: %v", err)
				}
				if ev.Type == model.EventTextDelta {
					nextText.WriteString(ev.Text)
				}
			}
			_ = next.Close()
			if !strings.Contains(nextText.String(), "native-create-ok") {
				t.Fatalf("second request text = %q, want native create path", nextText.String())
			}
			if commitHits.Load() != 0 || createHits.Load() != 1 {
				t.Fatalf("second request commitHits=%d createHits=%d, want commit 0 create 1", commitHits.Load(), createHits.Load())
			}
		})
	}
}

func TestV5DelayedFallbackUsesV3NotText(t *testing.T) {
	var v5Hits, v3Hits, textHits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		switch {
		case strings.Contains(r.URL.Path, "/api/agent/v5/generate"):
			v5Hits.Add(1)
			time.Sleep(500 * time.Millisecond)
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: error\ndata: {\"code\":\"4001\",\"message\":\"invalid parameter\"}\n\n")
		case strings.Contains(r.URL.Path, "/api/agent/v5/stop"):
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"code":0}`)
		case strings.Contains(r.URL.Path, "/api/agent/v3/"):
			v3Hits.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: thought\ndata: {\"thought\":\"v3-ok\"}\n\nevent: turn_completion\ndata: {\"finish_reason\":\"stop\"}\n\n")
		case strings.Contains(r.URL.Path, "llm_raw_chat"):
			textHits.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: text_delta\ndata: {\"delta\":\"v5-fallback-ok\"}\n\nevent: done\ndata: {}\n\n")
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{ModelGateway: server.URL, UsageAPIHost: server.URL, NativeV5: true, NativeRetries: 0}, db)
	p.billing = nil
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	rec := addTestAccount(t, p, "user-v5-delayed", time.Now().Unix()+3600)
	insertTestCatalog(t, p, "m1")
	tool := model.Tool{Type: "function", Function: model.ToolFunctionDefinition{Name: "echo", Parameters: []byte(`{"type":"object","properties":{}}`)}}
	req := &model.ChatRequest{
		RequestID: "req-v5-delayed", ConversationID: "conv-v5-delayed", Model: "ide-m1", Stream: true, Tools: []model.Tool{tool},
		Messages: []model.Message{{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "hi"}}}},
	}
	acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}
	stream, err := p.OpenChat(ctx, req, acct)
	if err != nil {
		t.Fatalf("OpenChat: %v", err)
	}
	defer stream.Close()
	text := ""
	for {
		ev, nerr := stream.Next(ctx)
		if nerr != nil {
			break
		}
		if ev.Type == model.EventTextDelta {
			text += ev.Text
		}
	}
	if textHits.Load() != 0 {
		t.Fatalf("V5 fallback must never call text bridge: textHits=%d", textHits.Load())
	}
	if v5Hits.Load() < 1 || v3Hits.Load() < 1 {
		t.Fatalf("want V5 attempted and fallback to V3, v5=%d v3=%d text=%q", v5Hits.Load(), v3Hits.Load(), text)
	}
}

func TestV3CommitNativeStreamRetries4011(t *testing.T) {
	old := upstream.SetNativeRateLimitRetryDelay(15 * time.Millisecond)
	t.Cleanup(func() { upstream.SetNativeRateLimitRetryDelay(old) })
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		if hits.Add(1) == 1 {
			_, _ = fmt.Fprint(w, "event: error\ndata: {\"code\":\"4011\",\"message\":\"rate limited\"}\n\n")
			return
		}
		_, _ = fmt.Fprint(w, "event: text_delta\ndata: {\"delta\":\"v3-commit-ok\"}\n\nevent: done\ndata: {}\n\n")
	}))
	defer server.Close()
	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{
		ModelGateway: server.URL, UsageAPIHost: server.URL, NativeTools: true, NativeRetries: 3,
	}, db)
	p.billing = nil
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	turn := &upstream.NativeTurn{ConversationID: "conv-commit-4011", SessionID: "conv-commit-4011", TaskID: "task-1", RequestSeq: 2, Protocol: "v3"}
	req := &model.ChatRequest{ConversationID: "conv-commit-4011", RequestID: "req-commit-4011", Model: "ide-m"}
	acct := &model.AccountRef{ID: "acct-1", UserID: "user-1"}
	stream, ok := p.startNativeV3Stream(ctx, req, acct, "tok", account.DeviceProfile{DeviceID: "dev"}, "conv-commit-4011", "ide-m", turn, map[string]any{"x": 1}, upstream.NativeCommitPath, true, nil, nil, 3, false, false, nil, nil)
	if !ok || stream == nil {
		t.Fatalf("startNativeV3Stream ok=%v stream=%v", ok, stream)
	}
	text := drainTestStream(t, ctx, stream)
	if !strings.Contains(text, "v3-commit-ok") || hits.Load() != 2 {
		t.Fatalf("text=%q hits=%d, want v3 commit 4011 retry success", text, hits.Load())
	}
}

func TestV5ContinuationNativeStreamRetries4011(t *testing.T) {
	old := upstream.SetNativeRateLimitRetryDelay(15 * time.Millisecond)
	t.Cleanup(func() { upstream.SetNativeRateLimitRetryDelay(old) })
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		if hits.Add(1) == 1 {
			_, _ = fmt.Fprint(w, `event: error
data: {"code":"4011","message":"rate limited"}

`)
			return
		}
		_, _ = fmt.Fprint(w, `event: context_config
data: {"context_id":"ctx-old"}

`)
		_, _ = fmt.Fprint(w, `event: output_text_delta
data: {"delta":"v5-cont-ok"}

`)
		_, _ = fmt.Fprint(w, `event: request_completion
data: {"status":"completed","finish_reason":"stop"}

`)
	}))

	defer server.Close()
	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{
		ModelGateway: server.URL, UsageAPIHost: server.URL, NativeTools: true, NativeV5: true,
		NativeRetries: 3,
	}, db)
	p.billing = nil
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	convKey := "conv-v5-cont-4011"
	if err := p.nativeSessions.Save(ctx, &upstream.NativeSession{
		ConversationKey: convKey, ConversationID: "conv-old", TaskID: "task-old", AgentRunID: "run-old",
		AccountID: "acct-1", RequestSeq: 1, Protocol: "v5", ContextID: "ctx-old", UserMessageID: "m-old",
		HistoryIDs: []string{"h1"}, Histories: []map[string]any{{"history_id": "h1"}},
		Pending: []map[string]any{{"id": "tc1", "name": "f", "v5_name": upstream.V5DeferTool}},
		Model:   "ide-m",
	}); err != nil {
		t.Fatalf("save native session: %v", err)
	}
	tool := model.Tool{Type: "function", Function: model.ToolFunctionDefinition{
		Name: "f", Parameters: []byte(`{"type":"object","properties":{}}`),
	}}
	req := &model.ChatRequest{
		RequestID: "req-v5-cont-4011", ConversationID: convKey, Model: "ide-m",
		Tools: []model.Tool{tool},
		Messages: []model.Message{
			{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "hi"}}},
			{Role: model.RoleTool, ToolCallID: "tc1", Content: []model.ContentPart{{Type: "text", Text: "ok"}}},
		},
	}
	acct := &model.AccountRef{ID: "acct-1", UserID: "user-1"}
	var outTurn *upstream.NativeTurn
	stream, ok := p.openNativeV5ChatWith(ctx, req, acct, "tok", account.DeviceProfile{DeviceID: "dev"}, &upstream.ResolvedModel{ConfigName: "m1"}, nil, false, "", 0, &outTurn, nil, nil)
	if !ok || stream == nil {
		t.Fatalf("openNativeV5ChatWith ok=%v stream=%v", ok, stream)
	}
	text := drainTestStream(t, ctx, stream)
	if !strings.Contains(text, "v5-cont-ok") || hits.Load() != 2 {
		t.Fatalf("text=%q hits=%d, want v5 continuation 4011 retry success", text, hits.Load())
	}
}
