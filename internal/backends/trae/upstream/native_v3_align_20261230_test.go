package upstream

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/core/config"
)

func TestNativeAdaptFiltersSubagentAndCancel(t *testing.T) {
	evCh := make(chan NativeSSEEvent, 32)
	push := func(name string, data map[string]any) { evCh <- NativeSSEEvent{Event: name, Data: data} }
	push("task_created", map[string]any{"task_id": "t1", "agent_run_id": "run-root"})
	push("thought", map[string]any{"agent_type": "solo_agent", "agent_id": "solo_agent", "agent_run_id": "run-root", "thought": "根"})
	push("thought", map[string]any{"agent_type": "search_agent", "agent_id": "search", "agent_run_id": "sub-run", "parent_agent_run_id": []any{"run-root"}, "thought": "子代理思考"})
	push("tool_call", map[string]any{"toolcall_id": "call_1", "tool_name": "Write", "arguments": "{\"file_path\":\"a.txt\"}", "agent_type": "solo_agent", "agent_id": "solo_agent", "agent_run_id": "run-root"})
	push("tool_call", map[string]any{"toolcall_id": "call_sub", "tool_name": "LS", "arguments": "{\"path\":\".\"}", "agent_type": "search_agent", "agent_id": "search", "agent_run_id": "sub-run", "parent_agent_run_id": []any{"run-root"}})
	push("tool_call", map[string]any{"toolcall_id": "call_cancel", "tool_name": "Shell", "arguments": "{}", "agent_type": "solo_agent", "agent_id": "solo_agent", "agent_run_id": "run-root"})
	push("tool_call_cancel", map[string]any{"toolcall_ids": []any{"call_cancel"}, "reason": "task_stop", "agent_type": "solo_agent", "agent_id": "solo_agent", "agent_run_id": "run-root"})
	push("turn_completion", map[string]any{"agent_type": "search_agent", "agent_id": "search", "agent_run_id": "sub-run", "parent_agent_run_id": []any{"run-root"}})
	push("history", map[string]any{"agent_type": "solo_agent", "history_data": map[string]any{"history_id": "h-root-1"}})
	// 子代理 history 实测形态：parent_agent_run_id 为空、agent_id 为空、agent_type=search_agent。
	push("history", map[string]any{"agent_type": "search_agent", "history_id": "h-sub-1", "agent_run_id": "sub-run"})
	push("history", map[string]any{"agent_type": "solo_agent", "history_id": "h-root-2"})
	push("turn_completion", map[string]any{"agent_type": "solo_agent", "agent_id": "solo_agent", "agent_run_id": "run-root"})
	close(evCh)

	turn := &NativeTurn{ConversationID: "conv-1", Protocol: "v3"}
	var text strings.Builder
	var toolIDs []string
	completions := 0
	for ev := range NativeAdapt(context.Background(), evCh, turn, nil, NativeAdaptOptions{}) {
		data, _ := ev["data"].(map[string]any)
		switch ev["event"] {
		case "text_delta":
			text.WriteString(strValue(data["delta"]))
		case "tool_call":
			for _, tc := range data["tool_calls"].([]map[string]any) {
				toolIDs = append(toolIDs, strValue(tc["id"]))
			}
		case "turn_completion":
			completions++
		}
	}
	if text.String() != "根" {
		t.Fatalf("text delta = %q, want only root text", text.String())
	}
	if len(toolIDs) == 0 {
		t.Fatalf("expected root tool_call to be emitted")
	}
	for _, id := range toolIDs {
		if id != "call_1" {
			t.Fatalf("emitted tool IDs = %v, must only contain call_1", toolIDs)
		}
	}
	if completions != 1 || !turn.Completed {
		t.Fatalf("completions = %d completed=%v, want 1/true", completions, turn.Completed)
	}
	if len(turn.Pending) != 1 || strValue(turn.Pending[0]["id"]) != "call_1" || strValue(turn.Pending[0]["agent_run_id"]) != "run-root" {
		t.Fatalf("turn.Pending = %+v", turn.Pending)
	}
	if strings.Join(turn.HistoryIDs, ",") != "h-root-1,h-root-2" {
		t.Fatalf("HistoryIDs = %v, want root IDs only", turn.HistoryIDs)
	}
}

func TestNativeCreateBodyAutoAndMessageOrigin(t *testing.T) {
	for _, tc := range []struct {
		name    string
		channel string
	}{
		{"auto", "ide"}, {"ide-auto", "ide"}, {"solo-auto", "solo"}, {"agent-auto", "agent"}, {"trae-auto", "ide"},
	} {
		resolved := ResolveModel(map[string]any{}, tc.name, false, "")
		if resolved == nil || !IsAutoResolved(resolved) || resolved.Channel != tc.channel {
			t.Fatalf("ResolveModel(%q) = %+v", tc.name, resolved)
		}
		body := NativeCreateBody(resolved, &config.Config{IDEVersion: "3.4.46"}, account.DeviceProfile{}, "c1", "hi", nil, "high", nil, "s1")
		if body["mode_type"] != 1 || body["model_name"] != "" || body["config_name"] != "" {
			t.Fatalf("auto create scalars = mode_type=%#v model=%#v cfg=%#v", body["mode_type"], body["model_name"], body["config_name"])
		}
		if _, ok := body["reasoning_effort_level"]; ok {
			t.Fatalf("auto create must omit reasoning_effort_level: %#v", body["reasoning_effort_level"])
		}
	}
	explicit := NativeCreateBody(&ResolvedModel{ConfigName: "cfg", ModelName: "m", Channel: "ide"}, &config.Config{IDEVersion: "3.4.46"}, account.DeviceProfile{}, "c1", "hi", nil, "", nil, "s1")
	if explicit["mode_type"] != 2 || explicit["model_name"] != "cfg" || explicit["reasoning_effort_level"] != "medium" {
		t.Fatalf("explicit create = mode_type=%#v model=%#v effort=%#v", explicit["mode_type"], explicit["model_name"], explicit["reasoning_effort_level"])
	}
	if explicit["message_origin"] != "trae-ide" {
		t.Fatalf("new create message_origin = %#v", explicit["message_origin"])
	}
}

func TestNativeBuildCommitBodyFailedTimingAndFileActions(t *testing.T) {
	start := time.Now().Add(-80 * time.Millisecond).UnixMilli()
	body := NativeBuildCommitBody(CommitOptions{
		ConversationID: "c1", TaskID: "t1", UserID: "u1", DeviceID: "d1",
		Pending: []map[string]any{
			{"id": "w1", "name": "Write", "arguments": `{"file_path":"C:\\tmp\\a.txt"}`, "start_time_ms": start, "agent_run_id": "r1"},
			{"id": "e1", "name": "mcp_local_Edit", "arguments": `{"file_path":"C:\\tmp\\a.txt"}`, "agent_run_id": "r1"},
			{"id": "d1", "name": "DeleteFile", "arguments": `{"path":"C:\\tmp\\b.txt"}`, "agent_run_id": "r1"},
			{"id": "s1", "name": "Shell", "arguments": `{}`, "start_time_ms": start, "agent_run_id": "r1"},
		},
		Contents:       map[string]string{"w1": "ok", "e1": "ok", "d1": "ok", "s1": "Exit code 1: boom"},
		Failed:         map[string]bool{"s1": true},
		FailedMessages: map[string]string{"s1": "Exit code 1: boom"},
	})
	trs := body["toolcall_results"].([]map[string]any)
	fail := trs[3]
	if fail["toolcall_status"] != "failed" || fail["toolcall_resp"] != "" || fail["toolcall_error_message"] != "Exit code 1: boom" {
		t.Fatalf("failed item = %#v", fail)
	}
	data := fail["data"].(map[string]any)
	if data["toolcall_start_time_ms"].(int64) != start || data["toolcall_duration_ms"].(int64) < 50 {
		t.Fatalf("timing data = %#v", data)
	}
	ec := body["extra_context"].(map[string]any)
	actions := ec["file_actions"].([]map[string]any)
	if len(actions) != 3 || actions[0]["action_type"] != "create" || actions[1]["action_type"] != "edit" || actions[2]["action_type"] != "delete" {
		t.Fatalf("file_actions = %#v", actions)
	}
}

func decryptStateRequestBody(t *testing.T, r *http.Request) map[string]any {
	t.Helper()
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		t.Fatalf("read state body: %v", err)
	}
	pin, _ := hex.DecodeString(r.Header.Get("x-request-pin"))
	at, _ := strconv.ParseInt(r.Header.Get("x-requested-at"), 10, 64)
	s := string(raw)
	if len(pin) != 8 || len(s) < 17 {
		t.Fatalf("bad state wire envelope")
	}
	nonce, err1 := base64.StdEncoding.DecodeString(s[:16])
	sealed, err2 := base64.StdEncoding.DecodeString(s[16:])
	if err1 != nil || err2 != nil {
		t.Fatalf("state base64 decode failed")
	}
	block, err := aes.NewCipher(maskKey(nativeMasterKey(), pin))
	if err != nil {
		t.Fatalf("aes: %v", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatalf("gcm: %v", err)
	}
	plain, err := gcm.Open(nil, nonce, sealed, []byte(strconv.FormatInt(at, 10)))
	if err != nil {
		t.Fatalf("state gcm open: %v", err)
	}
	var out map[string]any
	if err := json.Unmarshal(plain, &out); err != nil {
		t.Fatalf("state json: %v", err)
	}
	return out
}

func TestNativeHistoryStateRequests(t *testing.T) {
	var mu sync.Mutex
	var syncBody map[string]any
	var syncAhanet string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		mu.Lock()
		defer mu.Unlock()
		switch r.URL.Path {
		case NativeSyncHistoryPath:
			syncBody = decryptStateRequestBody(t, r)
			syncAhanet = r.Header.Get("x-ahanet-timeout")
			_, _ = io.WriteString(w, `{"code":null,"message":"History state synced successfully"}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	cfg := &config.Config{ModelGateway: srv.URL, UsageAPIHost: srv.URL, IDEVersion: "3.4.46"}
	ep := Endpoints{ModelGateway: srv.URL}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := NativeSyncHistoryState(ctx, srv.Client(), cfg, ep, "tok", "u1", account.DeviceProfile{DeviceID: "d1"}, []string{"h1"}); err != nil {
		t.Fatalf("NativeSyncHistoryState: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if syncBody == nil || strings.Join(stringSlice(syncBody["received"]), ",") != "h1" || syncBody["deleted"] == nil || syncBody["missing"] == nil {
		t.Fatalf("sync body = %#v", syncBody)
	}
	if syncAhanet != "" {
		t.Fatalf("history state must not send x-ahanet-timeout: sync=%q", syncAhanet)
	}
}

func TestCheckinUsesRegisteredDeviceIDAndNeptune(t *testing.T) {
	var gotDeviceID, gotNeptune, gotMarket string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotDeviceID = r.Header.Get("x-device-id")
		gotNeptune = r.Header.Get("x-neptune")
		gotMarket = r.Header.Get("x-market-client-id")
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"code":0,"message":"success"}`)
	}))
	defer srv.Close()
	device := &account.DeviceProfile{DeviceID: "1747549186436836", DeviceModel: "82RC"}
	opts := ActivityOptions{AuthHost: srv.URL, IDEVersion: "3.4.46"}
	if res := CheckinStatus(context.Background(), srv.Client(), opts, "tok", "user-1", 0, device); !res.OK {
		t.Fatalf("CheckinStatus: %+v", res)
	}
	if gotDeviceID != device.DeviceID || gotNeptune != config.TraeNeptuneValue || gotMarket != "VSCode 1.107.1" {
		t.Fatalf("checkin headers device=%q neptune=%q market=%q", gotDeviceID, gotNeptune, gotMarket)
	}
	if res := CheckinClaim(context.Background(), srv.Client(), opts, "tok", "user-1", 0, device); !res.OK {
		t.Fatalf("CheckinClaim: %+v", res)
	}
	if gotDeviceID != device.DeviceID {
		t.Fatalf("claim x-device-id = %q, want %s", gotDeviceID, device.DeviceID)
	}
}

func TestFetchCatalogBatchFunctionsSeven(t *testing.T) {
	var gotFns []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == ideBatchPath {
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			gotFns = stringSlice(body["functions"])
			_, _ = io.WriteString(w, `{"function_configs":[]}`)
			return
		}
		_, _ = io.WriteString(w, `{}`)
	}))
	defer srv.Close()
	ep := DefaultEndpoints()
	ep.ModelGateway = srv.URL
	_ = FetchCatalog(context.Background(), ep, "tok", "u1", account.DeviceProfile{DeviceID: "d1"}, CatalogFetchOptions{
		IncludeIDE: true, Client: srv.Client(), Config: &config.Config{ModelGateway: srv.URL, UsageAPIHost: srv.URL},
	})
	want := []string{"builder", "builder_v3", "chat_v3", "code_reviewer", "code_review_summary", "refactor", "solo_agent"}
	if strings.Join(gotFns, ",") != strings.Join(want, ",") {
		t.Fatalf("batch functions = %v, want %v", gotFns, want)
	}
}
