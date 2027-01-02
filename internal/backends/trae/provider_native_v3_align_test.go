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

func TestToolResultFailedMessageDetectsExitCode(t *testing.T) {
	mk := func(text string) model.Message {
		return model.Message{Role: model.RoleTool, Content: []model.ContentPart{{Type: "text", Text: text}}}
	}
	for _, tc := range []struct {
		text string
		want bool
	}{
		{"Exit code 1: command not found", true},
		{"Process exited with code 137", true},
		{"{\"exit_code\": 2, \"stdout\": \"\"}", true},
		{"command response error (6001): server not found", true},
		{"exit code 0\nall good", false},
		{"normal output mentioning error handling", false},
	} {
		if got := toolResultFailedMessage(mk(tc.text)); got != tc.want {
			t.Errorf("toolResultFailedMessage(%q) = %v, want %v", tc.text, got, tc.want)
		}
	}
}

func TestV3HistoryHandshakeSyncAndQueryMissingSwitchesAccount(t *testing.T) {
	var mu sync.Mutex
	var creates []map[string]any
	var queries, syncs []map[string]any
	queryMissing := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("x-ahanet-timeout") != "" && (r.URL.Path == "/api/agent/v3/query_history_state" || r.URL.Path == "/api/agent/v3/sync_history_state") {
			t.Errorf("state request must not carry x-ahanet-timeout: %s", r.URL.Path)
		}
		switch r.URL.Path {
		case "/api/agent/v3/query_history_state":
			body := decodeCapturedNativeBody(t, r)
			mu.Lock()
			queries = append(queries, body)
			miss := "null"
			if queryMissing {
				miss = `["h1-a"]`
			}
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"missing":`+miss+`,"code":null,"message":null}`)
			return
		case "/api/agent/v3/sync_history_state":
			body := decodeCapturedNativeBody(t, r)
			mu.Lock()
			syncs = append(syncs, body)
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"code":null,"message":"History state synced successfully"}`)
			return
		case "/api/agent/v3/create_agent_task":
			body := decodeCapturedNativeBody(t, r)
			mu.Lock()
			idx := len(creates)
			creates = append(creates, body)
			missOnResume := queryMissing
			mu.Unlock()
			w.Header().Set("Content-Type", "text/event-stream")
			if missOnResume && len(capturedStringList(body["history_id_list"])) > 0 {
				_, _ = io.WriteString(w, "event: missing_history\ndata: {}\n\n")
				return
			}
			fmt.Fprintf(w, "event: task_created\ndata: {\"task_id\":\"task-%d\",\"agent_run_id\":\"run-1\"}\n\n", idx+1)
			_, _ = io.WriteString(w, "event: thought\ndata: {\"agent_type\":\"solo_agent\",\"agent_id\":\"solo_agent\",\"thought\":\"answer\"}\n\n")
			_, _ = io.WriteString(w, "event: history\ndata: {\"agent_type\":\"solo_agent\",\"history_data\":{\"history_id\":\"h1-a\"}}\n\n")
			_, _ = io.WriteString(w, "event: history\ndata: {\"agent_type\":\"solo_agent\",\"history_data\":{\"history_id\":\"h1-b\"}}\n\n")
			// 子代理事件混在同一 SSE：不应进入下游文本/工具，也不应污染 history_id_list。
			_, _ = io.WriteString(w, "event: tool_call\ndata: {\"toolcall_id\":\"sub-call\",\"tool_name\":\"LS\",\"arguments\":\"{}\",\"agent_type\":\"search_agent\",\"agent_id\":\"search\",\"parent_agent_run_id\":[\"run-1\"]}\n\n")
			_, _ = io.WriteString(w, "event: history\ndata: {\"agent_type\":\"search_agent\",\"history_id\":\"h-sub\"}\n\n")
			_, _ = io.WriteString(w, "event: turn_completion\ndata: {\"agent_type\":\"search_agent\",\"agent_id\":\"search\",\"parent_agent_run_id\":[\"run-1\"]}\n\n")
			_, _ = io.WriteString(w, "event: done\ndata: {}\n\n")
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{
		ModelGateway: server.URL, UsageAPIHost: server.URL, NativeTools: true, NativeV5: false, NativeContinuation: true, NativeRetries: 0,
	}, db)
	p.billing = nil
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rec := addTestAccount(t, p, "user-v3-hs", time.Now().Unix()+3600)
	insertTestCatalog(t, p, "m1")
	acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}
	tools := v5TestTool()
	convKey := "conv-v3-hs"

	req1 := &model.ChatRequest{RequestID: "req-hs-1", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: tools,
		Messages: []model.Message{{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "first"}}}}}
	s1, err := p.OpenChat(ctx, req1, acct)
	if err != nil {
		t.Fatalf("OpenChat turn1: %v", err)
	}
	if got := drainTestStream(t, ctx, s1); got != "answer" {
		t.Fatalf("turn1 text = %q, want answer (subagent events must be filtered)", got)
	}
	// 轮末后台 sync_history_state：等待收到 1 次，且只含根 history_id。
	deadline := time.Now().Add(2 * time.Second)
	for {
		mu.Lock()
		n := len(syncs)
		mu.Unlock()
		if n >= 1 || time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	mu.Lock()
	if len(creates) != 1 || len(syncs) < 1 {
		mu.Unlock()
		t.Fatalf("after turn1 creates/syncs = %d/%d", len(creates), len(syncs))
	}
	if creates[0]["message_origin"] != "trae-ide" {
		t.Fatalf("new create message_origin = %#v", creates[0]["message_origin"])
	}
	recv := capturedStringList(syncs[0]["received"])
	if strings.Join(recv, ",") != "h1-a,h1-b" || len(capturedStringList(syncs[0]["deleted"])) != 0 {
		t.Fatalf("sync received = %v", recv)
	}
	mu.Unlock()

	// 不再预查 history_state：直接续聊，带 history_id_list 且不带 message_origin。
	req2 := &model.ChatRequest{RequestID: "req-hs-2", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: tools,
		Messages: []model.Message{
			{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "first"}}},
			{Role: model.RoleAssistant, Content: []model.ContentPart{{Type: "text", Text: "answer"}}},
			{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "second"}}},
		}}
	s2, err := p.OpenChat(ctx, req2, acct)
	if err != nil {
		t.Fatalf("OpenChat turn2: %v", err)
	}
	_ = drainTestStream(t, ctx, s2)
	mu.Lock()
	if len(queries) != 0 {
		mu.Unlock()
		t.Fatalf("continuation must not pre-query query_history_state, got queries = %+v", queries)
	}
	if len(creates) != 2 || strings.Join(capturedStringList(creates[1]["history_id_list"]), ",") != "h1-a,h1-b" {
		mu.Unlock()
		t.Fatalf("turn2 create history_id_list = %#v", creates[1]["history_id_list"])
	}
	if _, ok := creates[1]["message_origin"]; ok {
		t.Fatalf("continuation create must omit message_origin: %#v", creates[1]["message_origin"])
	}
	queryMissing = true
	mu.Unlock()

	// 上游续聊返回 missing_history -> 清会话并返回可换号错误（history_missing），不在同账号全量重放。
	req3 := &model.ChatRequest{RequestID: "req-hs-3", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: tools,
		Messages: append(append([]model.Message{}, req2.Messages...), model.Message{Role: model.RoleAssistant, Content: []model.ContentPart{{Type: "text", Text: "answer"}}}, model.Message{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "third"}}})}
	s3, err := p.OpenChat(ctx, req3, acct)
	if err != nil {
		t.Fatalf("OpenChat turn3: %v", err)
	}
	var gotErr *model.APIError
	for {
		ev, nerr := s3.Next(ctx)
		if nerr == io.EOF {
			break
		}
		if nerr != nil {
			t.Fatalf("turn3 Next: %v", nerr)
		}
		if ev.Type == model.EventError {
			gotErr = ev.Err
		}
	}
	_ = s3.Close()
	if gotErr == nil || gotErr.Code != "history_missing" || gotErr.Status != http.StatusBadGateway {
		t.Fatalf("turn3 error = %+v, want history_missing 502", gotErr)
	}
	if gotErr.AccountFault == nil || *gotErr.AccountFault {
		t.Fatalf("history_missing must not be account fault: %+v", gotErr)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(queries) != 0 {
		t.Fatalf("must not query history state: queries = %+v", queries)
	}
	if len(creates) != 3 {
		t.Fatalf("turn3 should attempt direct resume once and then stop without replay: creates = %d body=%#v", len(creates), creates)
	}
	if got := capturedStringList(creates[2]["history_id_list"]); len(got) == 0 {
		t.Fatalf("turn3 attempt must be a resume with history_id_list, got %#v", creates[2])
	}
}
