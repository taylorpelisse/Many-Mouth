package upstream

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/core/config"
)

func TestV5AdaptDeferExecuteToolRoundTrip(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "event: context_config\ndata: {\"context_id\":\"ctx-1\"}\n\n")
		fmt.Fprint(w, "event: tool_call_delta\ndata: {\"tool_call_id\":\"t1\",\"tool_name\":\"DeferExecuteTool\",\"arguments_delta\":\"{\\\"toolName\\\":\\\"mcp_local_Read\\\",\\\"params\\\":{\\\"path\\\":\\\"a.txt\\\"}}\"}\n\n")
		fmt.Fprint(w, "event: tool_call_done\ndata: {\"tool_call_id\":\"t1\",\"tool_name\":\"DeferExecuteTool\"}\n\n")
		fmt.Fprint(w, "event: request_completion\ndata: {\"status\":\"completed\",\"finish_reason\":\"tool_calls\"}\n\n")
	}))
	defer server.Close()

	cfg := &config.Config{ModelGateway: server.URL, UsageAPIHost: server.URL}
	ep := Endpoints{ModelGateway: server.URL}
	turn := &NativeTurn{ConversationID: "conv-1", Protocol: "v5", UserMessageID: "m1", RequestSeq: 1}
	body := map[string]any{"input": map[string]any{"user_message": map[string]any{"messages": []any{}}}}
	backMap := map[string]string{NativeMcpToolPrefix + "Read": "Read"}
	ch := V5AdaptFull(context.Background(), server.Client(), cfg, ep, "token", "user", account.DeviceProfile{DeviceID: "dev"}, turn, body, backMap, 0, V5AdaptOptions{})
	var names []string
	var doneArgs string
	for ev := range ch {
		name, _ := ev["event"].(string)
		names = append(names, name)
		data, _ := ev["data"].(map[string]any)
		if name == "tool_call_done" {
			doneArgs, _ = data["arguments"].(string)
		}
	}
	if turn.ContextID != "ctx-1" {
		t.Fatalf("context_id = %q", turn.ContextID)
	}
	if len(turn.Pending) != 1 || strValue(turn.Pending[0]["name"]) != "Read" {
		t.Fatalf("pending = %+v events=%v", turn.Pending, names)
	}
	if !strings.Contains(doneArgs, `"path":"a.txt"`) {
		t.Fatalf("done arguments = %q events=%v", doneArgs, names)
	}
	joined := strings.Join(names, ",")
	if !strings.Contains(joined, "tool_call_start") || !strings.Contains(joined, "tool_call_done") || !strings.Contains(joined, "turn_completion") {
		t.Fatalf("unexpected events: %v", names)
	}
}

func TestV5AdaptCompactionRequiredFallsBackWithoutPrompt(t *testing.T) {
	hits := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "event: context_config\ndata: {\"context_id\":\"ctx-1\"}\n\n")
		fmt.Fprint(w, "event: request_completion\ndata: {\"status\":\"compaction_required\",\"compact_history_ids\":[\"h1\"]}\n\n")
	}))
	defer server.Close()
	cfg := &config.Config{ModelGateway: server.URL, UsageAPIHost: server.URL}
	ep := Endpoints{ModelGateway: server.URL}
	turn := &NativeTurn{ConversationID: "conv-1", Protocol: "v5", UserMessageID: "m1", RequestSeq: 1}
	body := map[string]any{"input": map[string]any{"user_message": map[string]any{"messages": []any{}}}}
	ch := V5AdaptFull(context.Background(), server.Client(), cfg, ep, "token", "user", account.DeviceProfile{DeviceID: "dev"}, turn, body, nil, 0, V5AdaptOptions{})
	var errMsg string
	for ev := range ch {
		if ev["event"] == "error" {
			if data, ok := ev["data"].(map[string]any); ok {
				errMsg, _ = data["message"].(string)
			}
		}
	}
	if hits != 1 {
		t.Fatalf("upstream hits=%d, want 1 (no compaction retry)", hits)
	}
	if !strings.Contains(errMsg, "compaction_required") {
		t.Fatalf("error message=%q, want compaction_required fallback", errMsg)
	}
}
