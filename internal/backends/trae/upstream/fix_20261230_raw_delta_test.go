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

// 上游把一条 arguments_delta 拆成两段、单段不是合法 JSON 时，
// 拼接后要能补应用，不能把片段静默丢掉。
func TestV5AdaptRecoversSplitArgumentsDelta(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "event: context_config\ndata: {\"context_id\":\"ctx-1\"}\n\n")
		fmt.Fprint(w, "event: tool_call_delta\ndata: {\"tool_call_id\":\"t1\",\"tool_name\":\"DeferExecuteTool\",\"arguments_delta\":\"{\\\"toolName\\\":\\\"mcp_local_Read\\\",\\\"params\\\":{\\\"path\\\":\\\"a\"}\n\n")
		fmt.Fprint(w, "event: tool_call_delta\ndata: {\"tool_call_id\":\"t1\",\"tool_name\":\"DeferExecuteTool\",\"arguments_delta\":\".txt\\\"}}\"}\n\n")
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
	var doneArgs string
	for ev := range ch {
		name, _ := ev["event"].(string)
		data, _ := ev["data"].(map[string]any)
		if name == "tool_call_done" {
			doneArgs, _ = data["arguments"].(string)
		}
	}
	if !strings.Contains(doneArgs, `"path":"a.txt"`) {
		t.Fatalf("done arguments = %q, want recovered path a.txt", doneArgs)
	}
}
