package upstream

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
	"github.com/many-mouth/many-mouth/internal/core/config"
)

func TestV5AdaptCloudToolCallRoundLimit(t *testing.T) {
	var generateHits, invokeHits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		switch {
		case strings.Contains(r.URL.Path, V5GeneratePath):
			generateHits.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: context_config\ndata: {\"context_id\":\"ctx-cloud\"}\n\n")
			_, _ = fmt.Fprint(w, "event: tool_call_delta\ndata: {\"tool_call_id\":\"t1\",\"tool_name\":\"ToolSearch\",\"arguments_delta\":\"{\\\"tool_names\\\":[\\\"mcp_local_Read\\\"]}\"}\n\n")
			_, _ = fmt.Fprint(w, "event: tool_call_done\ndata: {\"tool_call_id\":\"t1\",\"tool_name\":\"ToolSearch\"}\n\n")
			_, _ = fmt.Fprint(w, "event: request_completion\ndata: {\"status\":\"completed\",\"finish_reason\":\"tool_calls\"}\n\n")
		case strings.Contains(r.URL.Path, V5InvokePath):
			invokeHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"code":0,"tool_result":{"content":"ok"}}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	cfg := &config.Config{ModelGateway: server.URL, UsageAPIHost: server.URL}
	ep := Endpoints{ModelGateway: server.URL}
	turn := &NativeTurn{ConversationID: "conv-cloud", Protocol: "v5", UserMessageID: "m1", RequestSeq: 1}
	body := map[string]any{"input": map[string]any{"user_message": map[string]any{"messages": []any{}}}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ch := V5AdaptFull(ctx, server.Client(), cfg, ep, "token", "user", account.DeviceProfile{DeviceID: "dev"}, turn, body, map[string]string{}, 0, V5AdaptOptions{})
	errMsg := ""
	for ev := range ch {
		if name, _ := ev["event"].(string); name == "error" {
			data, _ := ev["data"].(map[string]any)
			errMsg = fmt.Sprint(data["message"])
		}
	}
	if invokeHits.Load() != maxV5CloudRounds {
		t.Fatalf("invoke hits = %d, want %d", invokeHits.Load(), maxV5CloudRounds)
	}
	if generateHits.Load() != maxV5CloudRounds+1 {
		t.Fatalf("generate hits = %d, want %d", generateHits.Load(), maxV5CloudRounds+1)
	}
	if !strings.Contains(errMsg, "cloud tool retry limit reached") {
		t.Fatalf("error message = %q, want cloud tool retry limit", errMsg)
	}
}
