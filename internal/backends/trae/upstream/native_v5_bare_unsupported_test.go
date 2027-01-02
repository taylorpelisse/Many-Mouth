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

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/core/config"
)

// TestV5AdaptBareUnsupportedToolRepliesOnBehalf 验证模型直接发出的裸工具调用
// （不是 ToolSearch/DeferExecuteTool，也不是 harness 目标，例如 new_context）
// 不会被静默丢弃，而是由网关回灌一条「不可用」结果后续接下一轮。
func TestV5AdaptBareUnsupportedToolRepliesOnBehalf(t *testing.T) {
	var generateHits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		n := generateHits.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		switch n {
		case 1:
			fmt.Fprint(w, "event: context_config\ndata: {\"context_id\":\"ctx-bare\"}\n\n")
			fmt.Fprint(w, "event: tool_call_delta\ndata: {\"tool_call_id\":\"t1\",\"tool_name\":\"new_context\",\"arguments_delta\":\"{}\"}\n\n")
			fmt.Fprint(w, "event: tool_call_done\ndata: {\"tool_call_id\":\"t1\",\"tool_name\":\"new_context\"}\n\n")
			fmt.Fprint(w, "event: request_completion\ndata: {\"status\":\"completed\",\"finish_reason\":\"tool_calls\"}\n\n")
		default:
			fmt.Fprint(w, "event: context_config\ndata: {\"context_id\":\"ctx-bare\"}\n\n")
			fmt.Fprint(w, "event: output_text_delta\ndata: {\"delta\":\"done\"}\n\n")
			fmt.Fprint(w, "event: request_completion\ndata: {\"status\":\"completed\",\"finish_reason\":\"stop\"}\n\n")
		}
	}))
	defer server.Close()

	cfg := &config.Config{ModelGateway: server.URL, UsageAPIHost: server.URL}
	ep := Endpoints{ModelGateway: server.URL}
	turn := &NativeTurn{ConversationID: "conv-bare", Protocol: "v5", UserMessageID: "m1", RequestSeq: 1}
	body := map[string]any{"input": map[string]any{"user_message": map[string]any{"messages": []any{}}}}
	backMap := map[string]string{NativeMcpToolPrefix + "Read": "Read"}
	ch := V5AdaptFull(context.Background(), server.Client(), cfg, ep, "token", "user", account.DeviceProfile{DeviceID: "dev"}, turn, body, backMap, 0, V5AdaptOptions{})
	var events []string
	for ev := range ch {
		if name, _ := ev["event"].(string); name != "" {
			events = append(events, name)
		}
	}
	if generateHits.Load() < 2 {
		t.Fatalf("generate hits = %d, want an auto-reply continuation round; events=%v", generateHits.Load(), events)
	}
	joined := strings.Join(events, ",")
	if !strings.Contains(joined, "done") {
		t.Fatalf("expected final done event, got events=%v", events)
	}
	// 未声明的裸调用不能下发给下游客户端。
	for _, ev := range events {
		if ev == "tool_call" || ev == "tool_call_done" {
			t.Fatalf("unsupported bare tool call must not be forwarded downstream: events=%v", events)
		}
	}
	if turn.Pending != nil && len(turn.Pending) > 0 {
		t.Fatalf("unexpected pending left: %+v", turn.Pending)
	}
}
