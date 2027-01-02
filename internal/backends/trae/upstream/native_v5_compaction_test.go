package upstream

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/core/config"
)

func runV5CompactionSSE(t *testing.T, cfg *config.Config, ep Endpoints, client *http.Client, turn *NativeTurn) []map[string]any {
	t.Helper()
	body := map[string]any{"input": map[string]any{"user_message": map[string]any{"messages": []any{}}}}
	ch := V5AdaptFull(context.Background(), client, cfg, ep, "token", "user", account.DeviceProfile{DeviceID: "dev"}, turn, body, nil, 0, V5AdaptOptions{})
	var out []map[string]any
	for ev := range ch {
		out = append(out, ev)
	}
	return out
}

func findV5UsageEvents(events []map[string]any) []map[string]any {
	var usage []map[string]any
	for _, ev := range events {
		if ev["event"] != "token_usage" {
			continue
		}
		if data, ok := ev["data"].(map[string]any); ok {
			usage = append(usage, data)
		}
	}
	return usage
}

func TestV5AdaptCompactionEventMarksUsageAndPreservesRealTokens(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "event: context_config\ndata: {\"context_id\":\"ctx-comp-1\"}\n\n")
		fmt.Fprint(w, "event: compaction\ndata: {\"updates\":[{\"history_id\":\"h1\",\"summary\":\"summary text\",\"token_usage\":12000,\"micro_compacted\":false}]}\n\n")
		fmt.Fprint(w, "event: token_usage\ndata: {\"prompt_tokens\":110983,\"completion_tokens\":1200,\"total_tokens\":112183}\n\n")
		fmt.Fprint(w, "event: request_completion\ndata: {\"status\":\"success\",\"finish_reason\":\"stop\"}\n\n")
	}))
	defer server.Close()

	cfg := &config.Config{ModelGateway: server.URL, UsageAPIHost: server.URL}
	ep := Endpoints{ModelGateway: server.URL}
	turn := &NativeTurn{ConversationID: "conv-comp-event-1", ContextID: "ctx-comp-1", Protocol: "v5", UserMessageID: "m1", RequestSeq: 1}
	events := runV5CompactionSSE(t, cfg, ep, server.Client(), turn)

	usage := findV5UsageEvents(events)
	if len(usage) == 0 {
		t.Fatalf("expected token_usage event, got %+v", events)
	}
	last := usage[len(usage)-1]
	if last["upstream_compaction"] != true {
		t.Fatalf("upstream_compaction marker = %v, want true", last["upstream_compaction"])
	}
	tr := &Translator{}
	chatEvents := tr.FeedEvent("token_usage", last)
	if len(chatEvents) != 1 || chatEvents[0].Usage == nil || chatEvents[0].Usage.PromptTokens != 110983 {
		t.Fatalf("translated usage = %+v, want real prompt_tokens=110983", chatEvents)
	}
}

func TestV5AdaptNormalTurnDoesNotMarkCompaction(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "event: token_usage\ndata: {\"prompt_tokens\":695784,\"completion_tokens\":500,\"total_tokens\":696284}\n\n")
		fmt.Fprint(w, "event: request_completion\ndata: {\"status\":\"success\",\"finish_reason\":\"stop\"}\n\n")
	}))
	defer server.Close()

	cfg := &config.Config{ModelGateway: server.URL, UsageAPIHost: server.URL}
	ep := Endpoints{ModelGateway: server.URL}
	turn := &NativeTurn{ConversationID: "conv-normal-" + fmt.Sprint(time.Now().UnixNano()), ContextID: "ctx-normal", Protocol: "v5", UserMessageID: "m1", RequestSeq: 1}
	events := runV5CompactionSSE(t, cfg, ep, server.Client(), turn)

	usage := findV5UsageEvents(events)
	if len(usage) == 0 {
		t.Fatalf("expected token_usage event, got %+v", events)
	}
	if usage[len(usage)-1]["upstream_compaction"] == true {
		t.Fatalf("normal turn should not be marked as compacted: %+v", usage)
	}
}

func TestV5AdaptCrossTurnPromptDropMarksCompaction(t *testing.T) {
	var hits int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		n := atomic.AddInt32(&hits, 1)
		if n == 1 {
			fmt.Fprint(w, "event: token_usage\ndata: {\"prompt_tokens\":695784,\"completion_tokens\":800,\"total_tokens\":696584}\n\n")
		} else {
			fmt.Fprint(w, "event: token_usage\ndata: {\"prompt_tokens\":110983,\"completion_tokens\":900,\"total_tokens\":111883}\n\n")
		}
		fmt.Fprint(w, "event: request_completion\ndata: {\"status\":\"success\",\"finish_reason\":\"stop\"}\n\n")
	}))
	defer server.Close()

	cfg := &config.Config{ModelGateway: server.URL, UsageAPIHost: server.URL}
	ep := Endpoints{ModelGateway: server.URL}
	convID := fmt.Sprintf("conv-drop-%d", time.Now().UnixNano())
	ctxID := "ctx-" + convID

	turn1 := &NativeTurn{ConversationID: convID, ContextID: ctxID, Protocol: "v5", UserMessageID: "m1", RequestSeq: 1}
	e1 := findV5UsageEvents(runV5CompactionSSE(t, cfg, ep, server.Client(), turn1))
	if len(e1) == 0 || e1[len(e1)-1]["upstream_compaction"] == true {
		t.Fatalf("turn1 should establish baseline without compaction mark: %+v", e1)
	}

	// 第二轮没有任何 compaction SSE 事件，只有 prompt_tokens 从 695784 骤降到 110983（约 16%）。
	turn2 := &NativeTurn{ConversationID: convID, ContextID: ctxID, Protocol: "v5", UserMessageID: "m2", RequestSeq: 2}
	e2 := findV5UsageEvents(runV5CompactionSSE(t, cfg, ep, server.Client(), turn2))
	if len(e2) == 0 {
		t.Fatalf("turn2 missing token_usage")
	}
	last := e2[len(e2)-1]
	if last["upstream_compaction"] != true {
		t.Fatalf("turn2 prompt drop should mark upstream_compaction=true, got %+v", last)
	}
	gotPrompt := 0
	switch u := last["usage"].(type) {
	case map[string]int:
		gotPrompt = u["prompt_tokens"]
	case map[string]any:
		gotPrompt = toIntMust(u["prompt_tokens"])
	}
	if gotPrompt != 110983 {
		t.Fatalf("turn2 usage prompt_tokens should stay real 110983, got %+v", last)
	}
}

func toIntMust(v any) int {
	n, _ := toInt(v)
	return n
}
