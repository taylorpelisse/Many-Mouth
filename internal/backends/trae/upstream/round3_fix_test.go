package upstream

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/model"
)

func collectArgFragments(events []model.ChatEvent) string {
	var b strings.Builder
	for _, ev := range events {
		if ev.ToolCall != nil {
			b.WriteString(ev.ToolCall.Arguments)
		}
	}
	return b.String()
}

func streamTestTranslator() *Translator {
	return &Translator{
		StreamToolArgs: true,
		ToolSchemas: map[string]map[string]any{
			"f": {"properties": map[string]any{
				"a": map[string]any{"type": "string"},
				"b": map[string]any{"type": "string"},
			}},
		},
	}
}

func TestStreamCallParamsPreservesUpstreamOrder(t *testing.T) {
	tr := streamTestTranslator()
	first := collectArgFragments(tr.FeedEvent("tool_call_params", map[string]any{
		"id": "c1", "name": "f", "params": map[string]string{"b": "x"},
	}))
	if first != `{"b":"x` {
		t.Fatalf("first fragments = %q", first)
	}
	grew := collectArgFragments(tr.FeedEvent("tool_call_params", map[string]any{
		"id": "c1", "name": "f",
		"params":       map[string]string{"b": "xz", "a": "y"},
		"params_order": []string{"b", "a"},
	}))
	if grew != `z","a":"y` {
		t.Fatalf("grew fragments = %q, want old-field delta before new field", grew)
	}
	finished := tr.FeedEvent("tool_call_done", map[string]any{
		"id": "c1", "name": "f", "arguments": `{"b":"xz","a":"y"}`,
	})
	full := first + grew + collectArgFragments(finished)
	if full != `{"b":"xz","a":"y"}` {
		t.Fatalf("streamed arguments = %q", full)
	}
}

func TestStreamCallParamsDeterministicWithoutOrderMetadata(t *testing.T) {
	for i := 0; i < 40; i++ {
		tr := streamTestTranslator()
		e1 := tr.streamCallParams(map[string]any{"id": "c", "name": "f", "params": map[string]any{"b": "x"}})
		e2 := tr.streamCallParams(map[string]any{"id": "c", "name": "f", "params": map[string]any{"a": "y", "b": "xz"}})
		if collectArgFragments(e1) != `{"b":"x` {
			t.Fatalf("run %d first = %q", i, collectArgFragments(e1))
		}
		if got := collectArgFragments(e2); got != `z","a":"y` {
			t.Fatalf("run %d second = %q, old-field delta must come before new field", i, got)
		}
	}
}

func TestFinishStreamedArgumentsPreservesParsedOrder(t *testing.T) {
	tr := streamTestTranslator()
	tr.streamCallParams(map[string]any{"id": "c", "name": "f", "params": map[string]any{"a": "x"}})
	ev := tr.streamCallDone(map[string]any{
		"id": "c", "name": "f", "arguments": `{"a":"x","z":1,"m":2}`,
	})
	suffix := collectArgFragments(ev)
	if suffix != `","z":1,"m":2}` {
		t.Fatalf("suffix = %q", suffix)
	}
}

func TestNativeAdaptPendingFiltersEmptyName(t *testing.T) {
	input := make(chan NativeSSEEvent, 8)
	input <- NativeSSEEvent{Event: "tool_call", Data: map[string]any{"toolcall_id": "empty", "arguments": "{}"}}
	input <- NativeSSEEvent{Event: "tool_call", Data: map[string]any{"toolcall_id": "c2", "tool_name": "Read", "arguments": `{"path":"a"}`}}
	input <- NativeSSEEvent{Event: "done", Data: map[string]any{}}
	close(input)
	turn := &NativeTurn{}
	for range NativeAdapt(context.Background(), input, turn, map[string]string{}, NativeAdaptOptions{}) {
	}
	if len(turn.Pending) != 1 || strValue(turn.Pending[0]["id"]) != "c2" {
		t.Fatalf("pending = %#v, want only named call c2", turn.Pending)
	}
}

func TestV5AdaptParamsOrderAndTranslatorStreaming(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "event: context_config\ndata: {\"context_id\":\"ctx-1\"}\n\n")
		fmt.Fprint(w, "event: tool_call_delta\ndata: {\"tool_call_id\":\"t1\",\"tool_name\":\"DeferExecuteTool\",\"arguments_delta\":\"{\\\"toolName\\\":\\\"mcp_local_Read\\\",\\\"params\\\":{\\\"z\\\":\\\"a\\\",\\\"a\\\":\\\"b\\\"}}\"}\n\n")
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
	var events []map[string]any
	for ev := range ch {
		events = append(events, ev)
	}
	foundOrder := false
	for _, ev := range events {
		if strValue(ev["event"]) != "tool_call_params" {
			continue
		}
		data, _ := ev["data"].(map[string]any)
		order, _ := data["params_order"].([]string)
		if reflect.DeepEqual(order, []string{"z", "a"}) {
			foundOrder = true
		}
	}
	if !foundOrder {
		t.Fatalf("tool_call_params missing upstream params_order: %#v", events)
	}
	tr := &Translator{
		StreamToolArgs: true, ToolsExpected: true,
		ToolSchemas: map[string]map[string]any{
			"Read": {"properties": map[string]any{
				"z": map[string]any{"type": "string"},
				"a": map[string]any{"type": "string"},
			}},
		},
	}
	var args strings.Builder
	for _, ev := range events {
		name, _ := ev["event"].(string)
		data, _ := ev["data"].(map[string]any)
		for _, out := range tr.FeedEvent(name, data) {
			if out.ToolCall != nil {
				args.WriteString(out.ToolCall.Arguments)
			}
		}
	}
	if got := args.String(); got != `{"z":"a","a":"b"}` {
		t.Fatalf("streamed arguments = %q, want upstream order", got)
	}
}

func TestTranslatorMarksTruncatedOnDroppedToolCall(t *testing.T) {
	truncatedText := "partial <" + "trae_mouth_tool_call>{\"name\":\"Read\",\"arguments\":{\"path\":\"a"
	var finish *model.ChatEvent
	tr := &Translator{ToolsExpected: true}
	tr.FeedEvent("text_delta", map[string]any{"delta": truncatedText})
	events := tr.FeedEvent("done", map[string]any{})
	for i := range events {
		if events[i].Type == model.EventFinish {
			finish = &events[i]
		}
	}
	if finish == nil || !finish.Truncated || finish.FinishReason != "length" {
		t.Fatalf("finish event = %+v (all=%+v), want truncated length", finish, events)
	}

	tr = &Translator{ToolsExpected: true}
	tr.FeedEvent("text_delta", map[string]any{"delta": "<" + "trae_mouth_tool_call>{\"name\":\"Read\",\"arguments\":{\"path\":\"a"})
	last := tr.Finalize()
	if last == nil || last[len(last)-1].Type != model.EventError || !last[len(last)-1].Truncated {
		t.Fatalf("finalized events = %+v, want truncated tool_call_failed error", last)
	}
}
