package protocol

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/many-mouth/many-mouth/internal/core/model"
)

func TestEstimateAnthropicTokens(t *testing.T) {
	body := map[string]any{
		"system":   "hello",
		"messages": []any{map[string]any{"role": "user", "content": "你好世界"}},
	}
	got := EstimateAnthropicTokens(body)
	// hello -> (5+3)/4 = 2；你好世界 -> 4；合计 6
	if got != 6 {
		t.Fatalf("tokens = %d, want 6", got)
	}
	if EstimateTextTokens("你好") != 2 || EstimateTextTokens("abcd") != 1 || EstimateTextTokens("") != 0 {
		t.Fatal("EstimateTextTokens mismatch")
	}
	if out, clipped := TruncateToTokens("你好世界", 2); out != "你好" || !clipped {
		t.Fatalf("truncate = %q %v", out, clipped)
	}
	imgBody := map[string]any{"messages": []any{map[string]any{
		"role": "user", "content": []any{map[string]any{"type": "image"}},
	}}}
	if EstimateAnthropicTokens(imgBody) != 4000 {
		t.Fatal("image tokens should be 4000")
	}
}

func TestEncodeAnthropicNonStream(t *testing.T) {
	req := &model.ChatRequest{Model: "claude-x"}
	events := []model.ChatEvent{
		{Type: model.EventTextDelta, Text: "Hello"},
		{Type: model.EventToolCallDelta, ToolCall: &model.ToolCallDelta{Index: 0, ID: "call_1", Name: "get_weather", Arguments: `{"city":"北京"}`}},
		{Type: model.EventUsage, Usage: &model.Usage{PromptTokens: 10, CompletionTokens: 5, CachedTokens: 2}},
		{Type: model.EventFinish, FinishReason: "tool_calls"},
	}
	raw, err := EncodeAnthropicNonStream(req, events, 0)
	if err != nil {
		t.Fatal(err)
	}
	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatal(err)
	}
	if body["type"] != "message" || body["model"] != "claude-x" || body["stop_reason"] != "tool_use" {
		t.Fatalf("unexpected payload: %+v", body)
	}
	content := body["content"].([]any)
	if len(content) != 2 {
		t.Fatalf("content len=%d: %+v", len(content), content)
	}
	if content[0].(map[string]any)["text"] != "Hello" {
		t.Fatalf("text mismatch: %+v", content[0])
	}
	tool := content[1].(map[string]any)
	if tool["type"] != "tool_use" || tool["id"] != "call_1" || tool["name"] != "get_weather" {
		t.Fatalf("tool mismatch: %+v", tool)
	}
	usage := body["usage"].(map[string]any)
	if usage["input_tokens"] != float64(8) || usage["cache_read_input_tokens"] != float64(2) || usage["output_tokens"] != float64(5) {
		t.Fatalf("usage mismatch: %+v", usage)
	}

	// max_tokens 截断
	textEvents := []model.ChatEvent{{Type: model.EventTextDelta, Text: "你好世界"}, {Type: model.EventFinish, FinishReason: "stop"}}
	raw2, _ := EncodeAnthropicNonStream(req, textEvents, 2)
	var body2 map[string]any
	_ = json.Unmarshal(raw2, &body2)
	if body2["stop_reason"] != "max_tokens" {
		t.Fatalf("expected max_tokens, got %+v", body2)
	}
}

func TestEncodeResponsesNonStream(t *testing.T) {
	req := &model.ChatRequest{Model: "gpt-x"}
	parallel := false
	events := []model.ChatEvent{
		{Type: model.EventReasoningDelta, Reasoning: "think"},
		{Type: model.EventTextDelta, Text: "done"},
		{Type: model.EventToolCallDelta, ToolCall: &model.ToolCallDelta{Index: 0, ID: "call_1", Name: "shell", Arguments: `{"input":"ls"}`}},
		{Type: model.EventToolCallDelta, ToolCall: &model.ToolCallDelta{Index: 1, ID: "call_2", Name: "get_weather", Arguments: `{"city":"北京"}`}},
		{Type: model.EventUsage, Usage: &model.Usage{PromptTokens: 7, CompletionTokens: 3, TotalTokens: 10}},
		{Type: model.EventFinish, FinishReason: "tool_calls"},
	}
	res, err := EncodeResponsesNonStream(req, events, ResponsesNonStreamOptions{
		Model: "gpt-x", PreviousResponseID: "resp_prev", CustomTools: []string{"shell"}, ParallelToolCalls: &parallel,
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.ResponseID == "" || res.Response["status"] != "completed" || res.Response["previous_response_id"] != "resp_prev" || res.Response["parallel_tool_calls"] != false {
		t.Fatalf("response mismatch: %+v", res.Response)
	}
	output := res.Response["output"].([]any)
	if len(output) != 4 {
		t.Fatalf("output len=%d: %+v", len(output), output)
	}
	if output[0].(map[string]any)["type"] != "reasoning" || output[1].(map[string]any)["type"] != "message" {
		t.Fatalf("output order mismatch: %+v", output)
	}
	custom := output[2].(map[string]any)
	if custom["type"] != "custom_tool_call" || custom["input"] != "ls" || custom["call_id"] != "call_1" {
		t.Fatalf("custom call mismatch: %+v", custom)
	}
	fn := output[3].(map[string]any)
	if fn["type"] != "function_call" || fn["arguments"] != `{"city":"北京"}` {
		t.Fatalf("function call mismatch: %+v", fn)
	}
	if res.Assistant == nil || res.Assistant["role"] != "assistant" {
		t.Fatalf("assistant mismatch: %+v", res.Assistant)
	}
}

func TestAnthropicStreamMaxTokens(t *testing.T) {
	enc := NewAnthropicStreamEncoder(Options{Model: "m", MaxTokens: 1})
	raw1, err := enc.Encode(model.ChatEvent{Type: model.EventTextDelta, Text: "你好"})
	if err != nil {
		t.Fatal(err)
	}
	raw2, err := enc.Encode(model.ChatEvent{Type: model.EventTextDelta, Text: "世界"})
	if err != nil {
		t.Fatal(err)
	}
	tail, err := enc.Finish()
	if err != nil {
		t.Fatal(err)
	}
	all := append(append(raw1, raw2...), tail...)
	items := parseSSE(t, all)
	for _, item := range items {
		if item.event == "content_block_delta" {
			if d := asMap(t, item.data["delta"])["text"]; d != "你" {
				t.Fatalf("unexpected text delta: %v", d)
			}
		}
	}
	last := items[len(items)-2]
	if last.event != "message_delta" || asMap(t, last.data["delta"])["stop_reason"] != "max_tokens" {
		t.Fatalf("expected max_tokens stop: %+v", items)
	}
}

func TestResponsesStreamCustomToolAndPreviousID(t *testing.T) {
	parallel := false
	enc := NewResponsesStreamEncoder(Options{
		Model: "m", PreviousResponseID: "resp_prev", CustomTools: []string{"shell"}, ParallelToolCalls: &parallel,
	})
	raw, err := enc.Encode(model.ChatEvent{Type: model.EventToolCallDelta, ToolCall: &model.ToolCallDelta{Index: 0, ID: "call_1", Name: "shell", Arguments: `{"input":"ls"}`}})
	if err != nil {
		t.Fatal(err)
	}
	tail, err := enc.Finish()
	if err != nil {
		t.Fatal(err)
	}
	all := append(raw, tail...)
	items := parseSSE(t, all)
	names := make([]string, 0, len(items))
	for _, item := range items {
		names = append(names, item.event)
	}
	joined := strings.Join(names, ",")
	if !strings.Contains(joined, "response.custom_tool_call_input.delta") || !strings.Contains(joined, "response.custom_tool_call_input.done") {
		t.Fatalf("missing custom tool events: %s", joined)
	}
	completed := asMap(t, items[len(items)-1].data["response"])
	if completed["previous_response_id"] != "resp_prev" || completed["parallel_tool_calls"] != false {
		t.Fatalf("completed mismatch: %+v", completed)
	}
	output := completed["output"].([]any)
	item := output[0].(map[string]any)
	if item["type"] != "custom_tool_call" || item["input"] != "ls" {
		t.Fatalf("custom output mismatch: %+v", item)
	}
}
