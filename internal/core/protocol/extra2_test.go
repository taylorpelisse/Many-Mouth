package protocol

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/many-mouth/many-mouth/internal/core/model"
)

func TestParseOpenAIFileVideoAndUnknownBlocks(t *testing.T) {
	body := `{"model":"m","messages":[{"role":"user","content":[
		{"type":"input_file","file":{"filename":"doc.pdf","file_data":"data:application/pdf;base64,QQ=="}},
		{"type":"document","source":{"type":"base64","media_type":"text/plain","data":"aGk="}},
		{"type":"attachment","filename":"x.bin","mime_type":"application/octet-stream","file_data":"data:application/octet-stream;base64,AA=="},
		{"type":"video_url","video_url":{"url":"https://x/v.mp4"}},
		{"type":"input_video","video":{"url":"data:video/mp4;base64,AAA"}},
		{"type":"mystery","foo":1,"text":"hi"}
	]}]}`
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body))
	parsed, err := ParseOpenAIChatRequest(req, 1<<20)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	parts := parsed.Messages[0].Content
	if len(parts) != 6 {
		t.Fatalf("parts len=%d: %+v", len(parts), parts)
	}
	if parts[0].Type != "input_file" || parts[0].FileName != "doc.pdf" || parts[0].MimeType != "application/pdf" || parts[0].Data != "QQ==" {
		t.Fatalf("input_file mismatch: %+v", parts[0])
	}
	if parts[1].Type != "document" || parts[1].MimeType != "text/plain" || parts[1].Data != "aGk=" {
		t.Fatalf("document mismatch: %+v", parts[1])
	}
	if parts[2].Type != "attachment" || parts[2].FileName != "x.bin" || parts[2].Data != "AA==" {
		t.Fatalf("attachment mismatch: %+v", parts[2])
	}
	if parts[3].Type != "video_url" || parts[3].ImageURL != "https://x/v.mp4" {
		t.Fatalf("video_url mismatch: %+v", parts[3])
	}
	if parts[4].Type != "input_video" || parts[4].MimeType != "video/mp4" || parts[4].Data != "AAA" {
		t.Fatalf("input_video mismatch: %+v", parts[4])
	}
	if parts[5].Type != "mystery" || parts[5].Text != "hi" || len(parts[5].Raw) == 0 || !strings.Contains(string(parts[5].Raw), `"foo":1`) {
		t.Fatalf("unknown block mismatch: %+v raw=%s", parts[5], parts[5].Raw)
	}
}

func TestClientIPIgnoresForwardedHeaders(t *testing.T) {
	req := httptest.NewRequest("GET", "/", nil)
	req.RemoteAddr = "10.1.2.3:4567"
	req.Header.Set("X-Forwarded-For", "1.2.3.4")
	req.Header.Set("X-Real-Ip", "5.6.7.8")
	if got := clientIP(req); got != "10.1.2.3" {
		t.Fatalf("clientIP = %q, want remote addr", got)
	}
	if got := clientIP(nil); got != "" {
		t.Fatalf("nil clientIP = %q", got)
	}
}

func TestOpenAIUsageCacheFields(t *testing.T) {
	req := &model.ChatRequest{Model: "m"}
	raw, err := EncodeOpenAINonStream(req, []model.ChatEvent{
		{Type: model.EventTextDelta, Text: "ok"},
		{Type: model.EventUsage, Usage: &model.Usage{PromptTokens: 10, CompletionTokens: 5, CachedTokens: 3, CacheCreationTokens: 2}},
		{Type: model.EventFinish, FinishReason: "stop"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatal(err)
	}
	usage := body["usage"].(map[string]any)
	if usage["prompt_cache_hit_tokens"] != float64(3) || usage["prompt_cache_miss_tokens"] != float64(7) {
		t.Fatalf("cache hit/miss mismatch: %+v", usage)
	}
	if usage["cache_read_input_tokens"] != float64(3) || usage["cache_creation_input_tokens"] != float64(2) {
		t.Fatalf("cache raw fields mismatch: %+v", usage)
	}
	if usage["prompt_tokens_details"].(map[string]any)["cached_tokens"] != float64(3) {
		t.Fatalf("prompt_tokens_details mismatch: %+v", usage)
	}
}

func TestOpenAIMaxTokensAndFingerprint(t *testing.T) {
	req := &model.ChatRequest{Model: "m", MaxTokens: 2}
	raw, err := EncodeOpenAINonStream(req, []model.ChatEvent{
		{Type: model.EventTextDelta, Text: "你好世界"},
		{Type: model.EventFinish, FinishReason: "stop"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatal(err)
	}
	if body["system_fingerprint"] != systemFingerprint("m") {
		t.Fatalf("missing fingerprint: %+v", body)
	}
	choice := body["choices"].([]any)[0].(map[string]any)
	if choice["finish_reason"] != "length" {
		t.Fatalf("expected length, got %+v", choice)
	}
	msg := choice["message"].(map[string]any)
	if msg["content"] != "你好" {
		t.Fatalf("content=%v want 你好", msg["content"])
	}

	enc := NewOpenAIStreamEncoder(Options{Model: "m", MaxTokens: 1})
	part1, _ := enc.Encode(model.ChatEvent{Type: model.EventTextDelta, Text: "abcd"})
	part2, _ := enc.Encode(model.ChatEvent{Type: model.EventTextDelta, Text: "efgh"})
	tail, _ := enc.Finish()
	all := string(append(append(part1, part2...), tail...))
	if !strings.Contains(all, `"content":"abcd"`) || strings.Contains(all, `"content":"efgh"`) {
		t.Fatalf("unexpected clipped stream: %s", all)
	}
	if !strings.Contains(all, `"finish_reason":"length"`) || !strings.Contains(all, `"system_fingerprint"`) {
		t.Fatalf("missing length/fingerprint: %s", all)
	}

	errEnc := NewOpenAIStreamEncoder(Options{Model: "m"})
	e1, _ := errEnc.Encode(model.ChatEvent{Type: model.EventError, Err: model.NewAPIError(502, "x", "boom")})
	e2, _ := errEnc.Finish()
	joined := string(append(e1, e2...))
	if !strings.Contains(joined, `"type":"upstream_error"`) || !strings.Contains(joined, "data: [DONE]") {
		t.Fatalf("unexpected error stream: %s", joined)
	}
	if strings.Contains(joined, `"finish_reason":"stop"`) {
		t.Fatalf("error stream must not fake finish_reason=stop: %s", joined)
	}
}

func TestAnthropicThinkingToolErrorAndResponsesStore(t *testing.T) {
	body := `{"model":"m","max_tokens":100,"thinking":{"type":"enabled","budget_tokens":16000},"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"c1","is_error":true,"content":"boom"}]}]}`
	req, err := ParseAnthropicMessagesRequest(httptest.NewRequest("POST", "/v1/messages", strings.NewReader(body)), 0)
	if err != nil {
		t.Fatal(err)
	}
	if !req.Thinking || req.ReasoningEffort != "high" {
		t.Fatalf("thinking=%v effort=%q", req.Thinking, req.ReasoningEffort)
	}
	if len(req.Messages) != 1 || req.Messages[0].Role != model.RoleTool || !req.Messages[0].IsError {
		t.Fatalf("tool error not parsed: %+v", req.Messages)
	}

	enc := NewAnthropicStreamEncoder(Options{Model: "m", Thinking: true})
	raw, _ := enc.Encode(model.ChatEvent{Type: model.EventReasoningDelta, Reasoning: "想"})
	raw2, _ := enc.Encode(model.ChatEvent{Type: model.EventTextDelta, Text: "答"})
	tail, _ := enc.Finish()
	all := string(append(append(raw, raw2...), tail...))
	if !strings.Contains(all, `"type":"thinking"`) || !strings.Contains(all, `"thinking_delta"`) {
		t.Fatalf("missing thinking block: %s", all)
	}

	storeFalse := false
	renc := NewResponsesStreamEncoder(Options{Model: "m", Store: &storeFalse})
	r1, _ := renc.Encode(model.ChatEvent{Type: model.EventTextDelta, Text: "hi"})
	r2, _ := renc.Encode(model.ChatEvent{Type: model.EventFinish, FinishReason: "length"})
	r3, _ := renc.Finish()
	rall := string(append(append(r1, r2...), r3...))
	if !strings.Contains(rall, "event: response.incomplete") || !strings.Contains(rall, `"store":false`) {
		t.Fatalf("unexpected responses stream: %s", rall)
	}
}
