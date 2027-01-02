package upstream

import (
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/many-mouth/many-mouth/internal/core/model"
)

func TestSSEReaderAcceptsLargeDataLine(t *testing.T) {
	payload := `{"delta":"` + strings.Repeat("a", 9*1024*1024) + `"}`
	r := NewSSEReader(strings.NewReader("event: output\ndata: " + payload + "\n\n"))
	ev, err := r.Next()
	if err != nil {
		t.Fatalf("Next large line error: %v", err)
	}
	if ev.Name != "output" || ev.Data != payload {
		t.Fatalf("large event mismatch: name=%q len=%d want_len=%d", ev.Name, len(ev.Data), len(payload))
	}
}

func TestSSEReader(t *testing.T) {
	input := ": keepalive\n\nevent: text_delta\ndata: {\"delta\":\"hi\"}\n\n" +
		"event: done\ndata: {\"finish_reason\":\"stop\"}\n\ndata: [DONE]\n"
	r := NewSSEReader(strings.NewReader(input))
	var events []SSEEvent
	for {
		ev, err := r.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("Next error: %v", err)
		}
		events = append(events, ev)
	}
	if len(events) != 3 {
		t.Fatalf("got %d events: %+v", len(events), events)
	}
	if events[0].Name != "text_delta" || events[0].Data != `{"delta":"hi"}` {
		t.Fatalf("unexpected first event: %+v", events[0])
	}
	if events[1].Name != "done" {
		t.Fatalf("unexpected second event: %+v", events[1])
	}
	if events[2].Data != "[DONE]" {
		t.Fatalf("unexpected third event: %+v", events[2])
	}
}

func TestTranslatorTextReasoningUsageFinish(t *testing.T) {
	tr := &Translator{}
	// output 思考阶段 -> reasoning_delta
	evs := tr.FeedEvent("output", map[string]any{"response": "先想", "phase": "thinking"})
	if len(evs) != 1 || evs[0].Type != model.EventReasoningDelta || evs[0].Reasoning != "先想" {
		t.Fatalf("thinking output = %+v", evs)
	}
	// output 正文 -> text_delta
	evs = tr.FeedEvent("output", map[string]any{"response": "你好"})
	if len(evs) != 1 || evs[0].Type != model.EventTextDelta || evs[0].Text != "你好" {
		t.Fatalf("text output = %+v", evs)
	}
	// text_delta / reasoning_delta
	evs = tr.FeedEvent("text_delta", map[string]any{"delta": "!"})
	if len(evs) != 1 || evs[0].Text != "!" {
		t.Fatalf("text_delta = %+v", evs)
	}
	evs = tr.FeedEvent("reasoning_delta", map[string]any{"delta": "再想"})
	if len(evs) != 1 || evs[0].Type != model.EventReasoningDelta || evs[0].Reasoning != "再想" {
		t.Fatalf("reasoning_delta = %+v", evs)
	}
	// token_usage
	evs = tr.FeedEvent("token_usage", map[string]any{"usage": map[string]any{"prompt_tokens": 10, "completion_tokens": 5}})
	if len(evs) != 1 || evs[0].Type != model.EventUsage || evs[0].Usage == nil {
		t.Fatalf("usage = %+v", evs)
	}
	if evs[0].Usage.TotalTokens != 15 || evs[0].Usage.PromptTokens != 10 {
		t.Fatalf("usage values = %+v", evs[0].Usage)
	}
	// done -> finish length
	evs = tr.FeedEvent("done", map[string]any{"finish_reason": "max_tokens"})
	if len(evs) != 1 || evs[0].Type != model.EventFinish || evs[0].FinishReason != "length" {
		t.Fatalf("finish = %+v", evs)
	}
	if !tr.sawDone {
		t.Fatal("sawDone should be true")
	}
}

func TestTranslatorErrorClassification(t *testing.T) {
	cases := []struct {
		payload  string
		wantStat int
		wantCode string
	}{
		{`{"code":1002,"message":"cannot verify"}`, 401, "1002"},
		{`{"code":"4001","message":"param is invalid"}`, 400, "4001"},
		{`{"code":429,"message":"too many requests"}`, 429, "429"},
		{`{"code":"991210","message":"busy"}`, 503, "991210"},
		{`{"code":4008,"message":"Your requests have exceeded the quota"}`, 502, "4008"},
	}
	for _, tc := range cases {
		tr := &Translator{}
		var data map[string]any
		if err := json.Unmarshal([]byte(tc.payload), &data); err != nil {
			t.Fatalf("payload %s: unmarshal: %v", tc.payload, err)
		}
		evs := tr.FeedEvent("error", data)
		if len(evs) != 1 || evs[0].Type != model.EventError || evs[0].Err == nil {
			t.Fatalf("payload %s: events = %+v", tc.payload, evs)
		}
		if evs[0].Err.Status != tc.wantStat || evs[0].Err.Code != tc.wantCode {
			t.Fatalf("payload %s: status=%d code=%q, want %d/%q", tc.payload, evs[0].Err.Status, evs[0].Err.Code, tc.wantStat, tc.wantCode)
		}
	}
}

func TestMapUsageNested(t *testing.T) {
	raw := map[string]any{
		"data": map[string]any{
			"usage": map[string]any{
				"input_tokens":      10,
				"output_tokens":     4,
				"total_tokens":      14,
				"reasoning_tokens":  2,
				"cache_read_tokens": 3,
			},
		},
	}
	u := MapUsage(raw)
	if u == nil {
		t.Fatal("usage is nil")
	}
	if u.PromptTokens != 10 || u.CompletionTokens != 4 || u.TotalTokens != 14 {
		t.Fatalf("unexpected usage: %+v", u)
	}
	if u.ReasoningTokens != 2 || u.CachedTokens != 3 {
		t.Fatalf("unexpected details: %+v", u)
	}
	if MapUsage("not-a-map") != nil {
		t.Fatal("non-map should yield nil")
	}
}

func TestResolveModel(t *testing.T) {
	catalog := map[string]any{
		"groups": map[string]any{
			"ide": map[string]any{
				"label": "IDE Agent",
				"models": []any{
					map[string]any{
						"config_name":     "deepseek-v4.1-flash",
						"display_name":    "DeepSeek V4.1 Flash",
						"functions":       []any{"chat_v3"},
						"provider_models": []any{"deepseek-v4.1-flash__dev", "deepseek-v4.1-flash__max"},
						"config_source":   1,
					},
				},
			},
		},
	}
	resolved := ResolveModel(catalog, "ide-deepseek-v4.1-flash", false, "")
	if resolved == nil {
		t.Fatal("resolved is nil")
	}
	if resolved.ConfigName != "deepseek-v4.1-flash" || resolved.ModelName != "deepseek-v4.1-flash__dev" {
		t.Fatalf("unexpected resolved: %+v", resolved)
	}
	if resolved.RawChatFunction != "chat_v3" || resolved.Web {
		t.Fatalf("unexpected channel info: %+v", resolved)
	}
	maxResolved := ResolveModel(catalog, "ide-deepseek-v4.1-flash__max", false, "")
	if maxResolved == nil || maxResolved.ModelName != "deepseek-v4.1-flash__max" || !maxResolved.MaxModeApplied {
		t.Fatalf("unexpected max resolved: %+v", maxResolved)
	}
	if ResolveModel(catalog, "deepseek-v4.1-flash", false, "") != nil {
		t.Fatal("model without channel prefix should not resolve")
	}
}
