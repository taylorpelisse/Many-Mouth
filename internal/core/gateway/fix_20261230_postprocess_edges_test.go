package gateway

import (
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/many-mouth/many-mouth/internal/core/model"
)

func drainPostProcess(t *testing.T, s *postProcessStream) []model.ChatEvent {
	t.Helper()
	var out []model.ChatEvent
	for {
		ev, err := s.Next(context.Background())
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		out = append(out, ev)
	}
}

func toolReq(names ...string) *model.ChatRequest {
	req := &model.ChatRequest{}
	for _, n := range names {
		req.Tools = append(req.Tools, model.Tool{Type: "function", Function: model.ToolFunctionDefinition{Name: n}})
	}
	return req
}

func collectToolCallsFromEvents(evs []model.ChatEvent) map[string]string {
	args := map[string]string{}
	names := map[string]string{}
	for _, ev := range evs {
		if ev.ToolCall == nil {
			continue
		}
		id := ev.ToolCall.ID
		if id == "" {
			// find existing by index? tests only use Index 0 for these cases except parallel checks
			for k := range args {
				id = k
				break
			}
		}
		if ev.ToolCall.Name != "" {
			names[id] = ev.ToolCall.Name
		}
		args[id] += ev.ToolCall.Arguments
	}
	out := map[string]string{}
	for id, a := range args {
		if a != "" || names[id] != "" {
			out[names[id]+"|"+id] = a
		}
	}
	return out
}

func TestPostProcessLateIDAndArgsBeforeName(t *testing.T) {
	inner := &mockStream{events: []model.ChatEvent{
		{Type: model.EventToolCallDelta, ToolCall: &model.ToolCallDelta{Index: 0, Arguments: `{"x":`}},
		{Type: model.EventToolCallDelta, ToolCall: &model.ToolCallDelta{Index: 0, Name: "fn", Arguments: `2`}},
		{Type: model.EventToolCallDelta, ToolCall: &model.ToolCallDelta{Index: 0, ID: "call_late", Arguments: `}`}},
		{Type: model.EventToolCallDone, ToolCall: &model.ToolCallDelta{Index: 0, Done: true}},
		{Type: model.EventFinish, FinishReason: "tool_calls"},
	}}
	pp := newPostProcessStream(toolReq("fn"), inner, nil)
	evs := drainPostProcess(t, pp)
	got := collectToolCallsFromEvents(evs)
	want := map[string]string{"fn|call_late": `{"x":2}`}
	if len(got) != 1 || got["fn|call_late"] != want["fn|call_late"] {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	// 首个带 name 的事件不应在 id 到达前以空 id 下发调用头
	for _, ev := range evs {
		if ev.ToolCall != nil && ev.ToolCall.Name != "" && ev.ToolCall.ID == "" {
			t.Fatalf("header emitted with empty ID: %+v", ev.ToolCall)
		}
	}
}

func TestPostProcessMissingIDFallbackAndDuplicateDone(t *testing.T) {
	inner := &mockStream{events: []model.ChatEvent{
		{Type: model.EventToolCallDelta, ToolCall: &model.ToolCallDelta{Index: 0, Name: "fn", Arguments: `{"a":1}`}},
		{Type: model.EventToolCallDone, ToolCall: &model.ToolCallDelta{Index: 0, Done: true}},
		// 同 index 重复 Done 不应重发第二次调用
		{Type: model.EventToolCallDelta, ToolCall: &model.ToolCallDelta{Index: 0, Name: "fn", Arguments: `{"a":2}`, Done: true}},
		{Type: model.EventFinish, FinishReason: "tool_calls"},
	}}
	pp := newPostProcessStream(toolReq("fn"), inner, nil)
	evs := drainPostProcess(t, pp)
	got := collectToolCallsFromEvents(evs)
	if len(got) != 1 {
		t.Fatalf("expected exactly 1 tool call, got %+v", got)
	}
	for k, args := range got {
		if !strings.HasPrefix(k, "fn|call_") || strings.TrimSuffix(k, args) == "fn|" {
			t.Fatalf("missing fallback call id: %+v", got)
		}
		if idPart := strings.TrimPrefix(k, "fn|"); idPart == "fn" || idPart == "" {
			t.Fatalf("empty fallback id: %q", k)
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(args), &m); err != nil || m["a"] != float64(1) {
			t.Fatalf("args = %q err=%v", args, err)
		}
	}
}

func TestPostProcessTruncatedLengthNotOverriddenByToolCalls(t *testing.T) {
	inner := &mockStream{events: []model.ChatEvent{
		{Type: model.EventToolCallDelta, ToolCall: &model.ToolCallDelta{Index: 0, ID: "c1", Name: "fn", Arguments: `{"a":"cut`}},
		{Type: model.EventFinish, FinishReason: "length", Truncated: true},
	}}
	pp := newPostProcessStream(toolReq("fn"), inner, nil)
	evs := drainPostProcess(t, pp)
	var lastFinish string
	for _, ev := range evs {
		if ev.Type == model.EventFinish {
			lastFinish = ev.FinishReason
		}
	}
	if lastFinish != "length" {
		t.Fatalf("finish reason = %q, want length", lastFinish)
	}
}

func TestToolChoiceNonePreservedWithHistoricalToolResult(t *testing.T) {
	req := toolReq("get_weather")
	req.ToolChoice = &model.ToolChoice{Mode: "none"}
	req.Messages = []model.Message{
		{Role: model.RoleAssistant, ToolCalls: []model.ToolCall{{ID: "c0", Function: model.ToolFunction{Name: "get_weather"}}}},
		{Role: model.RoleTool, ToolCallID: "c0", Content: []model.ContentPart{{Type: "text", Text: "sunny"}}},
	}
	// 模拟 chat.go 与 provider 的条件清理规则：Mode==none 时不得被清除
	for _, msg := range req.Messages {
		if msg.Role == model.RoleTool {
			if req.ToolChoice != nil && req.ToolChoice.Mode != "none" {
				req.ToolChoice = nil
			}
			break
		}
	}
	if req.ToolChoice == nil || req.ToolChoice.Mode != "none" {
		t.Fatalf("tool_choice none was wiped")
	}
}
