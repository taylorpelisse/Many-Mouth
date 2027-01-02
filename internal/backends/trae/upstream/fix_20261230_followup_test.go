package upstream

import (
	"strings"
	"testing"

	"github.com/many-mouth/many-mouth/internal/core/model"
)

func TestHasFollowupInstructionInterleavings(t *testing.T) {
	session := &NativeSession{Pending: []map[string]any{{"id": "call_a"}, {"id": "call_b"}}}
	origUser := model.Message{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "帮我查北京和上海天气"}}}
	assistantCall := model.Message{Role: model.RoleAssistant, ToolCalls: []model.ToolCall{
		{ID: "call_a", Function: model.ToolFunction{Name: "get_weather", Arguments: `{"city":"北京"}`}},
		{ID: "call_b", Function: model.ToolFunction{Name: "get_weather", Arguments: `{"city":"上海"}`}},
	}}
	toolA := model.Message{Role: model.RoleTool, ToolCallID: "call_a", Content: []model.ContentPart{{Type: "text", Text: "-3C"}}}
	toolB := model.Message{Role: model.RoleTool, ToolCallID: "call_b", Content: []model.ContentPart{{Type: "text", Text: "5C"}}}
	interject := model.Message{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "别查了，直接告诉我现在几点"}}}
	sysNote := model.Message{Role: model.RoleSystem, Content: []model.ContentPart{{Type: "text", Text: "用户中途改了需求"}}}

	cases := []struct {
		name string
		msgs []model.Message
		want bool
	}{
		{"pure_tool_results", []model.Message{origUser, assistantCall, toolA, toolB}, false},
		{"user_after_first_tool", []model.Message{origUser, assistantCall, toolA, interject, toolB}, true},
		{"user_after_all_tools", []model.Message{origUser, assistantCall, toolA, toolB, interject}, true},
		{"user_before_first_tool_result", []model.Message{origUser, assistantCall, interject, toolA, toolB}, true},
		{"system_interjection", []model.Message{origUser, assistantCall, toolA, sysNote, toolB}, true},
		{"no_tool_result_only_interject_not_commit", []model.Message{origUser, assistantCall, interject}, true},
	}
	for _, tc := range cases {
		if got := HasFollowupInstruction(session, tc.msgs, map[string]string{"mcp_local_get_weather": "get_weather"}); got != tc.want {
			t.Errorf("%s: HasFollowupInstruction = %v, want %v", tc.name, got, tc.want)
		}
		if tc.want {
			prompt := JoinNativeBlocks(RenderMessageBlocks(tc.msgs, nil, -1), 0)
			if !strings.Contains(prompt, "别查了，直接告诉我现在几点") && strings.Contains(tc.name, "user") {
				t.Errorf("%s: replay prompt lost user interjection: %s", tc.name, prompt)
			}
		}
	}
}
