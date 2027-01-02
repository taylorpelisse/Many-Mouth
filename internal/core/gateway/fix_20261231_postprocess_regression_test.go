package gateway

import (
	"encoding/json"
	"testing"

	"github.com/many-mouth/many-mouth/internal/core/model"
)

func TestPostProcessFinishToolDoneTailFragmentIncluded(t *testing.T) {
	inner := &mockStream{events: []model.ChatEvent{
		{Type: model.EventToolCallDelta, ToolCall: &model.ToolCallDelta{Index: 0, ID: "c1", Name: "fn", Arguments: `{"a":`}},
		{Type: model.EventToolCallDone, ToolCall: &model.ToolCallDelta{Index: 0, Arguments: `1}`}},
		{Type: model.EventFinish, FinishReason: "tool_calls"},
	}}
	pp := newPostProcessStream(toolReq("fn"), inner, nil)
	got := collectToolCallsFromEvents(drainPostProcess(t, pp))
	if len(got) != 1 || got["fn|c1"] != `{"a":1}` {
		t.Fatalf("done tail fragment lost: %+v", got)
	}
}

func TestPostProcessFinishToolDoneSnapshotNotDuplicated(t *testing.T) {
	inner := &mockStream{events: []model.ChatEvent{
		{Type: model.EventToolCallDelta, ToolCall: &model.ToolCallDelta{Index: 0, ID: "c1", Name: "fn", Arguments: `{"a":`}},
		{Type: model.EventToolCallDone, ToolCall: &model.ToolCallDelta{Index: 0, Arguments: `{"a":1}`}},
		{Type: model.EventFinish, FinishReason: "tool_calls"},
	}}
	pp := newPostProcessStream(toolReq("fn"), inner, nil)
	got := collectToolCallsFromEvents(drainPostProcess(t, pp))
	if len(got) != 1 || got["fn|c1"] != `{"a":1}` {
		t.Fatalf("done snapshot merged wrong: %+v", got)
	}
}

func TestPostProcessHeaderThenDoneDoesNotRepeatIDName(t *testing.T) {
	inner := &mockStream{events: []model.ChatEvent{
		{Type: model.EventToolCallDelta, ToolCall: &model.ToolCallDelta{Index: 0, ID: "c1", Name: "fn"}},
		{Type: model.EventToolCallDone, ToolCall: &model.ToolCallDelta{Index: 0, Arguments: `{"x":1}`}},
		{Type: model.EventFinish, FinishReason: "tool_calls"},
	}}
	pp := newPostProcessStream(toolReq("fn"), inner, nil)
	evs := drainPostProcess(t, pp)
	ids, names, args := 0, 0, ""
	for _, ev := range evs {
		if ev.ToolCall == nil {
			continue
		}
		if ev.ToolCall.ID != "" {
			ids++
		}
		if ev.ToolCall.Name != "" {
			names++
		}
		args += ev.ToolCall.Arguments
	}
	if ids != 1 || names != 1 {
		t.Fatalf("id/name emitted repeatedly: ids=%d names=%d evs=%+v", ids, names, evs)
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(args), &m); err != nil || m["x"] != float64(1) {
		t.Fatalf("args = %q err=%v", args, err)
	}
}
