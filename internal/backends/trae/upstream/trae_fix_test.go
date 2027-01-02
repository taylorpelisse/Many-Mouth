package upstream

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/many-mouth/many-mouth/internal/core/model"
)

func TestTranslatorEOFWithoutDoneReturnsError(t *testing.T) {
	tr := &Translator{ToolsExpected: true}
	tr.FeedEvent("text_delta", map[string]any{"delta": "partial"})
	events := tr.finalizeEvents()
	if len(events) == 0 {
		t.Fatal("expected error event")
	}
	last := events[len(events)-1]
	if last.Type != model.EventError || last.Err == nil || last.Err.Status != 502 {
		t.Fatalf("last event = %+v, want 502 error", last)
	}
	if !strings.Contains(last.Err.Message, "before the done event") {
		t.Fatalf("message = %q", last.Err.Message)
	}
}

func TestTranslatorQueueEventsEmittedImmediately(t *testing.T) {
	tr := &Translator{ToolsExpected: false}
	events := tr.FeedEvent("request_wait_in_queue", map[string]any{"position": 7})
	if len(events) != 1 || events[0].Type != model.EventQueueWait || events[0].QueuePosition != 7 {
		t.Fatalf("request_wait_in_queue events = %+v", events)
	}
	events = tr.FeedEvent("queue_continue", map[string]any{})
	if len(events) != 1 || events[0].Type != model.EventQueueContinue {
		t.Fatalf("queue_continue events = %+v", events)
	}
	final := tr.Finalize()
	if len(final) == 0 || final[len(final)-1].Type != model.EventError || final[len(final)-1].Err == nil || final[len(final)-1].Err.Status != 503 {
		t.Fatalf("finalize after queue_continue = %+v, want 503 error", final)
	}
}

func TestTranslatorFinalizeWithoutDoneReturnsStreamIncomplete(t *testing.T) {
	tr := &Translator{ToolsExpected: false}
	tr.FeedEvent("text_delta", map[string]any{"delta": "partial"})
	events := tr.Finalize()
	if len(events) == 0 {
		t.Fatal("expected error event")
	}
	last := events[len(events)-1]
	if last.Type != model.EventError || last.Err == nil || last.Err.Code != "stream_incomplete" || last.Err.Status != 502 {
		t.Fatalf("last event = %+v, want stream_incomplete 502", last)
	}
}

func TestTranslatorQueueContinueAndContentFiltered(t *testing.T) {
	tr := &Translator{ToolsExpected: false}
	tr.FeedEvent("queue_continue", map[string]any{})
	events := tr.finalizeEvents()
	if len(events) == 0 || events[len(events)-1].Err == nil || events[len(events)-1].Err.Status != 503 {
		t.Fatalf("queue_continue finalize = %+v, want 503 error", events)
	}

	tr = &Translator{ToolsExpected: false}
	tr.FeedEvent("content_security", map[string]any{})
	events = tr.finalizeEvents()
	for _, ev := range events {
		if ev.Type == model.EventError {
			t.Fatalf("content filtered stream should not error: %+v", ev)
		}
	}
}

func TestStreamCallParamsClosesOpenFieldQuote(t *testing.T) {
	tr := &Translator{StreamToolArgs: true, ToolSchemas: map[string]map[string]any{
		"f": {"properties": map[string]any{
			"a": map[string]any{"type": "string"},
			"b": map[string]any{"type": "string"},
		}},
	}}
	ev1 := tr.streamCallParams(map[string]any{"id": "c1", "name": "f", "params": map[string]any{"a": "x"}})
	if len(ev1) != 1 || ev1[0].ToolCall == nil || ev1[0].ToolCall.Arguments != `{"a":"x` {
		t.Fatalf("first fragment = %+v", ev1)
	}
	ev2 := tr.streamCallParams(map[string]any{"id": "c1", "name": "f", "params": map[string]any{"a": "xy", "b": "y"}})
	if len(ev2) < 2 {
		t.Fatalf("expected open-key delta and new field fragment, got %+v", ev2)
	}
	var joined string
	for _, ev := range ev2[1:] {
		if ev.ToolCall != nil {
			joined += ev.ToolCall.Arguments
		}
	}
	if !strings.HasPrefix(joined, `","b":"y`) {
		t.Fatalf("new field fragment = %q, want closing quote before comma", joined)
	}
}

func TestTruncateNativeBlocksKeepsWholeHeadAndClipsTail(t *testing.T) {
	blocks := []string{
		strings.Repeat("头", 50),
		strings.Repeat("甲", 500),
		strings.Repeat("乙", 500),
		"TAIL-" + strings.Repeat("z", 500) + "-END",
	}
	out := truncateNativeBlocks(blocks, 900)
	if !strings.Contains(out, "...[history truncated]...") || !strings.Contains(out, "TAIL-") || !strings.Contains(out, "-END") {
		t.Fatalf("truncate result missing marker or tail: %q", out)
	}
	if !strings.Contains(out, "...[omitted ") {
		t.Fatalf("oversized tail block should be clipped with head/tail: %q", out)
	}
}

func TestNativeAdaptMapsBuiltinSubagentPatch(t *testing.T) {
	tools := []model.Tool{{Type: "function", Function: model.ToolFunctionDefinition{
		Name:       "Agent",
		Parameters: json.RawMessage(`{"type":"object","properties":{"prompt":{"type":"string"},"description":{"type":"string"},"subagent_type":{"type":"string"}}}`),
	}}}
	backMap := map[string]string{NativeMcpToolPrefix + "Agent": "Agent"}
	sub := SubagentTargetFor(tools, backMap)
	if sub == nil || sub.Name != "Agent" {
		t.Fatalf("subagent target = %#v", sub)
	}
	input := make(chan NativeSSEEvent, 8)
	input <- NativeSSEEvent{Event: "task_created", Data: map[string]any{"task_id": "task-1", "agent_run_id": "run-1"}}
	input <- NativeSSEEvent{Event: "tool_call", Data: map[string]any{
		"toolcall_id": "c1", "tool_name": "Task",
		"arguments": `{"description":"inspect","prompt":"hel","run_in_background":"true","extra":"drop"}`,
	}}
	input <- NativeSSEEvent{Event: "tool_call", Data: map[string]any{
		"toolcall_id": "c1", "tool_name": "Task", "arguments": `{"prompt":"hello"}`,
	}}
	input <- NativeSSEEvent{Event: "done", Data: map[string]any{}}
	close(input)
	turn := &NativeTurn{}
	out := NativeAdapt(context.Background(), input, turn, backMap, NativeAdaptOptions{Subagent: sub})
	var call map[string]any
	for ev := range out {
		if ev["event"] != "tool_call" {
			continue
		}
		data := ev["data"].(map[string]any)
		calls := data["tool_calls"].([]map[string]any)
		call = calls[0]
	}
	if call == nil {
		t.Fatal("missing mapped tool_call event")
	}
	fn := call["function"].(map[string]any)
	if fn["name"] != "Agent" {
		t.Fatalf("mapped name = %v, want Agent", fn["name"])
	}
	var args map[string]any
	if err := json.Unmarshal([]byte(fn["arguments"].(string)), &args); err != nil {
		t.Fatalf("mapped arguments invalid: %v", err)
	}
	if args["prompt"] != "hello" || args["description"] != "inspect" {
		t.Fatalf("mapped args = %#v", args)
	}
	if _, exists := args["run_in_background"]; exists {
		t.Fatalf("async field should be dropped: %#v", args)
	}
	if _, exists := args["extra"]; exists {
		t.Fatalf("unknown field should be dropped: %#v", args)
	}
	if !BuiltinSubagentPending(turn.Pending) {
		t.Fatalf("pending should carry patch: %#v", turn.Pending)
	}
}

func TestNativeIsClientToolDistinguishesDeclared(t *testing.T) {
	backMap := map[string]string{NativeMcpToolPrefix + "Read": "Read"}
	if !NativeIsClientTool("mcp_local_Read", "{}", backMap, nil) {
		t.Fatal("declared tool should be client tool")
	}
	if NativeIsClientTool("Task", "{}", backMap, nil) {
		t.Fatal("unmapped builtin Task is not a client tool without subagent target")
	}
	sub := &SubagentTarget{Name: "Agent", Params: map[string]bool{"prompt": true}}
	if !NativeIsClientTool("Task", "{}", backMap, sub) {
		t.Fatal("builtin Task should map when subagent target exists")
	}
}

func TestNativeBlocksMetricsMatchJoined(t *testing.T) {
	messages := []model.Message{
		{Role: model.RoleSystem, Content: []model.ContentPart{{Type: "text", Text: "系统提示"}}},
		{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: strings.Repeat("用户输入汉字", 50)}}},
		{Role: model.RoleAssistant, ToolCalls: []model.ToolCall{{ID: "c1", Function: model.ToolFunction{Name: "Read", Arguments: `{"a":1}`}}}, Content: []model.ContentPart{{Type: "text", Text: "思考"}}},
		{Role: model.RoleTool, ToolCallID: "c1", Content: []model.ContentPart{{Type: "text", Text: "结果abc"}}},
		{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "最后"}}},
	}
	blocks := RenderMessageBlocks(messages, nil, -1)
	joined := JoinNativeBlocks(blocks, 0)
	chars, bytesLen := NativeBlocksMetrics(blocks)
	if chars != utf8.RuneCountInString(joined) || bytesLen != len(joined) {
		t.Fatalf("metrics chars=%d bytes=%d, want %d/%d", chars, bytesLen, utf8.RuneCountInString(joined), len(joined))
	}
}

func decodeNativeBody(t *testing.T, encrypted, pin []byte, at int64) []byte {
	t.Helper()
	raw := make([]byte, base64.StdEncoding.DecodedLen(len(encrypted)))
	n, err := base64.StdEncoding.Decode(raw, encrypted)
	if err != nil {
		t.Fatalf("base64 decode: %v", err)
	}
	raw = raw[:n]
	if len(raw) < 12+16 {
		t.Fatalf("ciphertext too short: %d", len(raw))
	}
	nonce, sealed := raw[:12], raw[12:]
	block, err := aes.NewCipher(maskKey(nativeMasterKey(), pin))
	if err != nil {
		t.Fatalf("aes: %v", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatalf("gcm: %v", err)
	}
	plain, err := gcm.Open(nil, nonce, sealed, []byte(strconv.FormatInt(at, 10)))
	if err != nil {
		t.Fatalf("gcm open: %v", err)
	}
	return plain
}

func TestEncryptNativeBodyReuseRoundTrip(t *testing.T) {
	pin := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	at := int64(1766400000)
	plain := []byte(strings.Repeat("测试native-body-", 200))
	buf := make([]byte, len(plain), len(plain)+64)
	copy(buf, plain)
	reused, err := encryptNativeBodyReuse(buf, pin, at)
	if err != nil {
		t.Fatalf("encryptNativeBodyReuse: %v", err)
	}
	if got := decodeNativeBody(t, reused, pin, at); string(got) != string(plain) {
		t.Fatal("encryptNativeBodyReuse roundtrip mismatch")
	}
	tight := make([]byte, len(plain))
	copy(tight, plain)
	tightEnc, err := encryptNativeBodyReuse(tight, pin, at)
	if err != nil {
		t.Fatalf("encryptNativeBodyReuse tight: %v", err)
	}
	if got := decodeNativeBody(t, tightEnc, pin, at); string(got) != string(plain) {
		t.Fatal("encryptNativeBodyReuse tight roundtrip mismatch")
	}
}

func TestMarshalCompactStringMatchesMarshal(t *testing.T) {
	value := map[string]any{"input": "<测试>&\n" + strings.Repeat("汉", 10)}
	want, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if got := marshalCompactString(value); got != string(want) {
		t.Fatalf("marshalCompactString mismatch: %q vs %q", got, string(want))
	}
}
