package protocol

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/many-mouth/many-mouth/internal/core/model"
)

// collectedEvents 是事件流的汇总结果。
type collectedEvents struct {
	text         strings.Builder
	reasoning    strings.Builder
	calls        map[int]*nonStreamToolCall
	order        []int
	usage        *model.Usage
	finishReason string
	truncated    bool
}

func collectEvents(events []model.ChatEvent) (*collectedEvents, error) {
	out := &collectedEvents{calls: map[int]*nonStreamToolCall{}}
	for _, ev := range events {
		switch ev.Type {
		case model.EventTextDelta:
			out.text.WriteString(ev.Text)
		case model.EventReasoningDelta:
			if !ev.Synthetic {
				out.reasoning.WriteString(ev.Reasoning)
			}
		case model.EventToolCallDelta:
			if ev.ToolCall != nil {
				accumulateToolCall(out.calls, &out.order, ev.ToolCall, ev.ToolCall.Done)
			}
		case model.EventToolCallDone:
			accumulateToolCall(out.calls, &out.order, ev.ToolCall, true)
		case model.EventUsage:
			if ev.Usage != nil {
				u := *ev.Usage
				out.usage = &u
			}
		case model.EventFinish:
			if ev.FinishReason != "" {
				out.finishReason = ev.FinishReason
			}
			if ev.Truncated {
				out.truncated = true
			}
		case model.EventError:
			if ev.Err != nil {
				return out, ev.Err
			}
		}
	}
	return out, nil
}

func (c *collectedEvents) orderedCalls() []*nonStreamToolCall {
	calls := make([]*nonStreamToolCall, 0, len(c.order))
	for _, key := range c.order {
		if call := c.calls[key]; call != nil {
			calls = append(calls, call)
		}
	}
	return calls
}

func encodeAnthropicNonStream(req *model.ChatRequest, events []model.ChatEvent, maxTokens int) ([]byte, error) {
	col, err := collectEvents(events)
	if err != nil {
		return nil, err
	}
	modelName := ""
	if req != nil {
		modelName = req.Model
	}
	text := col.text.String()
	clipped := false
	if text != "" && maxTokens > 0 {
		text, clipped = TruncateToTokens(text, maxTokens)
	}
	content := make([]map[string]any, 0)
	if req != nil && req.Thinking {
		if reasoning := col.reasoning.String(); reasoning != "" {
			content = append(content, map[string]any{"type": "thinking", "thinking": reasoning, "signature": ""})
		}
	}
	if text != "" {
		content = append(content, map[string]any{"type": "text", "text": text})
	}
	for _, call := range col.orderedCalls() {
		if call.name == "" {
			continue
		}
		arguments := map[string]any{}
		rawArgs := call.args.String()
		if rawArgs == "" {
			rawArgs = "{}"
		}
		var parsed any
		if json.Unmarshal([]byte(rawArgs), &parsed) == nil {
			if obj, ok := parsed.(map[string]any); ok {
				arguments = obj
			}
		}
		content = append(content, map[string]any{
			"type": "tool_use", "id": call.id, "name": call.name, "input": arguments,
		})
	}
	if len(content) == 0 {
		content = append(content, map[string]any{"type": "text", "text": ""})
	}
	reason := normalizeFinishReason(col.finishReason)
	if reason == "" {
		reason = "stop"
	}
	stopReason := anthropicStopReason(reason)
	if clipped && len(content) > 0 && content[0]["type"] != "tool_use" {
		stopReason = "max_tokens"
	}
	if col.truncated {
		stopReason = "max_tokens"
	}
	payload := map[string]any{
		"id":            "msg_" + randomHex(12),
		"type":          "message",
		"role":          "assistant",
		"model":         modelName,
		"content":       content,
		"stop_reason":   stopReason,
		"stop_sequence": nil,
		"usage":         anthropicUsageMap(col.usage),
	}
	return marshalJSON(payload)
}

func encodeResponsesNonStream(req *model.ChatRequest, events []model.ChatEvent, opts ResponsesNonStreamOptions) (*ResponsesNonStreamResult, error) {
	col, err := collectEvents(events)
	if err != nil {
		return nil, err
	}
	modelName := opts.Model
	if modelName == "" && req != nil {
		modelName = req.Model
	}
	customTools := map[string]bool{}
	for _, name := range opts.CustomTools {
		if strings.TrimSpace(name) != "" {
			customTools[strings.TrimSpace(name)] = true
		}
	}
	parallel := true
	if opts.ParallelToolCalls != nil {
		parallel = *opts.ParallelToolCalls
	}
	output := make([]map[string]any, 0)
	text := col.text.String()
	clipped := false
	if text != "" && opts.MaxOutputTokens > 0 {
		text, clipped = TruncateToTokens(text, opts.MaxOutputTokens)
	}
	if text != "" {
		output = append(output, map[string]any{
			"type": "message", "id": "msg_" + randomHex(12), "status": "completed", "role": "assistant",
			"content": []any{map[string]any{"type": "output_text", "text": text, "annotations": []any{}}},
		})
	}
	if reasoning := col.reasoning.String(); reasoning != "" {
		output = append([]map[string]any{{
			"id": "rs_" + randomHex(12), "type": "reasoning",
			"summary": []any{map[string]any{"type": "summary_text", "text": reasoning}},
		}}, output...)
	}
	calls := col.orderedCalls()
	assistantCalls := make([]map[string]any, 0, len(calls))
	for _, call := range calls {
		if call.name == "" {
			continue
		}
		arguments := call.args.String()
		if arguments == "" {
			arguments = "{}"
		}
		callID := call.id
		if callID == "" {
			callID = "call_" + randomHex(12)
		}
		if customTools[call.name] {
			input := customInputFromArguments(arguments)
			output = append(output, map[string]any{
				"type": "custom_tool_call", "id": "ctc_" + randomHex(12), "call_id": callID,
				"name": call.name, "input": input, "status": "completed",
			})
		} else {
			output = append(output, map[string]any{
				"type": "function_call", "id": "fc_" + randomHex(12), "call_id": callID,
				"name": call.name, "arguments": arguments, "status": "completed",
			})
		}
		assistantCalls = append(assistantCalls, map[string]any{
			"id": callID, "type": "function",
			"function": map[string]any{"name": call.name, "arguments": arguments},
		})
	}
	reason := normalizeFinishReason(col.finishReason)
	if reason == "" {
		reason = "stop"
	}
	status := "completed"
	var incomplete any
	switch reason {
	case "length":
		status, incomplete = "incomplete", map[string]any{"reason": "max_output_tokens"}
	case "content_filter":
		status, incomplete = "incomplete", map[string]any{"reason": "content_filter"}
	}
	if col.truncated {
		status, incomplete = "incomplete", map[string]any{"reason": "max_output_tokens"}
	}
	if clipped {
		status, incomplete = "incomplete", map[string]any{"reason": "max_output_tokens"}
	}
	responseID := "resp_" + randomHex(12)
	var previous any
	if opts.PreviousResponseID != "" {
		previous = opts.PreviousResponseID
	}
	outList := make([]any, 0, len(output))
	for _, item := range output {
		outList = append(outList, item)
	}
	store := true
	if opts.Store != nil {
		store = *opts.Store
	}
	response := map[string]any{
		"id":                   responseID,
		"object":               "response",
		"created_at":           time.Now().Unix(),
		"status":               status,
		"error":                nil,
		"incomplete_details":   incomplete,
		"model":                modelName,
		"output":               outList,
		"parallel_tool_calls":  parallel,
		"previous_response_id": previous,
		"store":                store,
		"usage":                responsesUsageMap(col.usage),
	}
	body, err := marshalJSON(response)
	if err != nil {
		return nil, err
	}
	var assistant map[string]any
	if text != "" || len(assistantCalls) > 0 {
		assistant = map[string]any{"role": "assistant"}
		if text != "" {
			assistant["content"] = text
		} else {
			assistant["content"] = nil
		}
		if len(assistantCalls) > 0 {
			assistant["tool_calls"] = assistantCalls
		}
	}
	return &ResponsesNonStreamResult{Body: body, Response: response, Assistant: assistant, ResponseID: responseID}, nil
}
