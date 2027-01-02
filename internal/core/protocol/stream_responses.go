package protocol

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/many-mouth/many-mouth/internal/core/model"
)

type responsesOutputRef struct {
	kind string
	key  int
}

type responsesToolState struct {
	id           string
	callID       string
	name         string
	arguments    string
	index        int
	custom       bool
	input        string
	emittedInput int
}

type responsesPendingTool struct {
	id   string
	name string
	args string
}

type responsesStreamEncoder struct {
	model              string
	responseID         string
	createdAt          int64
	previousResponseID string
	parallelToolCalls  bool
	customTools        map[string]bool
	store              *bool
	maxOutputTokens    int
	outputTokens       int
	truncated          bool
	started            bool
	finished           bool
	failed             bool
	seq                int
	text               string
	textItemID         string
	textOpened         bool
	textIndex          int
	reasoning          string
	reasoningItemID    string
	reasoningOpened    bool
	reasoningIndex     int
	output             []responsesOutputRef
	tools              map[int]*responsesToolState
	pendingTools       map[int]*responsesPendingTool
	finishReason       string
	usage              *model.Usage
	finalResponse      map[string]any
}

func newResponsesStreamEncoder(opts Options) StreamEncoder {
	parallel := true
	if opts.ParallelToolCalls != nil {
		parallel = *opts.ParallelToolCalls
	}
	custom := map[string]bool{}
	for _, name := range opts.CustomTools {
		if strings.TrimSpace(name) != "" {
			custom[strings.TrimSpace(name)] = true
		}
	}
	return &responsesStreamEncoder{
		model:              opts.Model,
		responseID:         "resp_" + randomHex(12),
		createdAt:          time.Now().Unix(),
		previousResponseID: opts.PreviousResponseID,
		parallelToolCalls:  parallel,
		customTools:        custom,
		store:              opts.Store,
		maxOutputTokens:    opts.MaxTokens,
		textIndex:          -1,
		reasoningIndex:     -1,
		tools:              make(map[int]*responsesToolState),
		pendingTools:       make(map[int]*responsesPendingTool),
	}
}

func (e *responsesStreamEncoder) ResponseID() string { return e.responseID }

func (e *responsesStreamEncoder) FinalResponse() map[string]any { return e.finalResponse }

func (e *responsesStreamEncoder) Failed() bool { return e.failed }

// Truncated 返回是否因下游 max_output_tokens 截断了正文。
func (e *responsesStreamEncoder) Truncated() bool { return e.truncated }

func (e *responsesStreamEncoder) AssistantMessage() map[string]any {
	calls := make([]map[string]any, 0)
	for _, ref := range e.output {
		if ref.kind != "tool" {
			continue
		}
		item := e.tools[ref.key]
		if item == nil || item.name == "" {
			continue
		}
		arguments := item.arguments
		if arguments == "" {
			arguments = "{}"
		}
		calls = append(calls, map[string]any{
			"id": item.callID, "type": "function",
			"function": map[string]any{"name": item.name, "arguments": arguments},
		})
	}
	if e.text == "" && len(calls) == 0 {
		return nil
	}
	msg := map[string]any{"role": "assistant"}
	if e.text != "" {
		msg["content"] = e.text
	} else {
		msg["content"] = nil
	}
	if len(calls) > 0 {
		msg["tool_calls"] = calls
	}
	return msg
}

func (e *responsesStreamEncoder) event(name string, fields map[string]any) ([]byte, error) {
	payload := map[string]any{"type": name, "sequence_number": e.seq}
	for k, v := range fields {
		payload[k] = v
	}
	e.seq++
	return sseEventBytes(name, payload)
}

func (e *responsesStreamEncoder) responseObject(status string, output []map[string]any, incomplete any) map[string]any {
	outList := make([]any, 0, len(output))
	for _, item := range output {
		outList = append(outList, item)
	}
	var usage any
	if status != "in_progress" {
		usage = responsesUsageMap(e.usage)
	}
	var previous any
	if e.previousResponseID != "" {
		previous = e.previousResponseID
	}
	store := true
	if e.store != nil {
		store = *e.store
	}
	return map[string]any{
		"id":                   e.responseID,
		"object":               "response",
		"created_at":           e.createdAt,
		"status":               status,
		"error":                nil,
		"incomplete_details":   incomplete,
		"model":                e.model,
		"output":               outList,
		"parallel_tool_calls":  e.parallelToolCalls,
		"previous_response_id": previous,
		"store":                store,
		"usage":                usage,
	}
}

func (e *responsesStreamEncoder) startBytes() ([]byte, error) {
	if e.started {
		return nil, nil
	}
	e.started = true
	resp := e.responseObject("in_progress", []map[string]any{}, nil)
	created, err := e.event("response.created", map[string]any{"response": resp})
	if err != nil {
		return nil, err
	}
	progress, err := e.event("response.in_progress", map[string]any{"response": resp})
	if err != nil {
		return nil, err
	}
	return append(created, progress...), nil
}

func (e *responsesStreamEncoder) openText() ([]byte, error) {
	if e.textOpened {
		return nil, nil
	}
	e.textOpened = true
	e.textItemID = "msg_" + randomHex(12)
	e.textIndex = len(e.output)
	e.output = append(e.output, responsesOutputRef{kind: "text"})
	added, err := e.event("response.output_item.added", map[string]any{
		"output_index": e.textIndex,
		"item": map[string]any{
			"id":      e.textItemID,
			"type":    "message",
			"status":  "in_progress",
			"role":    "assistant",
			"content": []any{},
		},
	})
	if err != nil {
		return nil, err
	}
	part, err := e.event("response.content_part.added", map[string]any{
		"item_id":       e.textItemID,
		"output_index":  e.textIndex,
		"content_index": 0,
		"part":          map[string]any{"type": "output_text", "text": "", "annotations": []any{}},
	})
	if err != nil {
		return nil, err
	}
	return append(added, part...), nil
}

func (e *responsesStreamEncoder) feedText(text string) ([]byte, error) {
	if text == "" {
		return nil, nil
	}
	if e.maxOutputTokens > 0 {
		remaining := e.maxOutputTokens - e.outputTokens
		if remaining <= 0 {
			e.truncated = true
			return nil, nil
		}
		clippedText, clipped := TruncateToTokens(text, remaining)
		if clipped {
			e.truncated = true
		}
		if clippedText == "" {
			return nil, nil
		}
		text = clippedText
		e.outputTokens += EstimateTextTokens(text)
		if e.outputTokens > e.maxOutputTokens {
			e.outputTokens = e.maxOutputTokens
		}
	}
	out, err := e.openText()
	if err != nil {
		return nil, err
	}
	e.text += text
	delta, err := e.event("response.output_text.delta", map[string]any{
		"item_id":       e.textItemID,
		"output_index":  e.textIndex,
		"content_index": 0,
		"delta":         text,
	})
	if err != nil {
		return nil, err
	}
	return append(out, delta...), nil
}

func (e *responsesStreamEncoder) feedReasoning(text string) ([]byte, error) {
	if text == "" {
		return nil, nil
	}
	var out []byte
	if !e.reasoningOpened {
		e.reasoningOpened = true
		e.reasoningItemID = "rs_" + randomHex(12)
		e.reasoningIndex = len(e.output)
		e.output = append(e.output, responsesOutputRef{kind: "reasoning"})
		added, err := e.event("response.output_item.added", map[string]any{
			"output_index": e.reasoningIndex,
			"item": map[string]any{
				"id":      e.reasoningItemID,
				"type":    "reasoning",
				"summary": []any{},
			},
		})
		if err != nil {
			return nil, err
		}
		out = append(out, added...)
		part, err := e.event("response.reasoning_summary_part.added", map[string]any{
			"item_id":       e.reasoningItemID,
			"output_index":  e.reasoningIndex,
			"summary_index": 0,
			"part":          map[string]any{"type": "summary_text", "text": ""},
		})
		if err != nil {
			return nil, err
		}
		out = append(out, part...)
	}
	e.reasoning += text
	delta, err := e.event("response.reasoning_summary_text.delta", map[string]any{
		"item_id":       e.reasoningItemID,
		"output_index":  e.reasoningIndex,
		"summary_index": 0,
		"delta":         text,
	})
	if err != nil {
		return nil, err
	}
	return append(out, delta...), nil
}

func mergeArguments(previous, fragment string) string {
	// 到达编码器的参数已经过 postProcessStream 归一化为增量分片，必须顺序拼接：
	// 纯数字/true 等分片单独看也是合法 JSON，分片也可能是上一段的重复前缀（如嵌套对象的 "{"），不能据此覆盖或丢弃。
	return previous + fragment
}

func customInputFromArguments(arguments string) string {
	var parsed any
	if err := json.Unmarshal([]byte(arguments), &parsed); err != nil {
		return arguments
	}
	switch v := parsed.(type) {
	case map[string]any:
		if text, ok := v["input"].(string); ok {
			return text
		}
		if len(v) == 0 {
			return ""
		}
		raw, _ := marshalJSON(v)
		return string(raw)
	case nil:
		return ""
	default:
		raw, _ := marshalJSON(v)
		return string(raw)
	}
}

func (e *responsesStreamEncoder) processArguments(item *responsesToolState, fragment string) ([]byte, error) {
	full := mergeArguments(item.arguments, fragment)
	if full == item.arguments {
		return nil, nil
	}
	previous := item.arguments
	item.arguments = full
	if item.custom {
		var parsed map[string]any
		if err := json.Unmarshal([]byte(full), &parsed); err != nil || parsed == nil {
			// 包装 JSON 未收完整前先缓存，避免把半截 {"input":"... 包装串当 input 下发。
			return nil, nil
		}
		text, _ := parsed["input"].(string)
		if text == item.input {
			return nil, nil
		}
		delta := text
		if strings.HasPrefix(text, item.input) {
			delta = text[len(item.input):]
		}
		if delta == "" {
			return nil, nil
		}
		item.input = text
		item.emittedInput = len(text)
		return e.event("response.custom_tool_call_input.delta", map[string]any{
			"item_id":      item.id,
			"output_index": item.index,
			"delta":        delta,
		})
	}
	delta := full
	if strings.HasPrefix(full, previous) {
		delta = full[len(previous):]
	}
	if delta == "" {
		return nil, nil
	}
	return e.event("response.function_call_arguments.delta", map[string]any{
		"item_id":      item.id,
		"output_index": item.index,
		"delta":        delta,
	})
}

func (e *responsesStreamEncoder) feedTool(tc *model.ToolCallDelta) ([]byte, error) {
	if tc == nil {
		return nil, nil
	}
	key := tc.Index
	item, ok := e.tools[key]
	if !ok {
		pending := e.pendingTools[key]
		if pending == nil {
			pending = &responsesPendingTool{}
			e.pendingTools[key] = pending
		}
		if tc.ID != "" {
			pending.id = tc.ID
		}
		if tc.Name != "" {
			pending.name = tc.Name
		}
		if tc.Arguments != "" {
			pending.args += tc.Arguments
		}
		if pending.id == "" || pending.name == "" {
			return nil, nil
		}
		custom := e.customTools[pending.name]
		prefix := "fc_"
		if custom {
			prefix = "ctc_"
		}
		item = &responsesToolState{
			id:     prefix + randomHex(12),
			callID: pending.id,
			name:   pending.name,
			index:  len(e.output),
			custom: custom,
		}
		e.tools[key] = item
		delete(e.pendingTools, key)
		e.output = append(e.output, responsesOutputRef{kind: "tool", key: key})
		var addedItem map[string]any
		if custom {
			addedItem = map[string]any{
				"id": item.id, "type": "custom_tool_call", "status": "in_progress",
				"call_id": item.callID, "name": item.name, "input": "",
			}
		} else {
			addedItem = map[string]any{
				"id": item.id, "type": "function_call", "status": "in_progress",
				"call_id": item.callID, "name": item.name, "arguments": "",
			}
		}
		added, err := e.event("response.output_item.added", map[string]any{
			"output_index": item.index,
			"item":         addedItem,
		})
		if err != nil {
			return nil, err
		}
		if pending.args == "" {
			return added, nil
		}
		deltas, err := e.processArguments(item, pending.args)
		if err != nil {
			return nil, err
		}
		return append(added, deltas...), nil
	}
	if tc.Arguments == "" {
		return nil, nil
	}
	return e.processArguments(item, tc.Arguments)
}

func (e *responsesStreamEncoder) Encode(ev model.ChatEvent) ([]byte, error) {
	start, err := e.startBytes()
	if err != nil {
		return nil, err
	}
	var body []byte
	switch ev.Type {
	case model.EventError:
		e.failed = true
		message := "upstream error"
		if ev.Err != nil && ev.Err.Message != "" {
			message = ev.Err.Message
		}
		body, err = e.event("error", map[string]any{
			"code":    "upstream_error",
			"message": message,
			"param":   nil,
		})
	case model.EventUsage:
		if ev.Usage != nil {
			u := *ev.Usage
			e.usage = &u
		}
	case model.EventFinish:
		e.finishReason = normalizeFinishReason(ev.FinishReason)
		if ev.Truncated {
			e.truncated = true
		}
	case model.EventTextDelta:
		body, err = e.feedText(ev.Text)
	case model.EventReasoningDelta:
		body, err = e.feedReasoning(ev.Reasoning)
	case model.EventToolCallDelta, model.EventToolCallDone:
		body, err = e.feedTool(ev.ToolCall)
	}
	if err != nil {
		return nil, err
	}
	return append(start, body...), nil
}

func (e *responsesStreamEncoder) Finish() ([]byte, error) {
	if e.finished {
		return nil, nil
	}
	e.finished = true
	if e.failed {
		return nil, nil
	}
	var out []byte
	if !e.started {
		start, err := e.startBytes()
		if err != nil {
			return nil, err
		}
		out = append(out, start...)
	}
	finalOutput := make([]map[string]any, 0, len(e.output))
	for _, ref := range e.output {
		switch ref.kind {
		case "reasoning":
			item := map[string]any{
				"id":   e.reasoningItemID,
				"type": "reasoning",
				"summary": []any{
					map[string]any{"type": "summary_text", "text": e.reasoning},
				},
			}
			doneText, err := e.event("response.reasoning_summary_text.done", map[string]any{
				"item_id":       e.reasoningItemID,
				"output_index":  e.reasoningIndex,
				"summary_index": 0,
				"text":          e.reasoning,
			})
			if err != nil {
				return nil, err
			}
			out = append(out, doneText...)
			donePart, err := e.event("response.reasoning_summary_part.done", map[string]any{
				"item_id":       e.reasoningItemID,
				"output_index":  e.reasoningIndex,
				"summary_index": 0,
				"part":          map[string]any{"type": "summary_text", "text": e.reasoning},
			})
			if err != nil {
				return nil, err
			}
			out = append(out, donePart...)
			doneItem, err := e.event("response.output_item.done", map[string]any{
				"output_index": e.reasoningIndex,
				"item":         item,
			})
			if err != nil {
				return nil, err
			}
			out = append(out, doneItem...)
			finalOutput = append(finalOutput, item)
		case "text":
			part := map[string]any{"type": "output_text", "text": e.text, "annotations": []any{}}
			item := map[string]any{
				"id":      e.textItemID,
				"type":    "message",
				"status":  "completed",
				"role":    "assistant",
				"content": []any{part},
			}
			doneText, err := e.event("response.output_text.done", map[string]any{
				"item_id":       e.textItemID,
				"output_index":  e.textIndex,
				"content_index": 0,
				"text":          e.text,
			})
			if err != nil {
				return nil, err
			}
			out = append(out, doneText...)
			donePart, err := e.event("response.content_part.done", map[string]any{
				"item_id":       e.textItemID,
				"output_index":  e.textIndex,
				"content_index": 0,
				"part":          part,
			})
			if err != nil {
				return nil, err
			}
			out = append(out, donePart...)
			doneItem, err := e.event("response.output_item.done", map[string]any{
				"output_index": e.textIndex,
				"item":         item,
			})
			if err != nil {
				return nil, err
			}
			out = append(out, doneItem...)
			finalOutput = append(finalOutput, item)
		case "tool":
			item := e.tools[ref.key]
			if item == nil {
				continue
			}
			if item.custom {
				text := ""
				if item.arguments != "" {
					text = customInputFromArguments(item.arguments)
				}
				if item.input != text {
					delta := text
					if strings.HasPrefix(text, item.input) {
						delta = text[len(item.input):]
					}
					if delta != "" {
						d, derr := e.event("response.custom_tool_call_input.delta", map[string]any{
							"item_id": item.id, "output_index": item.index, "delta": delta,
						})
						if derr != nil {
							return nil, derr
						}
						out = append(out, d...)
					}
				}
				item.input = text
				item.emittedInput = len(text)
				doneInput, err := e.event("response.custom_tool_call_input.done", map[string]any{
					"item_id": item.id, "output_index": item.index, "input": text,
				})
				if err != nil {
					return nil, err
				}
				out = append(out, doneInput...)
				doneItem := map[string]any{
					"id": item.id, "type": "custom_tool_call", "status": "completed",
					"call_id": item.callID, "name": item.name, "input": text,
				}
				doneEvent, err := e.event("response.output_item.done", map[string]any{
					"output_index": item.index, "item": doneItem,
				})
				if err != nil {
					return nil, err
				}
				out = append(out, doneEvent...)
				finalOutput = append(finalOutput, doneItem)
				continue
			}
			arguments := item.arguments
			if arguments == "" {
				arguments = "{}"
			}
			doneArgs, err := e.event("response.function_call_arguments.done", map[string]any{
				"item_id":      item.id,
				"output_index": item.index,
				"arguments":    arguments,
			})
			if err != nil {
				return nil, err
			}
			out = append(out, doneArgs...)
			doneItem := map[string]any{
				"id":        item.id,
				"type":      "function_call",
				"status":    "completed",
				"call_id":   item.callID,
				"name":      item.name,
				"arguments": arguments,
			}
			doneEvent, err := e.event("response.output_item.done", map[string]any{
				"output_index": item.index,
				"item":         doneItem,
			})
			if err != nil {
				return nil, err
			}
			out = append(out, doneEvent...)
			finalOutput = append(finalOutput, doneItem)
		}
	}
	reason := e.finishReason
	if e.truncated && (reason == "" || reason == "stop" || reason == "tool_calls") {
		reason = "length"
	}
	if reason == "" {
		reason = "stop"
	}
	status := "completed"
	var incomplete any
	switch reason {
	case "length":
		status = "incomplete"
		incomplete = map[string]any{"reason": "max_output_tokens"}
	case "content_filter":
		status = "incomplete"
		incomplete = map[string]any{"reason": "content_filter"}
	}
	final := e.responseObject(status, finalOutput, incomplete)
	e.finalResponse = final
	finalEvent := "response.completed"
	if status == "incomplete" {
		finalEvent = "response.incomplete"
	}
	completed, err := e.event(finalEvent, map[string]any{"response": final})
	if err != nil {
		return nil, err
	}
	out = append(out, completed...)
	return out, nil
}

func responsesUsageMap(u *model.Usage) map[string]any {
	prompt, completion, total, cached, reasoning := 0, 0, 0, 0, 0
	if u != nil {
		prompt = u.PromptTokens
		completion = u.CompletionTokens
		total = u.TotalTokens
		cached = u.CachedTokens
		reasoning = u.ReasoningTokens
	}
	if total == 0 {
		total = prompt + completion
	}
	return map[string]any{
		"input_tokens":          prompt,
		"input_tokens_details":  map[string]any{"cached_tokens": cached},
		"output_tokens":         completion,
		"output_tokens_details": map[string]any{"reasoning_tokens": reasoning},
		"total_tokens":          total,
	}
}
