package protocol

import (
	"github.com/many-mouth/many-mouth/internal/core/model"
)

type anthropicPendingTool struct {
	id        string
	name      string
	arguments string
}

type anthropicStreamEncoder struct {
	model            string
	messageID        string
	started          bool
	finished         bool
	failed           bool
	blockIndex       int
	openIndex        int
	openKind         string
	toolBlocks       map[int]int
	pendingTools     map[int]*anthropicPendingTool
	toolDone         map[int]bool
	closedTools      map[int]bool
	openToolKey      int
	openToolArgsSent int
	finishReason     string
	usage            *model.Usage
	maxTokens        int
	outputTokens     int
	truncated        bool
	thinking         bool
}

func newAnthropicStreamEncoder(opts Options) StreamEncoder {
	return &anthropicStreamEncoder{
		model:        opts.Model,
		messageID:    "msg_" + randomHex(12),
		blockIndex:   -1,
		openIndex:    -1,
		openToolKey:  -1,
		toolBlocks:   make(map[int]int),
		pendingTools: make(map[int]*anthropicPendingTool),
		toolDone:     make(map[int]bool),
		closedTools:  make(map[int]bool),
		maxTokens:    opts.MaxTokens,
		thinking:     opts.Thinking,
	}
}

func (e *anthropicStreamEncoder) startBytes() ([]byte, error) {
	if e.started {
		return nil, nil
	}
	e.started = true
	payload := map[string]any{
		"type": "message_start",
		"message": map[string]any{
			"id":            e.messageID,
			"type":          "message",
			"role":          "assistant",
			"model":         e.model,
			"content":       []any{},
			"stop_reason":   nil,
			"stop_sequence": nil,
			"usage": map[string]any{
				"input_tokens":                0,
				"output_tokens":               0,
				"cache_creation_input_tokens": 0,
				"cache_read_input_tokens":     0,
				"service_tier":                "standard",
			},
		},
	}
	return sseEventBytes("message_start", payload)
}

func (e *anthropicStreamEncoder) closeBlock() ([]byte, error) {
	if e.openIndex < 0 {
		return nil, nil
	}
	payload := map[string]any{"type": "content_block_stop", "index": e.openIndex}
	e.openIndex = -1
	e.openKind = ""
	return sseEventBytes("content_block_stop", payload)
}

func (e *anthropicStreamEncoder) ensureText() ([]byte, error) {
	if e.openKind == "text" {
		return nil, nil
	}
	closed, err := e.closeBlock()
	if err != nil {
		return nil, err
	}
	e.blockIndex++
	e.openIndex = e.blockIndex
	e.openKind = "text"
	start, err := sseEventBytes("content_block_start", map[string]any{
		"type":  "content_block_start",
		"index": e.openIndex,
		"content_block": map[string]any{
			"type": "text",
			"text": "",
		},
	})
	if err != nil {
		return nil, err
	}
	return append(closed, start...), nil
}

func (e *anthropicStreamEncoder) feedText(text string) ([]byte, error) {
	if text == "" {
		return nil, nil
	}
	// 上游不读 max_tokens，这里按估算截断下游可见内容。
	if e.maxTokens > 0 {
		remaining := e.maxTokens - e.outputTokens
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
		if e.outputTokens > e.maxTokens {
			e.outputTokens = e.maxTokens
		}
	}
	flushed, err := e.flushTools(true)
	if err != nil {
		return nil, err
	}
	out, err := e.ensureText()
	if err != nil {
		return nil, err
	}
	out = append(flushed, out...)
	delta, err := sseEventBytes("content_block_delta", map[string]any{
		"type":  "content_block_delta",
		"index": e.openIndex,
		"delta": map[string]any{"type": "text_delta", "text": text},
	})
	if err != nil {
		return nil, err
	}
	return append(out, delta...), nil
}

// feedReasoning 在客户端开启 thinking 时把推理增量按 thinking 块下发；
// 上游无 thinking 签名，signature 留空。
func (e *anthropicStreamEncoder) feedReasoning(text string) ([]byte, error) {
	if text == "" || !e.thinking {
		return nil, nil
	}
	var out []byte
	if e.openKind != "thinking" {
		closed, err := e.closeBlock()
		if err != nil {
			return nil, err
		}
		e.blockIndex++
		e.openIndex = e.blockIndex
		e.openKind = "thinking"
		start, err := sseEventBytes("content_block_start", map[string]any{
			"type":  "content_block_start",
			"index": e.openIndex,
			"content_block": map[string]any{
				"type":      "thinking",
				"thinking":  "",
				"signature": "",
			},
		})
		if err != nil {
			return nil, err
		}
		out = append(out, closed...)
		out = append(out, start...)
	}
	delta, err := sseEventBytes("content_block_delta", map[string]any{
		"type":  "content_block_delta",
		"index": e.openIndex,
		"delta": map[string]any{"type": "thinking_delta", "thinking": text},
	})
	if err != nil {
		return nil, err
	}
	return append(out, delta...), nil
}

// Anthropic 协议要求每个 content block 生命周期连续，绝不能对已 content_block_stop 的 index 补 delta。
// 因此同一时刻最多只打开一个 tool_use block，其他并行 index 的增量先缓存，等当前 block Done 后再依次打开输出。
func (e *anthropicStreamEncoder) feedTool(tc *model.ToolCallDelta) ([]byte, error) {
	if tc == nil || e.closedTools[tc.Index] {
		return nil, nil
	}
	key := tc.Index
	pending := e.pendingTools[key]
	if pending == nil {
		pending = &anthropicPendingTool{}
		e.pendingTools[key] = pending
	}
	if tc.ID != "" {
		pending.id = tc.ID
	}
	if tc.Name != "" {
		pending.name = tc.Name
	}
	if tc.Arguments != "" {
		pending.arguments += tc.Arguments
	}
	if tc.Done {
		e.toolDone[key] = true
	}
	return e.flushTools(false)
}

func (e *anthropicStreamEncoder) flushTools(force bool) ([]byte, error) {
	var out []byte
	for {
		if e.openKind == "tool" {
			key := e.openToolKey
			st := e.pendingTools[key]
			if st != nil && len(st.arguments) > e.openToolArgsSent {
				delta, err := sseEventBytes("content_block_delta", map[string]any{
					"type":  "content_block_delta",
					"index": e.openIndex,
					"delta": map[string]any{"type": "input_json_delta", "partial_json": st.arguments[e.openToolArgsSent:]},
				})
				if err != nil {
					return nil, err
				}
				out = append(out, delta...)
				e.openToolArgsSent = len(st.arguments)
			}
			if (st == nil || !e.toolDone[key]) && !force {
				return out, nil
			}
			closed, err := e.closeBlock()
			if err != nil {
				return nil, err
			}
			out = append(out, closed...)
			e.closedTools[key] = true
			delete(e.toolBlocks, key)
			delete(e.pendingTools, key)
			delete(e.toolDone, key)
			e.openToolKey = -1
			e.openToolArgsSent = 0
			continue
		}
		nextKey := -1
		for k := range e.pendingTools {
			if e.closedTools[k] {
				continue
			}
			if nextKey == -1 || k < nextKey {
				nextKey = k
			}
		}
		if nextKey == -1 {
			return out, nil
		}
		st := e.pendingTools[nextKey]
		if st.name == "" {
			delete(e.pendingTools, nextKey)
			e.closedTools[nextKey] = true
			continue
		}
		if st.id == "" {
			if !force {
				return out, nil
			}
			st.id = "call_" + randomHex(12)
		}
		closed, err := e.closeBlock()
		if err != nil {
			return nil, err
		}
		e.blockIndex++
		e.openIndex = e.blockIndex
		e.openKind = "tool"
		e.openToolKey = nextKey
		e.openToolArgsSent = 0
		e.toolBlocks[nextKey] = e.openIndex
		start, err := sseEventBytes("content_block_start", map[string]any{
			"type":  "content_block_start",
			"index": e.openIndex,
			"content_block": map[string]any{
				"type":  "tool_use",
				"id":    st.id,
				"name":  st.name,
				"input": map[string]any{},
			},
		})
		if err != nil {
			return nil, err
		}
		out = append(out, closed...)
		out = append(out, start...)
	}
}

func (e *anthropicStreamEncoder) Encode(ev model.ChatEvent) ([]byte, error) {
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
		body, err = sseEventBytes("error", map[string]any{
			"type": "error",
			"error": map[string]any{
				"type":    anthropicErrorType(ev.Err),
				"message": message,
			},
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
	case model.EventToolCallDelta, model.EventToolCallDone:
		body, err = e.feedTool(ev.ToolCall)
	case model.EventReasoningDelta:
		// 客户端开启 thinking 时按 thinking 块下发；否则忽略（网关自身的合成提示也不下发）。
		if !ev.Synthetic {
			body, err = e.feedReasoning(ev.Reasoning)
		}
	}
	if err != nil {
		return nil, err
	}
	return append(start, body...), nil
}

// Truncated 返回是否因下游 max_tokens 截断了正文。
func (e *anthropicStreamEncoder) Truncated() bool { return e.truncated }

func (e *anthropicStreamEncoder) Finish() ([]byte, error) {
	if e.finished {
		return nil, nil
	}
	e.finished = true
	if e.failed {
		return nil, nil
	}
	start, err := e.startBytes()
	if err != nil {
		return nil, err
	}
	out := append([]byte{}, start...)
	flushed, err := e.flushTools(true)
	if err != nil {
		return nil, err
	}
	out = append(out, flushed...)
	closed, err := e.closeBlock()
	if err != nil {
		return nil, err
	}
	out = append(out, closed...)
	reason := e.finishReason
	if reason == "" {
		reason = "stop"
	}
	if e.truncated && (reason == "stop" || reason == "" || reason == "tool_calls") {
		reason = "length"
	}
	delta, err := sseEventBytes("message_delta", map[string]any{
		"type":  "message_delta",
		"delta": map[string]any{"stop_reason": anthropicStopReason(reason), "stop_sequence": nil},
		"usage": anthropicUsageMap(e.usage),
	})
	if err != nil {
		return nil, err
	}
	out = append(out, delta...)
	stop, err := sseEventBytes("message_stop", map[string]any{"type": "message_stop"})
	if err != nil {
		return nil, err
	}
	return append(out, stop...), nil
}

func anthropicStopReason(reason string) string {
	switch reason {
	case "tool_calls":
		return "tool_use"
	case "length":
		return "max_tokens"
	case "content_filter", "stop":
		return "end_turn"
	default:
		return "end_turn"
	}
}

func anthropicErrorType(err *model.APIError) string {
	status := 502
	if err != nil && err.Status > 0 {
		status = err.Status
	}
	switch status {
	case 400:
		return "invalid_request_error"
	case 401:
		return "authentication_error"
	case 403:
		return "permission_error"
	case 404:
		return "not_found_error"
	case 413:
		return "request_too_large"
	case 429:
		return "rate_limit_error"
	case 503:
		return "overloaded_error"
	default:
		return "api_error"
	}
}

func anthropicUsageMap(u *model.Usage) map[string]any {
	prompt, completion, cached, cacheCreation, reasoning := 0, 0, 0, 0, 0
	if u != nil {
		prompt = u.PromptTokens
		completion = u.CompletionTokens
		cached = u.CachedTokens
		cacheCreation = u.CacheCreationTokens
		reasoning = u.ReasoningTokens
	}
	if cached > prompt {
		cached = prompt
	}
	inputTokens := prompt - cached - cacheCreation
	if inputTokens < 0 {
		inputTokens = 0
	}
	payload := map[string]any{
		"input_tokens":                inputTokens,
		"output_tokens":               completion,
		"cache_creation_input_tokens": cacheCreation,
		"cache_read_input_tokens":     cached,
		"service_tier":                "standard",
	}
	if reasoning > 0 {
		payload["output_tokens_details"] = map[string]any{"thinking_tokens": reasoning}
	}
	return payload
}
