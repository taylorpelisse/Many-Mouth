package protocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/many-mouth/many-mouth/internal/core/model"
)

type anthropicBody struct {
	Model         string            `json:"model"`
	System        json.RawMessage   `json:"system"`
	Messages      []json.RawMessage `json:"messages"`
	Tools         []json.RawMessage `json:"tools"`
	ToolChoice    json.RawMessage   `json:"tool_choice"`
	MaxTokens     *int              `json:"max_tokens"`
	StopSequences []string          `json:"stop_sequences"`
	Stream        bool              `json:"stream"`
	Temperature   *float64          `json:"temperature"`
	TopP          *float64          `json:"top_p"`
	Metadata      map[string]any    `json:"metadata"`
	Thinking      json.RawMessage   `json:"thinking"`
}

type anthropicSourceWire struct {
	Type      string `json:"type"`
	MediaType string `json:"media_type"`
	Data      string `json:"data"`
	URL       string `json:"url"`
}

type anthropicBlockWire struct {
	Type      string               `json:"type"`
	Text      string               `json:"text"`
	Source    *anthropicSourceWire `json:"source"`
	ID        string               `json:"id"`
	Name      string               `json:"name"`
	Input     json.RawMessage      `json:"input"`
	ToolUseID string               `json:"tool_use_id"`
	Content   json.RawMessage      `json:"content"`
	Title     string               `json:"title"`
	IsError   bool                 `json:"is_error"`
}

func parseAnthropicMessagesRequest(r *http.Request, maxBytes int64) (*model.ChatRequest, error) {
	raw, err := readBody(r, maxBytes)
	if err != nil {
		return nil, err
	}
	var body anthropicBody
	if err := decodeJSONObject(raw, &body); err != nil {
		return nil, badRequest("invalid_json", "invalid JSON body")
	}
	// Anthropic 规范里 max_tokens 必填。
	if body.MaxTokens == nil || *body.MaxTokens <= 0 {
		return nil, badRequest("invalid_request_error", "max_tokens is required")
	}
	if strings.TrimSpace(body.Model) == "" {
		return nil, badRequest("invalid_request_error", "model is required")
	}
	req := &model.ChatRequest{
		Model:       body.Model,
		Stream:      body.Stream,
		MaxTokens:   *body.MaxTokens,
		Temperature: body.Temperature,
		TopP:        body.TopP,
		Stop:        body.StopSequences,
		Metadata:    body.Metadata,
	}
	if thinking, effort := parseAnthropicThinking(body.Thinking); thinking {
		req.Thinking = true
		req.ReasoningEffort = effort
	}
	fillRequestMeta(req, r, raw)
	if system := parseAnthropicSystem(body.System); system != "" {
		req.Messages = append(req.Messages, model.Message{
			Role:    model.RoleSystem,
			Content: []model.ContentPart{{Type: "text", Text: system}},
		})
	}
	for _, rawMsg := range body.Messages {
		msgs, err := parseAnthropicMessage(rawMsg)
		if err != nil {
			return nil, badRequest("invalid_json", "invalid JSON body")
		}
		req.Messages = append(req.Messages, msgs...)
	}
	if len(req.Messages) == 0 {
		return nil, badRequest("invalid_request_error", "messages is required")
	}
	for _, rawTool := range body.Tools {
		if tool, ok := parseAnthropicTool(rawTool); ok {
			req.Tools = append(req.Tools, tool)
		}
	}
	if len(req.Tools) > 0 {
		req.ToolChoice, req.ParallelToolCalls = parseAnthropicToolChoice(body.ToolChoice)
	}
	return req, nil
}

func parseAnthropicSystem(raw json.RawMessage) string {
	t := bytes.TrimSpace(raw)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) {
		return ""
	}
	if t[0] == '"' {
		var s string
		if err := json.Unmarshal(t, &s); err == nil {
			return s
		}
		return ""
	}
	if t[0] == '[' {
		var blocks []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		if err := json.Unmarshal(t, &blocks); err == nil {
			parts := make([]string, 0, len(blocks))
			for _, block := range blocks {
				if block.Type == "text" && block.Text != "" {
					parts = append(parts, block.Text)
				}
			}
			return strings.Join(parts, "\n")
		}
	}
	return ""
}

// parseAnthropicThinking 解析 thinking 参数：enabled/adaptive 视为开启，
// 按 budget_tokens 估算到 OpenAI 风格推理强度（low/medium/high/max）。
func parseAnthropicThinking(raw json.RawMessage) (bool, string) {
	t := bytes.TrimSpace(raw)
	if len(t) == 0 || t[0] != '{' {
		return false, ""
	}
	var wire struct {
		Type         string `json:"type"`
		BudgetTokens int    `json:"budget_tokens"`
	}
	if err := json.Unmarshal(t, &wire); err != nil {
		return false, ""
	}
	switch strings.ToLower(strings.TrimSpace(wire.Type)) {
	case "enabled", "adaptive":
		effort := "medium"
		switch {
		case wire.BudgetTokens >= 32000:
			effort = "max"
		case wire.BudgetTokens >= 12000:
			effort = "high"
		case wire.BudgetTokens > 0 && wire.BudgetTokens < 4000:
			effort = "low"
		}
		return true, effort
	default:
		return false, ""
	}
}

func parseAnthropicMessage(raw json.RawMessage) ([]model.Message, error) {
	t := bytes.TrimSpace(raw)
	if len(t) == 0 || t[0] != '{' {
		return nil, errors.New("message must be an object")
	}
	var item struct {
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"`
	}
	if err := json.Unmarshal(t, &item); err != nil {
		return nil, err
	}
	role := strings.ToLower(strings.TrimSpace(item.Role))
	if role == "" {
		role = "user"
	}
	c := bytes.TrimSpace(item.Content)
	if len(c) == 0 || bytes.Equal(c, []byte("null")) {
		return nil, nil
	}
	if c[0] == '"' {
		var s string
		if err := json.Unmarshal(c, &s); err != nil {
			return nil, err
		}
		return []model.Message{{
			Role:    model.Role(role),
			Content: []model.ContentPart{{Type: "text", Text: s}},
		}}, nil
	}
	if c[0] != '[' {
		return nil, nil
	}
	var blocks []anthropicBlockWire
	if err := json.Unmarshal(c, &blocks); err != nil {
		return nil, err
	}
	if role == "assistant" {
		if msg := parseAnthropicAssistantBlocks(blocks); msg != nil {
			return []model.Message{*msg}, nil
		}
		return nil, nil
	}
	out := make([]model.Message, 0, len(blocks))
	toolMsgs := make([]model.Message, 0, len(blocks))
	pending := make([]model.ContentPart, 0, len(blocks))
	for _, block := range blocks {
		if strings.EqualFold(strings.TrimSpace(block.Type), "tool_result") {
			toolMsgs = append(toolMsgs, model.Message{
				Role:       model.RoleTool,
				ToolCallID: block.ToolUseID,
				Content:    parseAnthropicToolResultContent(block.Content),
				IsError:    block.IsError,
			})
			continue
		}
		if part, ok := convertAnthropicBlock(block); ok {
			pending = append(pending, part)
		}
	}
	// 同一 user 消息里的 tool_result 先连续输出，附加文本（用户插话）放在工具结果组之后，避免打断配对邻接。
	out = append(out, toolMsgs...)
	if len(pending) > 0 {
		out = append(out, model.Message{Role: model.Role(role), Content: pending})
	}
	return out, nil
}

func parseAnthropicAssistantBlocks(blocks []anthropicBlockWire) *model.Message {
	texts := make([]string, 0, len(blocks))
	calls := make([]model.ToolCall, 0, len(blocks))
	for _, block := range blocks {
		switch strings.ToLower(strings.TrimSpace(block.Type)) {
		case "text":
			texts = append(texts, block.Text)
		case "tool_use":
			if block.Name == "" {
				continue
			}
			calls = append(calls, model.ToolCall{
				ID:   block.ID,
				Type: "function",
				Function: model.ToolFunction{
					Name:      block.Name,
					Arguments: rawToJSONObjectString(block.Input),
				},
			})
		}
	}
	if len(texts) == 0 && len(calls) == 0 {
		return nil
	}
	msg := &model.Message{Role: model.RoleAssistant, ToolCalls: calls}
	if len(texts) > 0 {
		msg.Content = []model.ContentPart{{Type: "text", Text: strings.Join(texts, "\n")}}
	}
	return msg
}

func convertAnthropicBlock(block anthropicBlockWire) (model.ContentPart, bool) {
	switch strings.ToLower(strings.TrimSpace(block.Type)) {
	case "text":
		return model.ContentPart{Type: "text", Text: block.Text}, true
	case "image":
		if block.Source == nil {
			return model.ContentPart{}, false
		}
		switch strings.ToLower(strings.TrimSpace(block.Source.Type)) {
		case "base64":
			if block.Source.Data == "" {
				return model.ContentPart{}, false
			}
			media := block.Source.MediaType
			if media == "" {
				media = "image/png"
			}
			return model.ContentPart{Type: "image_url", ImageURL: "data:" + media + ";base64," + block.Source.Data}, true
		case "url":
			if block.Source.URL == "" {
				return model.ContentPart{}, false
			}
			return model.ContentPart{Type: "image_url", ImageURL: block.Source.URL}, true
		}
	case "document":
		if block.Source == nil {
			return model.ContentPart{}, false
		}
		switch strings.ToLower(strings.TrimSpace(block.Source.Type)) {
		case "text":
			return model.ContentPart{Type: "text", Text: block.Source.Data}, true
		case "base64":
			if block.Source.Data == "" {
				return model.ContentPart{}, false
			}
			media := block.Source.MediaType
			if media == "" {
				media = "application/pdf"
			}
			name := block.Title
			if name == "" {
				name = "document"
			}
			return model.ContentPart{Type: "file", FileName: name, MimeType: media, Data: block.Source.Data}, true
		}
	}
	return model.ContentPart{}, false
}

func parseAnthropicToolResultContent(raw json.RawMessage) []model.ContentPart {
	t := bytes.TrimSpace(raw)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) {
		return []model.ContentPart{{Type: "text", Text: ""}}
	}
	if t[0] == '"' {
		var s string
		if err := json.Unmarshal(t, &s); err == nil {
			return []model.ContentPart{{Type: "text", Text: s}}
		}
	}
	if t[0] == '[' {
		var blocks []anthropicBlockWire
		if err := json.Unmarshal(t, &blocks); err == nil {
			parts := make([]model.ContentPart, 0, len(blocks))
			for _, block := range blocks {
				if part, ok := convertAnthropicBlock(block); ok {
					parts = append(parts, part)
				}
			}
			if len(parts) == 0 {
				return []model.ContentPart{{Type: "text", Text: ""}}
			}
			allText := true
			for _, part := range parts {
				if part.Type != "text" {
					allText = false
					break
				}
			}
			if allText {
				texts := make([]string, len(parts))
				for i, part := range parts {
					texts[i] = part.Text
				}
				return []model.ContentPart{{Type: "text", Text: strings.Join(texts, "\n")}}
			}
			return parts
		}
	}
	return []model.ContentPart{{Type: "text", Text: string(t)}}
}

func parseAnthropicTool(raw json.RawMessage) (model.Tool, bool) {
	t := bytes.TrimSpace(raw)
	if len(t) == 0 || t[0] != '{' {
		return model.Tool{}, false
	}
	var wire struct {
		Name        string          `json:"name"`
		Description string          `json:"description"`
		InputSchema json.RawMessage `json:"input_schema"`
	}
	if err := json.Unmarshal(t, &wire); err != nil {
		return model.Tool{}, false
	}
	name := strings.TrimSpace(wire.Name)
	if name == "" {
		return model.Tool{}, false
	}
	schema := bytes.TrimSpace(wire.InputSchema)
	// 服务端内置工具没有 input_schema，跳过。
	if len(schema) == 0 || schema[0] != '{' {
		return model.Tool{}, false
	}
	return model.Tool{
		Type: "function",
		Function: model.ToolFunctionDefinition{
			Name:        name,
			Description: wire.Description,
			Parameters:  append(json.RawMessage(nil), schema...),
		},
	}, true
}

func parseAnthropicToolChoice(raw json.RawMessage) (*model.ToolChoice, *bool) {
	t := bytes.TrimSpace(raw)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) {
		return nil, nil
	}
	if t[0] == '"' {
		var s string
		if err := json.Unmarshal(t, &s); err != nil {
			return nil, nil
		}
		switch strings.ToLower(strings.TrimSpace(s)) {
		case "auto":
			return &model.ToolChoice{Mode: "auto"}, nil
		case "any":
			return &model.ToolChoice{Mode: "required"}, nil
		case "none":
			return &model.ToolChoice{Mode: "none"}, nil
		default:
			return &model.ToolChoice{Mode: "auto"}, nil
		}
	}
	if t[0] == '{' {
		var obj struct {
			Type                   string `json:"type"`
			Name                   string `json:"name"`
			DisableParallelToolUse bool   `json:"disable_parallel_tool_use"`
		}
		if err := json.Unmarshal(t, &obj); err != nil {
			return nil, nil
		}
		var parallel *bool
		if obj.DisableParallelToolUse {
			disabled := false
			parallel = &disabled
		}
		switch strings.ToLower(strings.TrimSpace(obj.Type)) {
		case "any":
			return &model.ToolChoice{Mode: "required"}, parallel
		case "none":
			return &model.ToolChoice{Mode: "none"}, parallel
		case "tool":
			name := strings.TrimSpace(obj.Name)
			if name != "" {
				return &model.ToolChoice{Mode: "function", Name: name}, parallel
			}
			return nil, parallel
		default:
			return &model.ToolChoice{Mode: "auto"}, parallel
		}
	}
	return nil, nil
}
