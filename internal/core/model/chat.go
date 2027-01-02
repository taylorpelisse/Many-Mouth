package model

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
)

// Role 是统一 IR 中的消息角色。
type Role string

const (
	RoleSystem    Role = "system"
	RoleDeveloper Role = "developer"
	RoleUser      Role = "user"
	RoleAssistant Role = "assistant"
	RoleTool      Role = "tool"
)

// StatusClientClosedRequest 是客户端主动断开时使用的非标准 HTTP 状态码（net/http 未定义）。
const StatusClientClosedRequest = 499

// ContentPart 是消息内容片段，统一文本与多模态输入。
type ContentPart struct {
	Type     string `json:"type"`
	Text     string `json:"text,omitempty"`
	ImageURL string `json:"image_url,omitempty"`
	Detail   string `json:"detail,omitempty"`
	MimeType string `json:"mime_type,omitempty"`
	Data     string `json:"data,omitempty"`
	FileName string `json:"file_name,omitempty"`
	// Raw 保存未知内容块的原始 JSON，供后端透传。
	Raw json.RawMessage `json:"-"`
}

type ToolFunction struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

type ToolCall struct {
	ID       string       `json:"id"`
	Type     string       `json:"type,omitempty"`
	Function ToolFunction `json:"function"`
}

type Message struct {
	Role       Role          `json:"role"`
	Content    []ContentPart `json:"content,omitempty"`
	Name       string        `json:"name,omitempty"`
	ToolCallID string        `json:"tool_call_id,omitempty"`
	ToolCalls  []ToolCall    `json:"tool_calls,omitempty"`
	Reasoning  string        `json:"reasoning,omitempty"`
	// IsError 标记工具结果是否失败（Anthropic tool_result 的 is_error）。
	IsError bool            `json:"is_error,omitempty"`
	Raw     json.RawMessage `json:"-"`
}

// Text 返回消息里的纯文本内容。
func (m Message) Text() string {
	out := ""
	for _, part := range m.Content {
		if part.Type == "text" || part.Type == "input_text" {
			out += part.Text
		}
	}
	return out
}

type ToolFunctionDefinition struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parameters,omitempty"`
	// Strict 透传官方工具的 strict 字段。
	Strict *bool `json:"strict,omitempty"`
	// Extra 保存 name/description/parameters/strict 之外的原样扩展字段。
	Extra map[string]json.RawMessage `json:"-"`
}

type Tool struct {
	Type     string                 `json:"type"`
	Function ToolFunctionDefinition `json:"function"`
}

// ToolChoice.Mode: auto / none / required / function
type ToolChoice struct {
	Mode string `json:"mode"`
	Name string `json:"name,omitempty"`
}

// ChatRequest 是下游协议解析后的统一请求。
type ChatRequest struct {
	RequestID          string `json:"request_id"`
	ConversationID     string `json:"conversation_id,omitempty"`
	ConversationFamily string `json:"conversation_family,omitempty"`
	// ImageScope 是历史图片的作用域键：隐式会话会额外混入客户端 IP 做租户隔离。
	ImageScope string `json:"image_scope,omitempty"`
	// ConversationNamespace / ConversationUser 是网关计算隐式会话键时使用的 namespace 与 user，
	// 透传给后端以便在第 1 轮拿到助手回复后用同一材料重算「完整键」并补写会话（见 internal/core/convkey）。
	ConversationNamespace string            `json:"conversation_namespace,omitempty"`
	ConversationUser      string            `json:"conversation_user,omitempty"`
	Provider              string            `json:"provider,omitempty"`
	Model                 string            `json:"model"`
	Stream                bool              `json:"stream"`
	Messages              []Message         `json:"messages"`
	Tools                 []Tool            `json:"tools,omitempty"`
	ToolChoice            *ToolChoice       `json:"tool_choice,omitempty"`
	ParallelToolCalls     *bool             `json:"parallel_tool_calls,omitempty"`
	MaxTokens             int               `json:"max_tokens,omitempty"`
	Temperature           *float64          `json:"temperature,omitempty"`
	TopP                  *float64          `json:"top_p,omitempty"`
	Stop                  []string          `json:"stop,omitempty"`
	ReasoningEffort       string            `json:"reasoning_effort,omitempty"`
	ClientIP              string            `json:"client_ip,omitempty"`
	APIKeyID              string            `json:"api_key_id,omitempty"`
	AccountID             string            `json:"account_id,omitempty"`
	Metadata              map[string]any    `json:"metadata,omitempty"`
	Headers               map[string]string `json:"-"`
	RawBody               []byte            `json:"-"`
	// ForceNative 强制工具探针走原生通道。
	ForceNative bool `json:"-"`
	// Thinking 标记下游（Anthropic）开启了扩展思考，推理增量需按 thinking 块下发。
	Thinking bool `json:"-"`
}

// EventType 是统一流式事件类型。
type EventType string

const (
	EventTextDelta      EventType = "text_delta"
	EventReasoningDelta EventType = "reasoning_delta"
	EventToolCallDelta  EventType = "tool_call_delta"
	EventToolCallDone   EventType = "tool_call_done"
	EventUsage          EventType = "usage"
	EventFinish         EventType = "finish"
	EventError          EventType = "error"
	// EventQueueWait 表示上游要求排队等待（request_wait_in_queue）；
	// EventQueueContinue 表示上游要求客户端稍后重试（queue_continue）。
	EventQueueWait     EventType = "request_wait_in_queue"
	EventQueueContinue EventType = "queue_continue"
)

type ToolCallDelta struct {
	Index     int    `json:"index"`
	ID        string `json:"id,omitempty"`
	Name      string `json:"name,omitempty"`
	Arguments string `json:"arguments,omitempty"`
	Done      bool   `json:"done,omitempty"`
}

type Usage struct {
	PromptTokens        int      `json:"prompt_tokens"`
	CompletionTokens    int      `json:"completion_tokens"`
	TotalTokens         int      `json:"total_tokens"`
	CachedTokens        int      `json:"cached_tokens,omitempty"`
	CacheCreationTokens int      `json:"cache_creation_tokens,omitempty"`
	ReasoningTokens     int      `json:"reasoning_tokens,omitempty"`
	Credits             *float64 `json:"credits,omitempty"`
	BillingType         string   `json:"billing_type,omitempty"`
}

// ChatEvent 是 Provider 向上返回、协议层向下编码的统一事件。
type ChatEvent struct {
	Type         EventType      `json:"type"`
	Text         string         `json:"text,omitempty"`
	Reasoning    string         `json:"reasoning,omitempty"`
	ToolCall     *ToolCallDelta `json:"tool_call,omitempty"`
	Usage        *Usage         `json:"usage,omitempty"`
	FinishReason string         `json:"finish_reason,omitempty"`
	Err          *APIError      `json:"error,omitempty"`
	// QueuePosition / QueueWaitSeconds 为排队事件的附加信息，供网关/日志展示；
	// 上游未提供时保持零值。
	QueuePosition    int `json:"queue_position,omitempty"`
	QueueWaitSeconds int `json:"queue_wait_seconds,omitempty"`
	// Truncated 标记本轮是否因输出额度耗尽丢弃了残缺工具调用（dropped_truncated_call），
	// 仅用于 usage_events.truncated，不代表客户端侧 max_tokens 截断。
	Truncated bool `json:"truncated,omitempty"`
	// Synthetic 标记网关注入的提示事件（如排队提示），不是上游真实输出。
	Synthetic bool `json:"-"`
	// ContextCompacted 标记本轮上游服务端对上下文做了压缩，网关据此豁免 inputFloor；不写入客户端 JSON。
	ContextCompacted bool `json:"-"`
	// ContextGatewayCompacted 标记本轮压缩由网关自身完成（本地折叠/模型总结压缩，对应 trae 的 localCompressed），
	// 仅用于日志区分压缩来源；不写入客户端 JSON。
	ContextGatewayCompacted bool `json:"-"`
	// ContextPartial 标记本轮发往上游的 prompt 只是客户端请求的一部分（服务端续聊只发尾段，或全量重放被预算裁剪），
	// 上游上报的 prompt_tokens 才是模型真实上下文，网关据此豁免 inputFloor；不写入客户端 JSON。
	ContextPartial bool `json:"-"`
	// ContextTrimmed 标记网关侧因请求体预算对重放内容做了裁切（对应 prepareUnifiedReplay 的 Partial，不含正常续聊只发尾段）；
	// 仅用于日志展示裁切状态；不写入客户端 JSON。
	ContextTrimmed bool `json:"-"`
}

// ChatStream 是 Provider 返回的流式事件迭代器；结束返回 io.EOF。
type ChatStream interface {
	Next(ctx context.Context) (ChatEvent, error)
	Close() error
}

// APIError 统一对外错误结构。
type APIError struct {
	Status       int    `json:"-"`
	Message      string `json:"message"`
	Type         string `json:"type"`
	Code         string `json:"code"`
	AccountFault *bool  `json:"-"`
	// Cause 保留底层错误链（例如网络出口 UnavailableError），供 errors.Is/As 命中。
	Cause error `json:"-"`
}

func (e *APIError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("%s (%s)", e.Message, e.Code)
}

// Unwrap 暴露底层原因，配合 egress.IsUnavailable 等错误链判断。
func (e *APIError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// CauseError 返回底层原因（便于调用方显式读取，不参与 errors.Is）。
func (e *APIError) CauseError() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

func NewAPIError(status int, code, message string) *APIError {
	typ := "invalid_request_error"
	switch status {
	case 401:
		typ = "authentication_error"
	case 403:
		typ = "permission_error"
	case 404:
		typ = "not_found_error"
	case 429:
		typ = "rate_limit_error"
	case 500, 502, 503, 504:
		typ = "api_error"
	}
	return &APIError{Status: status, Message: message, Type: typ, Code: code}
}

// ErrStreamDone 可作为便捷结束错误使用。
var ErrStreamDone = io.EOF

// AccountRef 是选号结果，不携带明文凭据。
type AccountRef struct {
	ID                   string `json:"id"`
	Provider             string `json:"provider"`
	UserID               string `json:"user_id"`
	Label                string `json:"label"`
	Status               string `json:"status"`
	ModelRequestsEnabled bool   `json:"model_requests_enabled"`
}

// PickPolicy 是选号约束。
type PickPolicy struct {
	APIKeyID        string   `json:"api_key_id,omitempty"`
	PoolID          string   `json:"pool_id,omitempty"`
	AllowedAccounts []string `json:"allowed_accounts,omitempty"`
	ExcludeAccounts []string `json:"exclude_accounts,omitempty"`
	ConversationKey string   `json:"conversation_key,omitempty"`
	Model           string   `json:"model,omitempty"`
}

// ProviderCapabilities 描述后端支持的能力，供网关与前端按能力展示。
type ProviderCapabilities struct {
	Tools       bool `json:"tools"`
	Multimodal  bool `json:"multimodal"`
	NativeTools bool `json:"native_tools"`
	Media       bool `json:"media"`
	AccountPool bool `json:"account_pool"`
	Catalog     bool `json:"catalog"`
	Maintenance bool `json:"maintenance"`
}

// Model 是聚合后的模型目录条目。
type Model struct {
	ID                    string   `json:"id"`
	Name                  string   `json:"name"`
	Provider              string   `json:"provider,omitempty"`
	Series                string   `json:"series,omitempty"`
	ContextWindow         int      `json:"context_window,omitempty"`
	MaxContext            int      `json:"max_context,omitempty"`
	MaxOutput             int      `json:"max_output,omitempty"`
	PromptMaxTokens       int      `json:"prompt_max_tokens,omitempty"`
	ReasoningLevels       []string `json:"reasoning_levels,omitempty"`
	DefaultReasoningLevel string   `json:"default_reasoning_level,omitempty"`
	Multimodal            bool     `json:"multimodal"`
	ToolsSupported        bool     `json:"tools_supported"`
	MaxMode               bool     `json:"max_mode"`
	UsageCost             *float64 `json:"usage_cost,omitempty"`
}
