package protocol

import (
	"errors"
	"net/http"

	"github.com/many-mouth/many-mouth/internal/core/model"
)

// StreamEncoder 将统一事件编码为下游协议字节（OpenAI/Anthropic/Responses）。
type StreamEncoder interface {
	Encode(ev model.ChatEvent) ([]byte, error)
	Finish() ([]byte, error)
}

type Options struct {
	RequestID          string
	Model              string
	Stream             bool
	MaxTokens          int
	PreviousResponseID string
	ParallelToolCalls  *bool
	CustomTools        []string
	Thinking           bool
	Store              *bool
}

var ErrNotImplemented = errors.New("not implemented")

// ParseOpenAIChatRequest 解析 /v1/chat/completions 请求体。
func ParseOpenAIChatRequest(r *http.Request, maxBytes int64) (*model.ChatRequest, error) {
	return parseOpenAIChatRequest(r, maxBytes)
}

// ParseAnthropicMessagesRequest 解析 /v1/messages 请求体。
func ParseAnthropicMessagesRequest(r *http.Request, maxBytes int64) (*model.ChatRequest, error) {
	return parseAnthropicMessagesRequest(r, maxBytes)
}

// ParseResponsesRequest 解析 /v1/responses 请求体。
func ParseResponsesRequest(r *http.Request, maxBytes int64) (*model.ChatRequest, error) {
	return parseResponsesRequest(r, maxBytes)
}

func NewOpenAIStreamEncoder(opts Options) StreamEncoder {
	return newOpenAIStreamEncoder(opts)
}

func NewAnthropicStreamEncoder(opts Options) StreamEncoder {
	return newAnthropicStreamEncoder(opts)
}

func NewResponsesStreamEncoder(opts Options) StreamEncoder {
	return newResponsesStreamEncoder(opts)
}

// EncodeOpenAINonStream 将收集完的事件编码为非流式响应体。
func EncodeOpenAINonStream(req *model.ChatRequest, events []model.ChatEvent) ([]byte, error) {
	return encodeOpenAINonStream(req, events)
}

// EncodeOpenAINonStreamWithMeta 在非流式响应体里附加 trae 元数据。
func EncodeOpenAINonStreamWithMeta(req *model.ChatRequest, events []model.ChatEvent, meta map[string]any) ([]byte, error) {
	return encodeOpenAINonStreamWithMeta(req, events, meta)
}

// EncodeAnthropicNonStream 将收集完的事件编码为非流式 Anthropic 响应体。
func EncodeAnthropicNonStream(req *model.ChatRequest, events []model.ChatEvent, maxTokens int) ([]byte, error) {
	return encodeAnthropicNonStream(req, events, maxTokens)
}

// ResponsesNonStreamOptions 控制非流式 Responses 编码。
type ResponsesNonStreamOptions struct {
	Model              string
	PreviousResponseID string
	CustomTools        []string
	ParallelToolCalls  *bool
	MaxOutputTokens    int
	Store              *bool
}

// ResponsesNonStreamResult 是编码后的非流式 Responses 结果，同时携带落历史所需对象。
type ResponsesNonStreamResult struct {
	Body       []byte
	Response   map[string]any
	Assistant  map[string]any
	ResponseID string
}

// EncodeResponsesNonStream 将收集完的事件编码为非流式 Responses 响应。
func EncodeResponsesNonStream(req *model.ChatRequest, events []model.ChatEvent, opts ResponsesNonStreamOptions) (*ResponsesNonStreamResult, error) {
	return encodeResponsesNonStream(req, events, opts)
}

// ResponsesStreamResult 由 Responses 流式编码器实现，供网关落历史。
type ResponsesStreamResult interface {
	StreamEncoder
	ResponseID() string
	FinalResponse() map[string]any
	AssistantMessage() map[string]any
	Failed() bool
}

// NewResponsesStreamEncoderWithResult 返回带结果访问能力的 Responses 流式编码器。
func NewResponsesStreamEncoderWithResult(opts Options) ResponsesStreamResult {
	return newResponsesStreamEncoder(opts).(*responsesStreamEncoder)
}

func WriteOpenAIError(w http.ResponseWriter, err *model.APIError) {
	writeOpenAIError(w, err)
}
