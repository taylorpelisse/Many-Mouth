package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/model"
)

const queueNoticeText = "上游模型繁忙，等待返回…"

type pendingTool struct {
	id       string
	name     string
	args     strings.Builder
	emitted  int
	opened   bool // 调用头（id/name）已下发给客户端
	streamed bool // 已有参数增量下发给客户端
	done     bool
}

// postProcessStream 包装 provider 事件流：
// 1) 工具调用头与参数增量按序转发：等 id 与 name 齐备后再下发调用头，随后补发缓存的参数增量，
//    收尾时合并 Done 携带的尾部分片或全量快照，避免参数丢失或重复；
// 2) 纯思考无正文时按 reasoning_as_content 把 reasoning 镜像为正文；
// 3) 处理排队事件（request_wait_in_queue / queue_continue）。
// 网关不按 schema 改写参数、不裁决工具调用是否合规，这类转译由各后端自己的协议层负责。
type postProcessStream struct {
	inner          model.ChatStream
	reasoningAs    bool
	pending        map[int]*pendingTool
	finished       map[int]bool
	order          []int
	queue          []model.ChatEvent
	reasoning      strings.Builder
	finishReason   string
	emittedText    bool
	emittedTool    bool
	failed         bool
	done           bool
	queueNotice    bool
	queueAnnounced bool
	truncated      bool
	usageSessionID string
}

func newPostProcessStream(req *model.ChatRequest, inner model.ChatStream, cfg *config.Config) *postProcessStream {
	reasoningAs := true
	if cfg != nil {
		reasoningAs = cfg.ReasoningAsContent
	}
	return &postProcessStream{
		inner: inner, reasoningAs: reasoningAs,
		pending: map[int]*pendingTool{}, finished: map[int]bool{},
		queueNotice: req != nil && req.Stream,
	}
}

func (s *postProcessStream) Next(ctx context.Context) (model.ChatEvent, error) {
	for {
		if len(s.queue) > 0 {
			ev := s.queue[0]
			s.queue = s.queue[1:]
			return ev, nil
		}
		if s.done {
			return model.ChatEvent{}, io.EOF
		}
		ev, err := s.inner.Next(ctx)
		if err != nil {
			if errors.Is(err, io.EOF) {
				s.finalize()
				continue
			}
			return model.ChatEvent{}, err
		}
		s.handle(ev)
	}
}

func (s *postProcessStream) handle(ev model.ChatEvent) {
	if ev.Truncated {
		s.truncated = true
	}
	switch ev.Type {
	case model.EventTextDelta:
		if ev.Text != "" {
			s.emittedText = true
			s.queue = append(s.queue, ev)
		}
	case model.EventReasoningDelta:
		if ev.Reasoning != "" {
			// Synthetic 是网关给客户端看的提示（如排队/压缩中），绝不计入真实推理正文或回退正文。
			if !ev.Synthetic {
				s.reasoning.WriteString(ev.Reasoning)
			}
			s.queue = append(s.queue, ev)
		}
	case model.EventToolCallDelta, model.EventToolCallDone:
		s.handleTool(ev)
	case model.EventQueueWait:
		if s.queueNotice && !s.queueAnnounced {
			s.queueAnnounced = true
			s.queue = append(s.queue, model.ChatEvent{Type: model.EventReasoningDelta, Reasoning: queueNoticeText, Synthetic: true})
		}
		s.queue = append(s.queue, ev)
	case model.EventQueueContinue:
		s.failed = true
		fault := false
		s.queue = append(s.queue, model.ChatEvent{
			Type: model.EventError,
			Err: &model.APIError{
				Status: http.StatusServiceUnavailable, Type: "api_error", Code: "queued",
				Message:      "upstream requested a queued retry before completing the turn",
				AccountFault: &fault,
			},
		})
	case model.EventUsage:
		s.queue = append(s.queue, ev)
	case model.EventFinish:
		if ev.FinishReason != "" {
			s.finishReason = ev.FinishReason
		}
		s.finalize()
	case model.EventError:
		s.failed = true
		s.queue = append(s.queue, ev)
	}
}

func (s *postProcessStream) handleTool(ev model.ChatEvent) {
	tc := ev.ToolCall
	if tc == nil || s.finished[tc.Index] {
		return
	}
	item := s.pending[tc.Index]
	if item == nil {
		item = &pendingTool{}
		s.pending[tc.Index] = item
		s.order = append(s.order, tc.Index)
	}
	if tc.ID != "" {
		item.id = tc.ID
	}
	if tc.Name != "" {
		item.name = tc.Name
	}
	if tc.Done || ev.Type == model.EventToolCallDone {
		s.finishTool(tc.Index, item, tc.Arguments)
		return
	}
	if tc.Arguments != "" {
		item.args.WriteString(tc.Arguments)
	}
	s.flushTool(item, tc.Index)
}

// flushTool 在 id 与 name 都齐备后再下发调用头，随后按顺序补发缓存的参数增量，
// 避免参数早于 name 到达被丢弃，或空 ID 头让下游编码器永远等不到 id。
func (s *postProcessStream) flushTool(item *pendingTool, index int) {
	if item == nil || item.name == "" || item.id == "" {
		return
	}
	if !item.opened {
		item.opened = true
		s.queue = append(s.queue, model.ChatEvent{
			Type:     model.EventToolCallDelta,
			ToolCall: &model.ToolCallDelta{Index: index, ID: item.id, Name: item.name},
		})
	}
	raw := item.args.String()
	if len(raw) > item.emitted {
		delta := raw[item.emitted:]
		item.emitted = len(raw)
		item.streamed = true
		s.queue = append(s.queue, model.ChatEvent{
			Type:     model.EventToolCallDelta,
			ToolCall: &model.ToolCallDelta{Index: index, Arguments: delta},
		})
	}
}

func (s *postProcessStream) finishTool(index int, item *pendingTool, finalArgs string) {
	if item == nil || item.done || s.finished[index] {
		return
	}
	item.done = true
	s.finished[index] = true
	if item.name == "" {
		delete(s.pending, index)
		return
	}
	// Done 事件可能携带未下发的尾部分片（增量）或全量快照，先并入 item.args 再统一算未下发后缀。
	if finalArgs != "" {
		cur := item.args.String()
		switch {
		case strings.HasPrefix(finalArgs, cur):
			item.args.Reset()
			item.args.WriteString(finalArgs)
		case finalArgs != cur:
			item.args.WriteString(finalArgs)
		}
	}
	raw := item.args.String()
	if raw == "" {
		raw = "{}"
	}
	if item.id == "" {
		sum := sha256.Sum256([]byte(item.name + "\x00" + strconv.Itoa(index) + "\x00" + raw))
		item.id = "call_" + hex.EncodeToString(sum[:])[:24]
	}
	if item.opened {
		if len(raw) > item.emitted {
			s.queue = append(s.queue, model.ChatEvent{
				Type:     model.EventToolCallDelta,
				ToolCall: &model.ToolCallDelta{Index: index, Arguments: raw[item.emitted:]},
			})
			item.emitted = len(raw)
		}
		s.emittedTool = true
		delete(s.pending, index)
		s.queue = append(s.queue, model.ChatEvent{
			Type:     model.EventToolCallDone,
			ToolCall: &model.ToolCallDelta{Index: index, Done: true},
		})
		return
	}
	// 从未增量下发过（后端一次性给出完整参数）：调用头与参数合并在一个 Done 事件里下发。
	s.emittedTool = true
	item.opened = true
	delete(s.pending, index)
	s.queue = append(s.queue, model.ChatEvent{
		Type: model.EventToolCallDelta,
		ToolCall: &model.ToolCallDelta{
			Index: index, ID: item.id, Name: item.name, Arguments: raw, Done: true,
		},
	})
}

func (s *postProcessStream) finalize() {
	s.done = true
	for _, index := range s.order {
		if item := s.pending[index]; item != nil {
			s.finishTool(index, item, "")
		}
	}
	if s.failed {
		return
	}
	reasoning := s.reasoning.String()
	if s.reasoningAs && !s.emittedTool && !s.emittedText && strings.TrimSpace(reasoning) != "" {
		s.emittedText = true
		s.queue = append(s.queue, model.ChatEvent{Type: model.EventTextDelta, Text: reasoning})
	}
	reason := s.finishReason
	if s.truncated && (reason == "" || reason == "stop" || reason == "tool_calls") {
		reason = "length"
	}
	if reason == "" {
		reason = "stop"
	}
	s.queue = append(s.queue, model.ChatEvent{Type: model.EventFinish, FinishReason: reason, Truncated: s.truncated})
}

func (s *postProcessStream) Close() error {
	if s.inner != nil {
		return s.inner.Close()
	}
	return nil
}

// UsageSessionID 透传底层流给出的计费会话 ID（V5 使用 user_message_id）。
func (s *postProcessStream) UsageSessionID() string {
	if s.usageSessionID != "" {
		return s.usageSessionID
	}
	if p, ok := s.inner.(interface{ UsageSessionID() string }); ok {
		return p.UsageSessionID()
	}
	return ""
}

// ChannelHint 透传底层流选择的通道（v5/v3/text）。
func (s *postProcessStream) ChannelHint() string {
	if p, ok := s.inner.(interface{ ChannelHint() string }); ok {
		return p.ChannelHint()
	}
	return ""
}

// AfterCompaction 透传底层流是否带压缩标记。
func (s *postProcessStream) AfterCompaction() bool {
	if p, ok := s.inner.(interface{ AfterCompaction() bool }); ok {
		return p.AfterCompaction()
	}
	return false
}
