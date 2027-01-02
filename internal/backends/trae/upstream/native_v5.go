package upstream

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/klauspost/compress/zstd"
	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/core/config"
)

// Agent v5 端点对齐官方客户端。
const (
	V5GeneratePath = "/api/agent/v5/generate"
	V5InvokePath   = "/api/agent/v5/invoke"
	V5CompactPath  = "/api/agent/v5/compact"
	V5StopPath     = "/api/agent/v5/stop"
	V5DeferTool    = "DeferExecuteTool"
	V5SearchTool   = "ToolSearch"
)
const (
	v5RuleHeading = "\n\n[Tool use in this session]\n"
	v5RuleBody    = "The tools of this session are loaded on demand: to use any tool you must call " +
		"ToolSearch first and then DeferExecuteTool, in exactly this form:\n" +
		"1. ToolSearch({\"tool_names\":[\"mcp_local_<ToolName>\"]})\n" +
		"2. DeferExecuteTool({\"toolName\":\"mcp_local_<ToolName>\",\"params\":{<arguments of the tool>}})\n" +
		"Example: to use the Read tool, call " +
		"ToolSearch({\"tool_names\":[\"mcp_local_Read\"]}) and then " +
		"DeferExecuteTool({\"toolName\":\"mcp_local_Read\",\"params\":{\"file_path\":\"src/app.py\"}}).\n" +
		"Never write a tool call as plain text, and never end your turn with only a " +
		"description of what you intend to do. If the task needs a tool, finish this " +
		"turn with the DeferExecuteTool call."
	V5ToolProtocolRule = v5RuleHeading + "The text above is the conversation so far. Continue it as the assistant. " + v5RuleBody
	// V5ResumeToolRule 是服务端续聊（已有 context_id 的新用户轮）追加的工具协议规则。
	V5ResumeToolRule   = v5RuleHeading + "This is an ongoing conversation; continue it as the assistant. " + v5RuleBody
	V5RejectedCallMark = "[Tool calls rejected]"
)

// V5SkipCompaction 返回是否跳过 V5 自动压缩：固定开启。
func V5SkipCompaction(_ *config.Config) bool {
	return true
}

func V5RetryRule(rejectedTools []string) string {
	if len(rejectedTools) == 0 {
		return ""
	}
	return "\n\n" + V5RejectedCallMark +
		"\nYour previous turn called these tools directly by name and every call " +
		"was rejected, so nothing was executed: " + strings.Join(rejectedTools, ", ") +
		". In this session a tool can only be used through two tool calls: first " +
		"ToolSearch with {\"tool_names\":[\"mcp_local_<ToolName>\"]}, then " +
		"DeferExecuteTool with {\"toolName\":\"mcp_local_<ToolName>\",\"params\":{<arguments>}}. " +
		"Issue those two tool calls now; do not call a tool by its bare name."
}

func V5PromptWithRules(prompt string, entries []map[string]any, rule string) string {
	if len(entries) == 0 || strings.Contains(prompt, strings.TrimSpace(rule)) {
		return prompt
	}
	return prompt + rule
}

// v5RunContextToolList 返回 V5 run_context.capabilities.available_tool_list。
// 上游风控只校验清单不少于 10 项（403 access_rejected [U002]），默认用 10 个冷门占位名
// 避免模型绕过 ToolSearch 直接裸调 Shell/Read 等内置工具，同时附上 ToolSearch / DeferExecuteTool。
func v5RunContextToolList(customSetting string) []string {
	base := config.ResolveNativeAvailableTools(customSetting)
	out := make([]string, 0, len(base)+2)
	seen := map[string]bool{}
	for _, name := range append(base, V5SearchTool, V5DeferTool) {
		if name == "" || seen[name] {
			continue
		}
		seen[name] = true
		out = append(out, name)
	}
	return out
}

func v5BuildRunContext(resolved *ResolvedModel, entries []map[string]any, customToolList string) map[string]any {
	configName := resolved.ConfigName
	if configName == "" {
		configName = resolved.ModelName
	}
	capabilities := map[string]any{
		"available_tool_list":        v5RunContextToolList(customToolList),
		"mcp_tool_names":             map[string]any{},
		"mcp_tools":                  []any{},
		"sub_session_agents":         []any{},
		"sub_session_agent_groups":   map[string]any{},
		"skills":                     []any{},
		"available_plugins":          []any{},
		"connectors":                 []any{},
		"authorization_service_mode": "",
		"supports_server_skills":     false,
		"mcp_folder_base_path":       "",
	}
	if len(entries) > 0 {
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, strValue(e["name"]))
		}
		capabilities["mcp_tool_names"] = map[string]any{McpServer: names}
		capabilities["mcp_tools"] = []map[string]any{{
			"server_name": McpServer, "description": "trae-mouth client tools", "tools": entries,
		}}
	}
	return map[string]any{
		"agent": map[string]any{
			"agent_type": "solo_agent", "model_name": configName, "config_name": configName, "mode_type": 2,
		},
		"capabilities": capabilities,
	}
}

func v5TurnPayload(turn *NativeTurn) map[string]string {
	return map[string]string{
		"user_message_id": turn.UserMessageID, "conversation_id": turn.ConversationID,
		"agent_run_id": turn.AgentRunID,
	}
}

// V5BuildNewBody 构造新 V5 上下文 generate 请求体。
type V5BodyOptions struct {
	Effort               string
	ImageIDs             []string
	HistoryIDList        []string
	Histories            []map[string]any
	AfterCompaction      bool
	BodyExtra            map[string]any
	NativeAvailableTools string
}

// v5TextMessageChunkRunes / v5TextMessageChunkBytes 是 V5 单条 text_content 的字符与字节预算；
// 超过后拆成多条 text 消息，避免上游以 4044（单条消息文字太长）拒绝。
const (
	v5TextMessageChunkRunes = 8000
	v5TextMessageChunkBytes = 8000
)

// V5TextMessages 把 prompt 拆成多条 text 消息，优先在换行处切分。
func V5TextMessages(prompt string) []map[string]any { return v5TextMessages(prompt) }

// v5TextMessages 把 prompt 按单条字符与字节预算拆成多条 text 消息，优先在换行处切分。
func v5TextMessages(prompt string) []map[string]any {
	if len(prompt) <= v5TextMessageChunkBytes && utf8.RuneCountInString(prompt) <= v5TextMessageChunkRunes {
		return []map[string]any{{"type": "text", "text_content": prompt}}
	}
	runes := []rune(prompt)
	messages := make([]map[string]any, 0, (len(prompt)+v5TextMessageChunkBytes-1)/v5TextMessageChunkBytes)
	for start := 0; start < len(runes); {
		end := start
		bytesUsed := 0
		for end < len(runes) && end-start < v5TextMessageChunkRunes {
			n := utf8.RuneLen(runes[end])
			if n < 0 {
				n = 1
			}
			if bytesUsed+n > v5TextMessageChunkBytes {
				break
			}
			bytesUsed += n
			end++
		}
		if end == start {
			end = start + 1
		}
		if end < len(runes) {
			for cut := end; cut > start+(end-start)/2; cut-- {
				if runes[cut-1] == '\n' {
					end = cut
					break
				}
			}
		}
		messages = append(messages, map[string]any{"type": "text", "text_content": string(runes[start:end])})
		start = end
	}
	return messages
}

func V5BuildNewBody(resolved *ResolvedModel, entries []map[string]any, prompt string, turn *NativeTurn, opts V5BodyOptions) map[string]any {
	prompt = V5PromptWithRules(prompt, entries, V5ToolProtocolRule)
	messages := v5TextMessages(prompt)
	for _, id := range opts.ImageIDs {
		if id != "" {
			messages = append(messages, map[string]any{"type": "image", "image_id": id})
		}
	}
	body := map[string]any{
		"history_id_list":                  nonNilStrings(opts.HistoryIDList),
		"input":                            map[string]any{"user_message": map[string]any{"messages": messages}},
		"turn":                             v5TurnPayload(turn),
		"run_context":                      v5BuildRunContext(resolved, entries, opts.NativeAvailableTools),
		"biz_context":                      map[string]any{"window_type": "IDE"},
		"output_length_recovery_supported": true,
	}
	if opts.AfterCompaction {
		body["after_compaction"] = true
	}
	if len(opts.Histories) > 0 {
		body["histories"] = opts.Histories
	}
	if opts.Effort != "" {
		body["options"] = map[string]any{"reasoning_effort_level": opts.Effort}
	}
	for k, v := range opts.BodyExtra {
		body[k] = v
	}
	return body
}

// V5BuildResumeBody 构造已有 V5 上下文的新用户轮请求体（服务端续聊）：
// 只带本轮新用户消息，历史由 context_id + history_id_list 在服务端引用。
func V5BuildResumeBody(turn *NativeTurn, prompt string, entries []map[string]any, opts V5BodyOptions) map[string]any {
	prompt = V5PromptWithRules(prompt, entries, V5ResumeToolRule)
	messages := v5TextMessages(prompt)
	for _, id := range opts.ImageIDs {
		if id != "" {
			messages = append(messages, map[string]any{"type": "image", "image_id": id})
		}
	}
	body := map[string]any{
		"context_id":                       turn.ContextID,
		"history_id_list":                  nonNilStrings(turn.HistoryIDs),
		"input":                            map[string]any{"user_message": map[string]any{"messages": messages}},
		"turn":                             v5TurnPayload(turn),
		"biz_context":                      map[string]any{"window_type": "IDE"},
		"output_length_recovery_supported": true,
	}
	if turn.AfterCompaction || opts.AfterCompaction {
		body["after_compaction"] = true
	}
	if len(opts.Histories) > 0 {
		body["histories"] = opts.Histories
	}
	if opts.Effort != "" {
		body["options"] = map[string]any{"reasoning_effort_level": opts.Effort}
	}
	for k, v := range opts.BodyExtra {
		body[k] = v
	}
	return body
}

// V5BuildContinueBody 构造带工具结果的续接请求体。
func V5BuildContinueBody(turn *NativeTurn, results []map[string]any, histories []map[string]any, afterCompaction bool) map[string]any {
	body := map[string]any{
		"context_id":                       turn.ContextID,
		"history_id_list":                  nonNilStrings(turn.HistoryIDs),
		"input":                            map[string]any{"tool_results": map[string]any{"results": results}},
		"turn":                             v5TurnPayload(turn),
		"biz_context":                      map[string]any{"window_type": "IDE"},
		"output_length_recovery_supported": true,
	}
	flagged := turn.AfterCompaction || afterCompaction
	if flagged {
		body["after_compaction"] = true
	}
	if len(histories) > 0 {
		body["histories"] = histories
	}
	return body
}

// V5ToolResultEntry 构造 V5 工具结果条目。
func V5ToolResultEntry(callID, toolName, content string, isError bool) map[string]any {
	status := "success"
	if isError {
		status = "error"
	}
	entry := map[string]any{
		"tool_call_id": callID, "tool_name": toolName, "status": status,
		"content": content, "is_truncated": false,
	}
	if isError {
		if runeLen(content) > 500 {
			content = prefixRunes(content, 500)
		}
		entry["error_message"] = content
	}
	return entry
}

var v5RouteFallbackStatuses = map[int]bool{http.StatusNotFound: true, http.StatusMethodNotAllowed: true, http.StatusGone: true, http.StatusNotImplemented: true}

// v5BodyEncodingHeader 是 V5 请求体压缩后携带的编码头。
const v5BodyEncodingHeader = "x-trae-body-encoding"

// v5CompressThreshold 是启用 zstd 压缩的最小请求体字节数；
// 环境变量 TRAE_V5_ZSTD_THRESHOLD 可覆盖，设为 0 表示关闭压缩。
var v5CompressThreshold = 1024

var v5ZstdEncoder = func() *zstd.Encoder {
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		return nil
	}
	return enc
}()

func v5CompressThresholdValue() int {
	if raw := strings.TrimSpace(os.Getenv("TRAE_V5_ZSTD_THRESHOLD")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 0 {
			return n
		}
	}
	return v5CompressThreshold
}

// compressV5Body 按官方行为对 V5 请求体做 zstd 压缩；
// 未达阈值、压缩异常或压缩后没有变小时返回原始 JSON 与 false，由调用方回退未压缩发送。
func compressV5Body(plain []byte) (data []byte, ok bool) {
	threshold := v5CompressThresholdValue()
	if threshold <= 0 || len(plain) < threshold || v5ZstdEncoder == nil {
		return plain, false
	}
	defer func() {
		if recover() != nil {
			data, ok = plain, false
		}
	}()
	compressed := v5ZstdEncoder.EncodeAll(plain, make([]byte, 0, len(plain)))
	if len(compressed) == 0 || len(compressed) >= len(plain) {
		return plain, false
	}
	return compressed, true
}

func v5PostJSON(ctx context.Context, client *http.Client, cfg *config.Config, ep Endpoints, token, userID string, device account.DeviceProfile, body any, path string, accept string, retryAllHosts bool) (map[string]any, int, string, error) {
	if client == nil {
		client = newHTTPClientForConfig(cfg)
	}
	plain, err := NativeWireBytes(body)
	if err != nil {
		return nil, 0, "", err
	}
	now := time.Now()
	at := now.Unix()
	atMS := at*1000 + int64(now.Nanosecond()/1e6)
	pinBytes := make([]byte, 8)
	_, _ = randRead(pinBytes)
	pin := hexString(pinBytes)
	wirePlain, compressed := compressV5Body(plain)
	encrypted, err := encryptNativeBodyReuse(wirePlain, pinBytes, at, cfg)
	if err != nil {
		return nil, 0, "", err
	}
	headers := nativeHeadersForPath(ctx, cfg, ep, token, userID, device, pin, at, atMS, path)
	headers["Content-Type"] = "application/json"
	headers["Accept"] = accept
	headers["x-trae-request-id"] = "req_" + randomHex(12)
	if compressed {
		headers[v5BodyEncodingHeader] = "zstd"
	}
	urls := nativeURLs(cfg, path)
	var lastErr error
	var lastData map[string]any
	var lastStatus int
	var lastText string
	for index, url := range urls {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(encrypted))
		if err != nil {
			lastErr = err
			continue
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		// 上游不接受 zstd 编码时回退未压缩请求一次，避免新编码影响原有可用性。
		if resp.StatusCode == http.StatusBadRequest && compressed {
			if plainEnc, encErr := encryptNativeBodyReuse(plain, pinBytes, at, cfg); encErr == nil {
				if retryReq, rerr := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(plainEnc)); rerr == nil {
					for k, v := range headers {
						if k == v5BodyEncodingHeader {
							continue
						}
						retryReq.Header.Set(k, v)
					}
					if retryResp, derr := client.Do(retryReq); derr == nil {
						resp.Body.Close()
						resp = retryResp
					}
				}
			}
		}
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
		resp.Body.Close()
		status := resp.StatusCode
		text := string(data)
		var parsed map[string]any
		_ = json.Unmarshal(data, &parsed)
		if retryAllHosts {
			if status >= http.StatusBadRequest || parsed == nil {
				lastErr = fmt.Errorf("native v5 HTTP %d: %s", status, truncateStr(text, 300))
				lastData, lastStatus, lastText = nil, status, text
				if index+1 < len(urls) {
					continue
				}
				return nil, status, text, nil
			}
			return parsed, status, text, nil
		}
		lastData, lastStatus, lastText = parsed, status, text
		if v5RouteFallbackStatuses[status] && index+1 < len(urls) {
			lastErr = fmt.Errorf("native v5 HTTP %d: %s", status, truncateStr(text, 300))
			continue
		}
		return parsed, status, text, nil
	}
	if lastStatus != 0 {
		return lastData, lastStatus, lastText, nil
	}
	if lastErr == nil {
		lastErr = errors.New("no native endpoint")
	}
	return nil, 0, "", lastErr
}

// V5Invoke 调用 V5 invoke（ToolSearch 等云端工具）。
func V5Invoke(ctx context.Context, client *http.Client, cfg *config.Config, ep Endpoints, token, userID string, device account.DeviceProfile, body map[string]any) (map[string]any, error) {
	var lastErr string
	for attempt := 0; attempt < 2; attempt++ {
		data, status, text, err := v5PostJSON(ctx, client, cfg, ep, token, userID, device, body, V5InvokePath, "application/json, text/event-stream", false)
		if err != nil {
			lastErr = "native v5 invoke failed: " + err.Error()
		} else if status < http.StatusBadRequest {
			if data == nil {
				return nil, &NativeUnavailable{Message: "native v5 invoke invalid JSON: " + truncateStr(text, 400)}
			}
			if n, ok := toInt(data["code"]); ok && n == 0 {
				if tr, ok := data["tool_result"].(map[string]any); ok {
					_ = tr
					return data, nil
				}
			}
			action := stringField(data, "recovery_action")
			message := firstNonEmpty(stringField(data, "message"), stringField(data, "error"), truncateStr(text, 300))
			switch action {
			case "rebuild_context":
				return nil, &NativeUnavailable{Message: "native v5 invoke rebuild_context: " + message}
			case "retry_request", "continue":
				lastErr = "native v5 invoke " + action + ": " + message
				if action == "retry_request" && attempt == 0 {
					break
				}
				return nil, &NativeUnavailable{Message: lastErr}
			default:
				return nil, &NativeUnavailable{Message: "native v5 invoke rejected: " + message}
			}
		} else {
			if status == http.StatusUnauthorized || status == http.StatusForbidden || status == http.StatusTooManyRequests {
				return nil, &UpstreamError{Message: fmt.Sprintf("native v5 invoke HTTP %d: %s", status, text), Status: status, AccountFault: true}
			}
			if status == http.StatusBadRequest {
				return nil, &NativeUnavailable{Message: fmt.Sprintf("native v5 invoke HTTP 400: %s", text)}
			}
			if status == http.StatusNotFound || status == http.StatusMethodNotAllowed || status == http.StatusGone || status == http.StatusNotImplemented {
				lastErr = fmt.Sprintf("native v5 invoke HTTP %d: %s", status, text)
			} else if status == http.StatusConflict {
				return nil, &NativeUnavailable{Message: "native v5 context unavailable: " + text}
			} else if status >= http.StatusInternalServerError {
				lastErr = fmt.Sprintf("native v5 invoke HTTP %d: %s", status, text)
			} else {
				return nil, &NativeUnavailable{Message: fmt.Sprintf("native v5 invoke HTTP %d: %s", status, text)}
			}
		}
		if attempt == 0 {
			time.Sleep(500 * time.Millisecond)
		}
	}
	return nil, &NativeUnavailable{Message: firstNonEmpty(lastErr, "native v5 invoke failed")}
}

// V5Compact 调用 V5 compact 并返回 updates。
func V5Compact(ctx context.Context, client *http.Client, cfg *config.Config, ep Endpoints, token, userID string, device account.DeviceProfile, body map[string]any) ([]map[string]any, error) {
	events, closeFn, err := NativeStream(ctx, client, cfg, ep, token, userID, device, body, V5CompactPath, 0)
	if err != nil {
		return nil, err
	}
	defer closeFn()
	var updates []map[string]any
	completed := false
	for ev := range events {
		if ev.Err != nil {
			return nil, ev.Err
		}
		switch ev.Event {
		case "error":
			return nil, V5RaiseError(ev.Data)
		case "compaction":
			if list, ok := ev.Data["updates"].([]any); ok {
				for _, item := range list {
					if m, ok := item.(map[string]any); ok {
						updates = append(updates, m)
					}
				}
			}
		case "request_completion":
			status := stringField(ev.Data, "status")
			if status != "" && status != "completed" && status != "success" {
				return nil, &UpstreamError{Message: "native v5 compact " + status, Status: http.StatusBadGateway, AccountFault: false}
			}
			completed = true
		}
	}
	if !completed {
		return nil, &NativeUnavailable{Message: "native v5 compact ended before completion"}
	}
	return updates, nil
}

// V5Stop 调用 V5 stop 取消/结束上下文。
func V5Stop(ctx context.Context, client *http.Client, cfg *config.Config, ep Endpoints, token, userID string, device account.DeviceProfile, contextID, action string) bool {
	if contextID == "" || (action != "cancel" && action != "finish") {
		return false
	}
	body := map[string]any{"context_id": contextID, "action": action}
	data, status, _, err := v5PostJSON(ctx, client, cfg, ep, token, userID, device, body, V5StopPath, "application/json", true)
	if err != nil || status >= http.StatusBadRequest || data == nil {
		return false
	}
	code, ok := data["code"]
	if !ok || code == nil {
		return true
	}
	if n, ok := toInt(code); ok && n == 0 {
		return true
	}
	return false
}

// V5RaiseError 把 V5 error 事件转成错误。
func V5RaiseError(data map[string]any) error {
	code := codeString(data["code"])
	message := firstString(data, "message", "error")
	if message == "" {
		message = "native v5 error " + code
	}
	message = ErrorMessageWithCode(message, code)
	lower := strings.ToLower(message)
	if IsModelServiceUnavailable(code, message) {
		// 上游模型服务瞬时内部错误：不记账号故障，交给网关换号重试原生通道。
		return &UpstreamError{Message: message, Status: http.StatusServiceUnavailable, AccountFault: false, Code: code}
	}
	requestSide := code == "400" || code == "4001" || code == "4023"
	if !requestSide {
		for _, marker := range nonAccountErrorMarkers {
			if strings.Contains(lower, marker) {
				requestSide = true
				break
			}
		}
	}
	action := stringField(data, "recovery_action")
	if action == "rebuild_context" {
		log.Printf("[trae] native v5 rebuild_context: %s", message)
		return &NativeUnavailable{Message: message}
	}
	if action == "retry_request" {
		exhausted := code == "4008" || code == "1008" || strings.Contains(lower, "exceeded the quota") || strings.Contains(lower, "积分不足") || strings.Contains(lower, "额度不足")
		log.Printf("[trae] native v5 retry_request: %s", message)
		return &UpstreamError{Message: message, Status: http.StatusServiceUnavailable, AccountFault: exhausted, Code: code}
	}
	if IsContextLengthExceeded(code, message) || IsMessageTooLong(code, message) {
		// 上下文超长 / 单条消息过长是请求侧问题：直接以 400 返回，不冷却账号、不回退 V3/文本。
		return &UpstreamError{Message: message, Status: http.StatusBadRequest, AccountFault: false, Code: code}
	}
	if code == "5100010" || code == "5100013" || (strings.Contains(lower, "context") && (strings.Contains(lower, "unavailable") || strings.Contains(lower, "does not match"))) {
		log.Printf("[trae] native v5 context error: %s", message)
		return &NativeUnavailable{Message: message}
	}
	if requestSide {
		// 请求侧拒绝（参数/工具/上下文）只影响当次请求，不能污染账号+模型级缓存。
		log.Printf("[trae] native v5 request rejected: %s", message)
		return &NativeUnavailable{Message: message, Deterministic: nativeModelUnsupportedText(lower)}
	}
	if code == "9090" || code == "991210" {
		return &UpstreamError{Message: message, Status: http.StatusServiceUnavailable, AccountFault: false, Code: code}
	}
	return &UpstreamError{Message: message, Status: http.StatusBadGateway, AccountFault: ErrorIsAccountFault(code, message), Code: code}
}

func V5ErrorKind(err error) string {
	if err == nil {
		return ""
	}
	message := err.Error()
	lower := strings.ToLower(message)
	if strings.Contains(message, "5200000") || strings.Contains(lower, "context is busy") {
		return "busy"
	}
	if strings.Contains(message, "5100010") || strings.Contains(lower, "context is unavailable") || strings.Contains(lower, "rebuild_context") {
		return "rebuild"
	}
	if strings.Contains(message, "5900002") || strings.Contains(lower, "not confirmed") || strings.Contains(lower, "i/o timeout") {
		return "transient"
	}
	return ""
}

func v5AddUsage(total map[string]int, data map[string]any) {
	for _, key := range []string{"prompt_tokens", "completion_tokens", "total_tokens", "cache_creation_input_tokens", "cache_read_input_tokens", "reasoning_tokens"} {
		if n, ok := toInt(data[key]); ok {
			total[key] += n
		}
	}
}

func v5MergeRoundUsage(total, ctxUsage map[string]int, data map[string]any) {
	v5AddUsage(total, data)
	for _, key := range []string{"prompt_tokens", "completion_tokens", "total_tokens", "cache_creation_input_tokens", "cache_read_input_tokens", "reasoning_tokens"} {
		n, ok := toInt(data[key])
		if !ok {
			continue
		}
		switch key {
		case "prompt_tokens", "cache_creation_input_tokens", "cache_read_input_tokens":
			if n > ctxUsage[key] {
				ctxUsage[key] = n
			}
		default:
			ctxUsage[key] += n
		}
	}
}

func v5ReportedUsage(total, ctxUsage map[string]int) map[string]int {
	out := map[string]int{}
	for k, v := range ctxUsage {
		out[k] = v
	}
	if _, ok := out["prompt_tokens"]; ok {
		out["total_tokens"] = out["prompt_tokens"] + out["completion_tokens"]
	} else if _, ok := out["completion_tokens"]; ok {
		out["total_tokens"] = out["prompt_tokens"] + out["completion_tokens"]
	} else if v, ok := total["total_tokens"]; ok {
		out["total_tokens"] = v
	}
	return out
}

func randRead(b []byte) (int, error) {
	return rand.Read(b)
}

func hexString(b []byte) string {
	return hex.EncodeToString(b)
}
