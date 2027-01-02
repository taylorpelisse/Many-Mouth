package upstream

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/model"
	"github.com/many-mouth/many-mouth/internal/core/store"
)

// Agent v3 与 masticate 请求钉对齐官方客户端。
const (
	NativeCreatePath      = "/api/agent/v3/create_agent_task"
	NativeCommitPath      = "/api/agent/v3/commit_toolcall_result"
	NativeSyncHistoryPath = "/api/agent/v3/sync_history_state"
	UnsupportedToolResult = "This tool is not available in this session: the client provides no implementation for it. Do not call it again. Use only the tools offered by the client, or answer the user directly."
	MaxAutoRounds         = 2
	McpServer             = "local"
	ViewImageName         = "view_image"
	NativeMcpToolPrefix   = "mcp_local_"
)

var NativeExtraHeaders = map[string]string{
	"x-harness": "1", "x-agent-host-type": "0", "package-type": "stable_cn",
	"x-user-region": "CN", "x-lgw-req-sdk-type": "3", "x-lscbd-aid": "787976",
	"x-lscbd-platform": "windows", "x-ss-dp": "787976", "x-ahanet-timeout": "86400",
	"x-bridge-transport": "http",
	// x-helios / x-medusa 由 addTraeSDKBaseHeaders 按官方形态每次随机生成（占位；上游只校验存在不验签）。
}

var NativeExtraConfig = map[string]any{
	"disable_parallel_agent": false, "enable_todo_list": true, "enable_core_memory": false,
	"enable_init_command_user_config": false, "enable_chat_memory_user_config": false,
	"enable_cloud_memory_client_config": false, "disable_exit_plan_mode_tool": true,
	"hooks_configured": false, "enable_ask_user_question_tool_user_config": true,
}

// NativeAvailableToolList 默认写入 create_agent_task 的内置工具占位名单（10 个冷门工具名）。
// 上游风控只校验该清单非空且不少于 10 项（403 access_rejected [U002]），不查具体名字；
// 不塞 Shell/Read 等高频工具可避免模型绕过客户端声明工具去调上游内置实现。
// 自定义覆盖优先级：cfg.NativeAvailableTools（设置项） > env TRAE_MOUTH_NATIVE_AVAILABLE_TOOLS > 本默认值。
var NativeAvailableToolList = append([]string(nil), config.DefaultNativeAvailableToolList...)

// NativeAvailableToolNames 返回 V3 create 请求实际使用的 available_tool_list（设置项 > env > 默认）。
func NativeAvailableToolNames(cfg *config.Config) []string {
	custom := ""
	if cfg != nil {
		custom = cfg.NativeAvailableTools
	}
	return config.ResolveNativeAvailableTools(custom)
}

var reSafeName = regexp.MustCompile(`[^0-9A-Za-z_-]`)

// NativeUnavailable 表示原生通道整体不可用，可回退文本通道。
type NativeUnavailable struct {
	Message       string
	Deterministic bool
}

func (e *NativeUnavailable) Error() string { return e.Message }

// NativeTurn 是一次原生任务轮次状态。
type NativeTurn struct {
	ConversationID  string
	SessionID       string
	TaskID          string
	AgentRunID      string
	RequestSeq      int
	Pending         []map[string]any
	Completed       bool
	Protocol        string
	ContextID       string
	UserMessageID   string
	HistoryIDs      []string
	Histories       []map[string]any
	AutoResults     []map[string]any
	AfterCompaction bool
	// LocalCompressed 标记本轮全量重放走了网关侧「换号压缩」：用量事件据此标记 ContextCompacted。
	LocalCompressed        bool
	BilledPromptTokens     int
	ReportedPromptTokens   int
	BilledCachedTokens     int
	BilledCompletionTokens int
	RejectedToolNames      []string
}

func (t *NativeTurn) UsageID() string {
	if t.Protocol == "v5" && t.UserMessageID != "" {
		return t.UserMessageID
	}
	if t.SessionID != "" {
		return t.SessionID
	}
	return t.ConversationID
}

func decodeNativeMasterKey(raw string) ([]byte, bool) {
	return config.DecodeNativeMasterKey(raw)
}

// nativeMasterKey 解析顺序：设置项 cfg.NativeMasterKey > 环境变量覆盖 > boot-config mics_sj3gy > 硬编码默认值兜底。
func nativeMasterKey(cfgs ...*config.Config) []byte {
	var cfg *config.Config
	if len(cfgs) > 0 {
		cfg = cfgs[0]
	}
	if cfg != nil {
		if key, ok := decodeNativeMasterKey(cfg.NativeMasterKey); ok {
			return key
		}
	}
	if key, ok := decodeNativeMasterKey(os.Getenv("TRAE_MOUTH_NATIVE_MASTER_KEY")); ok {
		return key
	}
	if key, ok := decodeNativeMasterKey(config.TraeBootConfigValue(config.TraeBootConfigMasticateKey)); ok {
		return key
	}
	key, _ := hex.DecodeString(DefaultNativeMasterKeyHex)
	return key
}

func maskKey(master, pin []byte) []byte {
	buf := append([]byte{}, master...)
	for i := 0; i < 8 && i < len(pin) && i < len(buf); i++ {
		buf[i] ^= pin[i]
	}
	return buf
}

// NativeWireBytes 序列化为上游请求体字节（紧凑 JSON）。
func NativeWireBytes(body any) ([]byte, error) { return json.Marshal(body) }

// encryptNativeBodyReuse 在 plain 容量足够时原地加密，省去一份密文拷贝。
// 调用后 plain 内容会被覆盖，调用方不可再复用。可选传入 cfg 应用设置项里的主密钥。
func encryptNativeBodyReuse(plain, pin []byte, at int64, cfgs ...*config.Config) ([]byte, error) {
	var cfg *config.Config
	if len(cfgs) > 0 {
		cfg = cfgs[0]
	}
	return encryptNativeBody(plain, pin, at, true, cfg)
}

func encryptNativeBody(plain, pin []byte, at int64, reuse bool, cfg *config.Config) ([]byte, error) {
	var nonce [12]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	key := maskKey(nativeMasterKey(cfg), pin)
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	aad := []byte(strconv.FormatInt(at, 10))
	var dst []byte
	if reuse && cap(plain) >= len(plain)+gcm.Overhead() {
		dst = plain[:0]
	}
	sealed := gcm.Seal(dst, nonce[:], plain, aad)
	nonceEncoded := base64.StdEncoding.EncodedLen(len(nonce))
	out := make([]byte, nonceEncoded+base64.StdEncoding.EncodedLen(len(sealed)))
	base64.StdEncoding.Encode(out, nonce[:])
	base64.StdEncoding.Encode(out[nonceEncoded:], sealed)
	return out, nil
}

// refererForGateway 生成跟随当前 ModelGateway 的 Referer；未配置时回退默认网关域名。
func refererForGateway(gateway, path string) string {
	base := strings.TrimRight(strings.TrimSpace(gateway), "/")
	if base == "" {
		base = strings.TrimRight(DefaultModelGateway, "/")
	}
	return base + path
}

func isDefaultOrEmptyHost(value, defaultHost string) bool {
	v := strings.TrimRight(strings.TrimSpace(value), "/")
	return v == "" || v == strings.TrimRight(defaultHost, "/")
}

func nativeURLs(cfg *config.Config, path string) []string {
	var hosts []string
	add := func(h string) {
		h = strings.TrimRight(h, "/")
		if h == "" {
			return
		}
		for _, ex := range hosts {
			if ex == h {
				return
			}
		}
		hosts = append(hosts, h)
	}
	if cfg != nil {
		add(cfg.ModelGateway)
		add(cfg.UsageAPIHost)
	}
	if len(hosts) == 0 {
		add(DefaultModelGateway)
		add(DefaultUsageAPIHost)
	}
	// 保留旧域名回退：仅当配置仍使用默认逻辑域时追加，避免影响自定义/测试主机。
	if cfg == nil || (isDefaultOrEmptyHost(cfg.ModelGateway, DefaultModelGateway) && isDefaultOrEmptyHost(cfg.UsageAPIHost, DefaultUsageAPIHost)) {
		add(LegacyUsageAPIHost)
	}
	out := make([]string, 0, len(hosts))
	for _, h := range hosts {
		out = append(out, h+path)
	}
	return out
}

type nativeBridgeTransportKey struct{}

func normalizeBridgeTransport(value string) string {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "reqwest", "aha", "zmq", "grpc":
		return strings.ToLower(strings.TrimSpace(value))
	default:
		return ""
	}
}

func nativeBridgeTransport(ctx context.Context, fallback string) string {
	if ctx != nil {
		if v, ok := ctx.Value(nativeBridgeTransportKey{}).(string); ok {
			if normalized := normalizeBridgeTransport(v); normalized != "" {
				return normalized
			}
		}
	}
	if normalized := normalizeBridgeTransport(os.Getenv("TRAE_BRIDGE_TRANSPORT")); normalized != "" {
		return normalized
	}
	for _, name := range []string{"TRAE_FRONTIER", "TRAE_NATIVE_FRONTIER"} {
		switch strings.ToLower(strings.TrimSpace(os.Getenv(name))) {
		case "1", "true", "yes", "on":
			return "aha"
		}
	}
	if fallback == "" {
		fallback = "aha"
	}
	return fallback
}

// nativeV3TimeoutPath 返回该 V3 端点是否携带 x-ahanet-timeout。
// 动态观测（round3+round4）：llm_utils_chat/create_agent_task/commit_toolcall_result/workflow/start 带，
// query_history_state/sync_history_state 不带。
func nativeV3TimeoutPath(path string) bool {
	rest := strings.TrimPrefix(strings.TrimSuffix(path, "/"), "/api/agent/v3/")
	switch rest {
	case "llm_utils_chat", "create_agent_task", "commit_toolcall_result", "workflow/start":
		return true
	default:
		return false
	}
}

func nativeHeadersForPath(ctx context.Context, cfg *config.Config, ep Endpoints, token, userID string, device account.DeviceProfile, pin string, at int64, atMS int64, path string) map[string]string {
	isV5 := strings.HasPrefix(path, "/api/agent/v5/")
	merged := map[string]string{}
	for k, v := range IDEHeaders(ep, token, userID, device, "chat_v3", "", "solo_agent") {
		merged[strings.ToLower(k)] = v
	}
	for k, v := range NativeExtraHeaders {
		merged[strings.ToLower(k)] = v
	}
	ideVersion := cfg.TraeProfile().IDEVersion
	merged["x-app-version"] = firstNonEmpty(ideVersion, ep.IDEVersion, DefaultIDEVersion)
	if vc := ep.ChannelVersionCode("", "solo_agent"); vc != "" {
		merged["x-app-version-code"] = vc
		merged["x-ide-version-code"] = vc
	}
	merged["user-agent"] = config.TraeCloudUserAgent()
	merged["x-request-pin"] = pin
	merged["x-requested-at"] = strconv.FormatInt(at, 10)
	if atMS > 0 {
		merged["x-requested-at-ms"] = strconv.FormatInt(atMS, 10)
	}
	merged["x-bridge-transport"] = nativeBridgeTransport(ctx, "aha")
	// V3 / V5 统一走同一套原生请求头与鉴权（2026-12-30 对齐 V3 3.4.46 实测头）。
	delete(merged, "x-ide-function")
	delete(merged, "x-plugin-channel")
	delete(merged, "request-traffic-type")
	merged["accept"] = "*/*"
	merged["x-request-id"] = "req_" + randomUUID()
	trace := randomHex(16)
	span := randomHex(8)
	merged["x-custom-trace-id"] = trace
	merged["traceparent"] = fmt.Sprintf("00-%s-%s-01", trace, span)
	merged["x-flow-traceparent"] = fmt.Sprintf("04-%s-%s-01", trace, span)
	merged["referer"] = refererForGateway(ep.ModelGateway, path)
	merged["sec-fetch-dest"] = "empty"
	merged["sec-fetch-mode"] = "no-cors"
	merged["sec-fetch-site"] = "none"
	merged["x-tt-trace-id"] = nativeTTTraceID()
	merged["x-trae-exec-review-capability"] = config.TraeV3ExecReviewCapability()
	if isV5 || nativeV3TimeoutPath(path) {
		merged["x-ahanet-timeout"] = "86400"
	} else {
		delete(merged, "x-ahanet-timeout")
	}
	// V3 x-trae-request-id 仅 create_agent_task 与 commit_toolcall_result 发送；V5 流式由 nativeRequestOnceWithHeaders 写入。
	rest := strings.TrimSuffix(path, "/")
	if rest == NativeCreatePath || rest == NativeCommitPath {
		merged["x-trae-request-id"] = "req_" + randomHex(12)
	} else {
		delete(merged, "x-trae-request-id")
	}
	addOptional := func(name, value string) {
		name = strings.ToLower(strings.TrimSpace(name))
		value = strings.TrimSpace(value)
		if name != "" && value != "" {
			merged[name] = value
		}
	}
	addOptional("x-harness-window-type", os.Getenv("TRAE_HARNESS_WINDOW_TYPE"))
	addOptional("X-Web-Id", firstNonEmpty(device.WebID, os.Getenv("TRAE_WEB_ID")))
	addOptional("X-Agent-Debug-Mode", os.Getenv("TRAE_AGENT_DEBUG_MODE"))
	addOptional("X-User-Real-IP", os.Getenv("TRAE_USER_REAL_IP"))
	addOptional("X-Tunnel-ID", os.Getenv("TRAE_TUNNEL_ID"))
	addOptional("voice-conversation-id", os.Getenv("TRAE_VOICE_CONVERSATION_ID"))
	addOptional("X-Trae-Mobile-Commit-Id", os.Getenv("TRAE_MOBILE_COMMIT_ID"))
	return merged
}

// nativeTTTraceID 生成官方 TTNet 形态的 trace id（span 段为 trace 前 16 位 hex）。
func nativeTTTraceID() string {
	trace := randomHex(16)
	return "00-" + trace + "-" + trace[:16] + "-01"
}

// ToolPayload 把 OpenAI 工具定义转成 mcp_tool_list 项，返回 back_map。
func ToolPayload(tools []model.Tool, toolChoice *model.ToolChoice) ([]map[string]any, map[string]string) {
	forced := ""
	if toolChoice != nil && toolChoice.Mode == "function" {
		forced = toolChoice.Name
	}
	var entries []map[string]any
	back := map[string]string{}
	used := map[string]bool{}
	for _, tool := range tools {
		name := strings.TrimSpace(tool.Function.Name)
		if name == "" || (forced != "" && name != forced) {
			continue
		}
		safe := strings.Trim(reSafeName.ReplaceAllString(name, "_"), "_")
		if safe == "" {
			safe = "tool"
		}
		base := safe
		index := 2
		for used[safe] {
			safe = fmt.Sprintf("%s_%d", base, index)
			index++
		}
		used[safe] = true
		schema := "{\"type\":\"object\",\"properties\":{}}"
		if len(tool.Function.Parameters) > 0 {
			schema = string(tool.Function.Parameters)
		}
		entries = append(entries, map[string]any{
			"name": safe, "description": tool.Function.Description, "input_schema": schema,
		})
		back[NativeMcpToolPrefix+safe] = name
	}
	return entries, back
}

// NativeCreateBody 构造 create_agent_task 请求体，参考 native_agent.py build_create_body。
func NativeCreateBody(resolved *ResolvedModel, cfg *config.Config, device account.DeviceProfile, conversationID, prompt string, entries []map[string]any, effort string, imageIDs []string, sessionID string) map[string]any {
	ideVersion := cfg.TraeProfile().IDEVersion
	if sessionID == "" {
		sessionID = conversationID
	}
	messages := v5TextMessages(prompt)
	for _, imageID := range imageIDs {
		if imageID != "" {
			messages = append(messages, map[string]any{"type": "image", "image_id": imageID})
		}
	}
	queryText := prompt
	if utf8.RuneCountInString(prompt) > 16000 {
		queryText = prefixRunes(prompt, 200)
	}
	queryJSON := marshalCompactString([]map[string]any{{"type": "text", "data": map[string]any{"content": queryText}}})
	variablesJSON := marshalCompactString(map[string]any{"input": prompt})
	mcpTools := []map[string]any{}
	mcpNames := map[string]any{}
	if len(entries) > 0 {
		mcpTools = append(mcpTools, map[string]any{"server_name": McpServer, "description": "trae-mouth client tools", "tools": entries})
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, strValue(e["name"]))
		}
		mcpNames[McpServer] = names
	}
	isAuto := IsAutoResolved(resolved)
	configName := ""
	configSource := 1
	if resolved != nil {
		configName = resolved.ConfigName
		if configName == "" {
			configName = resolved.ModelName
		}
		if resolved.ConfigSource != 0 {
			configSource = resolved.ConfigSource
		}
	}
	modeType := 2
	if isAuto {
		// 官方 Auto 模式：mode_type=1、model_name/config_name 为空，且不带 reasoning_effort_level。
		configName = ""
		modeType = 1
	} else if effort == "" {
		effort = "medium"
	}
	windowType := "IDE"
	isSoloMode := false
	if resolved != nil {
		switch resolved.Channel {
		case "solo":
			windowType, isSoloMode = "SOLO", true
		case "agent":
			windowType, isSoloMode = "Agent", true
		}
	}
	body := map[string]any{
		"conversation_id": conversationID, "session_id": sessionID, "agent_type": "solo_agent",
		"model_name": configName, "config_name": configName, "reasoning_effort_level": effort,
		"user_input":          map[string]any{"id": sessionID, "messages": messages, "query": queryJSON},
		"available_tool_list": NativeAvailableToolNames(cfg), "extra": map[string]any{"auth_token": ""},
		"user_id": "", "device_id": "", "access_type": 0, "session_type": "side_chat",
		"permission_profile_id": "full_access", "ide_version": ideVersion,
		"config_source": configSource, "agent_version": "v3", "history_id_list": []any{},
		"message_origin": "trae-ide",
		"render_context": map[string]any{"variables": variablesJSON, "references": map[string]any{}, "reference": map[string]any{}},
		"mcp_tool_list":  mcpTools, "mcp_tool_name": mcpNames, "extra_config": NativeExtraConfig,
		"skill_list": []any{}, "skill_list_changed": false, "is_custom_model": false, "provider": "",
		"request_seq": 1, "mode_type": modeType, "custom_subagent_info": map[string]any{},
		"enable_decouple_model_extra_config": true, "history_message_limit": 1000,
		"function": "solo_agent", "raw_rules": []any{}, "mcp_folder_base_path": "",
		"client_context": map[string]any{}, "active_document": map[string]any{}, "is_solo_mode": isSoloMode,
		"connector_list": []any{}, "available_plugins": []any{}, "feishu_authorization_service_mode": "",
		"biz_context": map[string]any{"window_type": windowType}, "server_history_cache_limit": 1000,
	}
	if isAuto {
		delete(body, "reasoning_effort_level")
	}
	return body
}

// NativeBuildCommitBody 构造 commit_toolcall_result 请求体（2026-12-30 3.4.46 动态实测格式）。
type CommitOptions struct {
	ConversationID string
	TaskID         string
	WindowType     string
	Pending        []map[string]any
	Contents       map[string]string
	UserID         string
	DeviceID       string
	Failed         map[string]bool
	FailedMessages map[string]string
	Images         map[string][]map[string]any
}

func nativeCommitImages(imgs []map[string]any) []map[string]any {
	out := make([]map[string]any, 0, len(imgs))
	for _, im := range imgs {
		u := strValue(im["url"])
		if u == "" {
			continue
		}
		entry := map[string]any{"url": u, "detail": "auto"}
		if size, ok := im["size"].(map[string]any); ok && len(size) > 0 {
			entry["size"] = size
		}
		out = append(out, entry)
	}
	return out
}

func nativeCommitInt64(v any) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case int:
		return int64(n)
	case float64:
		return int64(n)
	default:
		return 0
	}
}

// nativeCommitFileActions 按官方实测生成 extra_context.file_actions（Write=create / Edit=edit / DeleteFile=delete）。
func nativeCommitFileActions(pending []map[string]any, failed map[string]bool) []map[string]any {
	var actions []map[string]any
	for _, item := range pending {
		if failed[strValue(item["id"])] {
			continue
		}
		name := strings.TrimPrefix(strValue(item["name"]), NativeMcpToolPrefix)
		actionType := ""
		switch {
		case strings.EqualFold(name, "Write"):
			actionType = "create"
		case strings.EqualFold(name, "Edit"):
			actionType = "edit"
		case strings.EqualFold(name, "DeleteFile"):
			actionType = "delete"
		default:
			continue
		}
		var args map[string]any
		if json.Unmarshal([]byte(strValue(item["arguments"])), &args) != nil || args == nil {
			continue
		}
		filePath := firstNonEmpty(strValue(args["file_path"]), strValue(args["path"]), strValue(args["filePath"]))
		if filePath == "" {
			continue
		}
		actions = append(actions, map[string]any{"file_path": filePath, "action_type": actionType})
	}
	return actions
}

func NativeBuildCommitBody(opts CommitOptions) map[string]any {
	windowType := opts.WindowType
	if windowType == "" {
		windowType = "IDE"
	}
	results := make([]map[string]any, 0, len(opts.Pending))
	nowMS := time.Now().UnixMilli()
	for _, item := range opts.Pending {
		callID := strValue(item["id"])
		isError := opts.Failed[callID]
		rawText := opts.Contents[callID]
		text, truncated := ClipToolResult(rawText, callID)
		startMS := nativeCommitInt64(item["start_time_ms"])
		if startMS <= 0 || startMS > nowMS {
			startMS = nowMS
		}
		durationMS := nowMS - startMS
		status := "success"
		if isError {
			status = "failed"
			text = ""
		}
		result := map[string]any{
			"toolcall_id":     callID,
			"toolcall_name":   strValue(item["name"]),
			"toolcall_resp":   text,
			"toolcall_status": status,
			"is_truncated":    truncated, "agent_run_id": strValue(item["agent_run_id"]),
			"plan_item_id": "pi_" + randomHex(12),
			"data": map[string]any{
				"toolcall_start_time_ms": startMS, "toolcall_duration_ms": durationMS,
				"pre_hook_start_time_ms": startMS, "post_hook_end_time_ms": nowMS,
				"duration_with_hooks_ms": durationMS,
			},
		}
		if isError {
			errMsg := strings.TrimSpace(opts.FailedMessages[callID])
			if errMsg == "" {
				errMsg = strings.TrimSpace(rawText)
			}
			if errMsg != "" {
				result["toolcall_error_message"] = cutUTF8Bytes(errMsg, 4000)
			}
		}
		if imgs := nativeCommitImages(opts.Images[callID]); len(imgs) > 0 {
			result["images"] = imgs
		}
		results = append(results, result)
	}
	body := map[string]any{
		"conversation_id": opts.ConversationID, "task_id": opts.TaskID, "toolcall_results": results,
		"user_id": opts.UserID, "device_id": opts.DeviceID, "access_type": 0,
		"permission_profile_id": "full_access", "request_seq": 1,
		"biz_context": map[string]any{"window_type": windowType},
	}
	if actions := nativeCommitFileActions(opts.Pending, opts.Failed); len(actions) > 0 {
		body["extra_context"] = map[string]any{"file_actions": actions}
	}
	return body
}

// nativeRequestIDs 记录最近一次 V5 请求的 x-trae-request-id，用于输出续写。
// 键是下游请求 ID（而非 context 指针），请求结束时由适配层删除，避免泄漏。
var nativeRequestIDs sync.Map

type nativeRequestIDKey struct{}

// WithNativeRequestID 把下游请求 ID 附到 context，供 V5 临时请求状态按请求隔离。
func WithNativeRequestID(ctx context.Context, requestID string) context.Context {
	requestID = strings.TrimSpace(requestID)
	if requestID == "" {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, nativeRequestIDKey{}, requestID)
}

func nativeRequestIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if v, ok := ctx.Value(nativeRequestIDKey{}).(string); ok {
		return v
	}
	return ""
}

func withNativeRequestScope(ctx context.Context) (context.Context, string) {
	if id := nativeRequestIDFromContext(ctx); id != "" {
		return ctx, id
	}
	id := "scope_" + randomHex(8)
	return WithNativeRequestID(ctx, id), id
}

// NativeLastRequestID 返回该请求最近一次 V5 请求 id。
func NativeLastRequestID(ctx context.Context) string {
	key := nativeRequestIDFromContext(ctx)
	if key == "" {
		return ""
	}
	if v, ok := nativeRequestIDs.Load(key); ok {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}

// NativeSSEEvent 是原生 SSE 事件。
type NativeSSEEvent struct {
	Event string
	Data  map[string]any
	ID    string
	Err   error
}

func iterNativeSSE(resp *http.Response) (*NativeSSEStream, error) {
	return &NativeSSEStream{resp: resp, reader: NewSSEReader(resp.Body)}, nil
}

type NativeSSEStream struct {
	resp        *http.Response
	reader      *SSEReader
	lastEventID string
}

func (s *NativeSSEStream) LastEventID() string {
	if s == nil {
		return ""
	}
	return s.lastEventID
}

func (s *NativeSSEStream) Next() (NativeSSEEvent, error) {
	for {
		ev, err := s.reader.Next()
		if err != nil {
			return NativeSSEEvent{}, err
		}
		if ev.ID != "" {
			s.lastEventID = ev.ID
		}
		payload := strings.TrimSpace(ev.Data)
		if payload == "" {
			continue
		}
		if payload == "[DONE]" {
			return NativeSSEEvent{Event: "done", Data: map[string]any{}, ID: ev.ID}, nil
		}
		var data map[string]any
		if json.Unmarshal([]byte(payload), &data) != nil || data == nil {
			continue
		}
		data = DecryptEncryptedEventFields(data)
		eventID := ev.ID
		if eventID == "" {
			eventID = firstString(data, "event_id")
		}
		if eventID != "" {
			s.lastEventID = eventID
		}
		name := ev.Name
		if name == "" {
			name = stringField(data, "event")
		}
		return NativeSSEEvent{Event: name, Data: data, ID: eventID}, nil
	}
}

func (s *NativeSSEStream) Close() error {
	if s.resp != nil && s.resp.Body != nil {
		return s.resp.Body.Close()
	}
	return nil
}

var streamPayloadEvents = map[string]bool{
	"output": true, "thought": true, "tool_call": true, "tool_call_start": true,
	"tool_call_delta": true, "tool_call_done": true, "text_delta": true, "reasoning_delta": true,
	"done": true, "task_completion": true, "chat_done": true, "turn_completion": true,
	"workflow_finish": true, "request_completion": true, "error": true, "content_security": true,
}

func isNativeRateLimitedEvent(ev NativeSSEEvent) bool {
	if ev.Event != "error" {
		return false
	}
	return codeString(ev.Data["code"]) == "4011"
}

func isNativeQueueEvent(ev NativeSSEEvent) bool {
	switch ev.Event {
	case "request_wait_in_queue", "queue_continue":
		return true
	}
	return false
}

var reNativeHTTPStatus = regexp.MustCompile(`^native HTTP (\d{3}):`)

// nativeRetryFailure 把重试请求失败时的 lastFailure 转成保留 HTTP 状态码的上游错误，
// 使 4011 重试后遇到 5xx 仍能触发账号冷却/failover。
func nativeRetryFailure(lastFailure string) error {
	if m := reNativeHTTPStatus.FindStringSubmatch(strings.TrimSpace(lastFailure)); len(m) == 2 {
		if status, err := strconv.Atoi(m[1]); err == nil && status >= http.StatusInternalServerError {
			return &UpstreamError{Message: lastFailure, Status: status, AccountFault: true}
		}
	}
	return &NativeUnavailable{Message: firstNonEmpty(lastFailure, "native endpoint not found")}
}

// nativeRateLimitRetryDelay 是 4011 突发限流后的重试等待时间（测试可替换）。
var nativeRateLimitRetryDelay = 8 * time.Second

// SetNativeRateLimitRetryDelay 调整 4011 重试等待时间并返回旧值，便于跨包测试恢复。
func SetNativeRateLimitRetryDelay(d time.Duration) time.Duration {
	old := nativeRateLimitRetryDelay
	if d > 0 {
		nativeRateLimitRetryDelay = d
	}
	return old
}

type nativeStreamHandle struct {
	mu     sync.Mutex
	stream *NativeSSEStream
	closed bool
}

func (h *nativeStreamHandle) set(stream *NativeSSEStream) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return false
	}
	h.stream = stream
	return true
}

func (h *nativeStreamHandle) clear(stream *NativeSSEStream) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stream == stream {
		h.stream = nil
	}
}

func (h *nativeStreamHandle) close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = true
	if h.stream != nil {
		_ = h.stream.Close()
		h.stream = nil
	}
}

func sendNativeEvent(ctx context.Context, ch chan<- NativeSSEEvent, ev NativeSSEEvent) bool {
	select {
	case ch <- ev:
		return true
	case <-ctx.Done():
		return false
	}
}

// nativeRequestOnce 发送一次原生请求并在多个候选 host 间回退。
// 返回 resp 时表示已拿到可读 SSE 的 2xx 响应；err 为确定性失败；
// routeMissing 表示首 host 路由缺失且未拿到响应。
// 注意：plain 会被原地加密消费，调用方如需重试必须重新序列化请求体。
func nativeRequestOnce(ctx context.Context, client *http.Client, cfg *config.Config, ep Endpoints, token, userID string, device account.DeviceProfile, plain []byte, path string) (*http.Response, string, bool, error) {
	return nativeRequestOnceWithHeaders(ctx, client, cfg, ep, token, userID, device, plain, path, nil)
}

func nativeRequestOnceWithHeaders(ctx context.Context, client *http.Client, cfg *config.Config, ep Endpoints, token, userID string, device account.DeviceProfile, plain []byte, path string, extraHeaders map[string]string) (*http.Response, string, bool, error) {
	now := time.Now()
	at := now.Unix()
	atMS := at*1000 + int64(now.Nanosecond()/1e6)
	pinBytes := make([]byte, 8)
	_, _ = rand.Read(pinBytes)
	pin := hex.EncodeToString(pinBytes)
	isV5 := strings.HasPrefix(path, "/api/agent/v5/")
	wirePlain := plain
	compressed := false
	if isV5 {
		wirePlain, compressed = compressV5Body(plain)
	}
	encrypted, err := encryptNativeBodyReuse(wirePlain, pinBytes, at, cfg)
	if err != nil {
		return nil, "", false, err
	}
	headers := nativeHeadersForPath(ctx, cfg, ep, token, userID, device, pin, at, atMS, path)
	if isV5 {
		// x-trae-request-id 对齐 V3 的 req_+24hex 形态，并记录供 output_length 续写 source_request_id 使用。
		reqID := "req_" + randomHex(12)
		headers["x-trae-request-id"] = reqID
		if compressed {
			headers[v5BodyEncodingHeader] = "zstd"
		}
		if key := nativeRequestIDFromContext(ctx); key != "" {
			nativeRequestIDs.Store(key, reqID)
		}
	}
	for k, v := range extraHeaders {
		k = strings.ToLower(strings.TrimSpace(k))
		v = strings.TrimSpace(v)
		if k != "" && v != "" {
			headers[k] = v
		}
	}
	urls := nativeURLs(cfg, path)
	var lastFailure string
	routeMissing := false
	for index, url := range urls {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(encrypted))
		if err != nil {
			lastFailure = err.Error()
			continue
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		candidate, err := client.Do(req)
		if err != nil {
			lastFailure = "native request failed: " + err.Error()
			continue
		}
		// 上游不接受 zstd 编码时回退未压缩请求一次，避免新编码影响原有可用性。
		if candidate.StatusCode == http.StatusBadRequest && compressed {
			if retryEnc, encErr := encryptNativeBodyReuse(plain, pinBytes, at, cfg); encErr == nil {
				if retryReq, rerr := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(retryEnc)); rerr == nil {
					for k, v := range headers {
						if k == v5BodyEncodingHeader {
							continue
						}
						retryReq.Header.Set(k, v)
					}
					if retryResp, derr := client.Do(retryReq); derr == nil {
						_ = candidate.Body.Close()
						candidate = retryResp
					}
				}
			}
		}
		if candidate.StatusCode < http.StatusBadRequest {
			return candidate, lastFailure, routeMissing, nil
		}
		status := candidate.StatusCode
		detailBytes, _ := io.ReadAll(io.LimitReader(candidate.Body, 400))
		candidate.Body.Close()
		detail := string(detailBytes)
		if index == 0 && (status == http.StatusNotFound || status == http.StatusMethodNotAllowed || status == http.StatusGone || status == http.StatusNotImplemented) {
			routeMissing = true
			lastFailure = fmt.Sprintf("native HTTP %d: %s", status, detail)
			continue
		}
		if status == http.StatusUnauthorized || status == http.StatusForbidden || status == http.StatusTooManyRequests {
			return nil, lastFailure, routeMissing, nativeHTTPStatusError(status, detail)
		}
		if status == http.StatusNotFound || status == http.StatusMethodNotAllowed || status == http.StatusGone || status == http.StatusNotImplemented {
			return nil, lastFailure, routeMissing, &NativeUnavailable{Message: detail, Deterministic: true}
		}
		if status >= http.StatusInternalServerError {
			lastFailure = fmt.Sprintf("native HTTP %d: %s", status, detail)
			break
		}
		// 400 等请求侧错误只回退当前请求，不能标记为账号+模型级原生不可用，
		// 否则一次参数/请求错误会让该账号该模型后续对话被误判为原生不可用。
		return nil, lastFailure, routeMissing, &NativeUnavailable{
			Message:       detail,
			Deterministic: status == http.StatusBadRequest && nativeModelUnsupportedText(strings.ToLower(detail)),
		}
	}
	return nil, lastFailure, routeMissing, nil
}

// NativeStream 发送原生请求并逐事件产出，参考 native_agent.py stream_native。
// HTTP 建连与状态码错误保持同步返回；SSE 预读、4011 限流重试与后续读取放入返回 channel 的 goroutine，
// 避免上游先发元数据后卡住时阻塞 OpenChat。
func NativeStream(ctx context.Context, client *http.Client, cfg *config.Config, ep Endpoints, token, userID string, device account.DeviceProfile, body any, path string, retries int) (<-chan NativeSSEEvent, func(), error) {
	if client == nil {
		client = newHTTPClientForConfig(cfg)
	}
	if retries < 0 {
		retries = 0
	}
	var resp *http.Response
	attempt := 0
	for ; attempt <= retries; attempt++ {
		// plain 每次尝试都会被原地加密消费，重试前重新序列化。
		plain, werr := NativeWireBytes(body)
		if werr != nil {
			return nil, nil, werr
		}
		var lastFailure string
		var routeMissing bool
		resp, lastFailure, routeMissing, werr = nativeRequestOnce(ctx, client, cfg, ep, token, userID, device, plain, path)
		if werr != nil {
			return nil, nil, werr
		}
		if resp != nil {
			break
		}
		if routeMissing {
			return nil, nil, &NativeUnavailable{Message: lastFailure, Deterministic: true}
		}
		if attempt >= retries {
			return nil, nil, &NativeUnavailable{Message: firstNonEmpty(lastFailure, "native endpoint not found")}
		}
		delay := time.Duration(500<<uint(attempt)) * time.Millisecond
		if delay > 4*time.Second {
			delay = 4 * time.Second
		}
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-time.After(delay):
		}
	}
	if resp == nil {
		return nil, nil, &NativeUnavailable{Message: "native endpoint not found"}
	}
	runCtx, cancelRun := context.WithCancel(ctx)
	var handle nativeStreamHandle
	closeFn := func() {
		cancelRun()
		handle.close()
	}
	// 4011 突发限流重试独立于普通 HTTP retries 预算：
	// 即使调用方为续接/提交传入 retries=0，也允许在 runCtx 未取消时最多重试一次。
	const maxRateRetries = 1
	ch := make(chan NativeSSEEvent, 32)
	go func() {
		defer close(ch)
		currentResp := resp
		rateRetries := 0
		lastEventID := ""
		reconnectAttempts := 0
		reconnect := func() bool {
			if runCtx.Err() != nil || lastEventID == "" || reconnectAttempts >= retries {
				return false
			}
			reconnectAttempts++
			delay := time.Duration(500<<uint(reconnectAttempts-1)) * time.Millisecond
			if delay > 4*time.Second {
				delay = 4 * time.Second
			}
			select {
			case <-runCtx.Done():
				return false
			case <-time.After(delay):
			}
			extra := map[string]string{"Last-Event-ID": lastEventID}
			httpAttempt := 0
			for {
				retryPlain, werr := NativeWireBytes(body)
				if werr != nil {
					return false
				}
				nextResp, _, routeMissing, reqErr := nativeRequestOnceWithHeaders(runCtx, client, cfg, ep, token, userID, device, retryPlain, path, extra)
				if reqErr != nil || routeMissing {
					return false
				}
				if nextResp != nil {
					currentResp = nextResp
					return true
				}
				if httpAttempt >= retries {
					return false
				}
				delay := time.Duration(500<<uint(httpAttempt)) * time.Millisecond
				if delay > 4*time.Second {
					delay = 4 * time.Second
				}
				select {
				case <-runCtx.Done():
					return false
				case <-time.After(delay):
				}
				httpAttempt++
			}
		}
		for {
			stream, err := iterNativeSSE(currentResp)
			if err != nil {
				_ = currentResp.Body.Close()
				if runCtx.Err() == nil {
					sendNativeEvent(runCtx, ch, NativeSSEEvent{Err: err})
				}
				return
			}
			if !handle.set(stream) {
				_ = stream.Close()
				return
			}
			// 预读前几个事件：识别 4011 突发限流，最多等 8 秒重试一次。
			// 排队事件遇到即立即下发（先冲刷已读事件以保持顺序），避免上游静默时卡住预读。
			buffered := make([]NativeSSEEvent, 0, 3)
			flushBuffered := func() bool {
				for _, ev := range buffered {
					if !sendNativeEvent(runCtx, ch, ev) {
						return false
					}
				}
				buffered = buffered[:0]
				return true
			}
			rateLimited := false
			var readErr error
			eof := false
			for i := 0; i < 3; i++ {
				ev, rerr := stream.Next()
				lastEventID = firstNonEmpty(stream.LastEventID(), lastEventID)
				if rerr != nil {
					if errors.Is(rerr, io.EOF) {
						eof = true
					} else {
						readErr = rerr
					}
					break
				}
				if runCtx.Err() != nil {
					return
				}
				if isNativeRateLimitedEvent(ev) {
					buffered = append(buffered, ev)
					rateLimited = true
					break
				}
				if isNativeQueueEvent(ev) {
					if !flushBuffered() {
						return
					}
					if !sendNativeEvent(runCtx, ch, ev) {
						return
					}
					continue
				}
				buffered = append(buffered, ev)
				if streamPayloadEvents[ev.Event] {
					break
				}
			}
			if rateLimited && rateRetries < maxRateRetries {
				rateRetries++
				_ = stream.Close()
				handle.clear(stream)
				select {
				case <-runCtx.Done():
					return
				case <-time.After(nativeRateLimitRetryDelay):
				}
				httpAttempt := 0
				var nextResp *http.Response
				for {
					// 4011 重试同样需要重新序列化：上一次的 plain 已被原地加密消费。
					retryPlain, werr := NativeWireBytes(body)
					if werr != nil {
						if runCtx.Err() == nil {
							sendNativeEvent(runCtx, ch, NativeSSEEvent{Err: werr})
						}
						return
					}
					var lastFailure string
					var routeMissing bool
					var reqErr error
					retryHeaders := map[string]string{}
					if lastEventID != "" {
						retryHeaders["Last-Event-ID"] = lastEventID
					}
					nextResp, lastFailure, routeMissing, reqErr = nativeRequestOnceWithHeaders(runCtx, client, cfg, ep, token, userID, device, retryPlain, path, retryHeaders)
					if reqErr != nil {
						if runCtx.Err() == nil {
							sendNativeEvent(runCtx, ch, NativeSSEEvent{Err: reqErr})
						}
						return
					}
					if nextResp != nil {
						break
					}
					if routeMissing {
						if runCtx.Err() == nil {
							sendNativeEvent(runCtx, ch, NativeSSEEvent{Err: &NativeUnavailable{Message: lastFailure, Deterministic: true}})
						}
						return
					}
					if httpAttempt >= retries {
						if runCtx.Err() == nil {
							sendNativeEvent(runCtx, ch, NativeSSEEvent{Err: nativeRetryFailure(lastFailure)})
						}
						return
					}
					delay := time.Duration(500<<uint(httpAttempt)) * time.Millisecond
					if delay > 4*time.Second {
						delay = 4 * time.Second
					}
					select {
					case <-runCtx.Done():
						return
					case <-time.After(delay):
					}
					httpAttempt++
				}
				currentResp = nextResp
				continue
			}
			if !flushBuffered() {
				return
			}
			if readErr != nil {
				_ = stream.Close()
				handle.clear(stream)
				if reconnect() {
					continue
				}
				if runCtx.Err() == nil {
					sendNativeEvent(runCtx, ch, NativeSSEEvent{Err: readErr})
				}
				return
			}
			if eof {
				return
			}
			for {
				ev, rerr := stream.Next()
				if rerr != nil {
					lastEventID = firstNonEmpty(stream.LastEventID(), lastEventID)
					_ = stream.Close()
					handle.clear(stream)
					if !errors.Is(rerr, io.EOF) && runCtx.Err() == nil && reconnect() {
						break
					}
					if !errors.Is(rerr, io.EOF) && runCtx.Err() == nil {
						sendNativeEvent(runCtx, ch, NativeSSEEvent{Err: rerr})
					}
					return
				}
				if ev.ID != "" {
					lastEventID = ev.ID
				}
				if !sendNativeEvent(runCtx, ch, ev) {
					return
				}
			}
		}
	}()
	return ch, closeFn, nil
}

// NativeErrorAccountFault 判断上游错误是否属于账号故障。
// 400/4001/413 是请求侧错误，4011 是设备级限流，4023/1005 是模型级不可用，
// 5200000/5900002 是可重试的瞬时错误，都不按账号故障处理。
var nonAccountErrorCodes = map[string]bool{
	"400": true, "4001": true, "4023": true, "413": true,
	"1005": true, "3003": true, "9102": true, "400006": true, "400007": true,
	"400008": true, "995000": true, "4031": true, "9090": true, "991210": true,
	"4026": true, "4011": true, "5200000": true, "5900002": true, "4044": true,
	"history_missing": true,
}

var nonAccountErrorMarkers = []string{
	"invalid tool call", "param is invalid", "invalid parameter", "invalidparameter",
	"model is unknown", "config item is empty", "failed to select model", "model service is unavailable",
	"context length", "context_length_exceeded", "文字太长",
	"conflicts with source", "duplicates a result",
}

func ErrorMessageWithCode(message, code string) string {
	text := strings.TrimSpace(message)
	code = strings.TrimSpace(code)
	if code == "" {
		return text
	}
	if strings.Contains(text, code) {
		return text
	}
	if text == "" {
		return "code=" + code
	}
	return text + " (code " + code + ")"
}

// IsContextLengthExceeded 判断上游错误是否为上下文超长（请求侧问题，不是账号故障）。
func IsContextLengthExceeded(code, message string) bool {
	switch strings.TrimSpace(code) {
	case "4026", "context_length_exceeded":
		return true
	}
	lower := strings.ToLower(message)
	return strings.Contains(lower, "context length") || strings.Contains(lower, "context_length_exceeded")
}

// IsMessageTooLong 判断上游错误是否为单条消息文字过长（请求侧问题，不是账号故障）。
func IsMessageTooLong(code, message string) bool {
	if strings.TrimSpace(code) == "4044" {
		return true
	}
	return strings.Contains(message, "文字太长")
}

// IsModelServiceUnavailable 判断上游模型服务临时不可用（code 3003 / model service is unavailable）。
// 这类错误属于上游服务端瞬时故障，可换号重试，不能当作模型级原生不可用缓存。
func IsModelServiceUnavailable(code, message string) bool {
	if strings.TrimSpace(code) == "3003" {
		return true
	}
	return strings.Contains(strings.ToLower(message), "model service is unavailable")
}

// nativeModelUnsupportedText 判断错误文本是否明确表示模型/配置不可用，
// 只有这类错误才值得缓存为账号+模型级原生不可用。
func nativeModelUnsupportedText(lower string) bool {
	for _, marker := range []string{
		"model is unknown", "config item is empty", "failed to select model",
		"model not supported", "unsupported model",
		"model is not supported", "model does not exist", "model unavailable",
	} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return false
}

func ErrorIsAccountFault(code, message string) bool {
	code = strings.TrimSpace(code)
	if nonAccountErrorCodes[code] {
		return false
	}
	lower := strings.ToLower(message)
	for _, marker := range nonAccountErrorMarkers {
		if strings.Contains(lower, marker) {
			return false
		}
	}
	return true
}

// NativeClientCall 把原生工具名还原成客户端声明的工具。
var mcpRunnerNames = map[string]bool{"run_mcp": true, "mcp_run": true, "use_mcp_tool": true, "call_mcp_tool": true}

// 上游内置子代理工具名，需要映射回客户端自己声明的子代理工具。
var builtinSubagentCalls = map[string]bool{"Task": true, "run_agent": true, "spawn_agent": true}

var subagentToolNames = map[string]bool{
	"agent": true, "task": true, "run_agent": true, "spawn_agent": true,
	"delegate_task": true, "subagent": true, "sub_task": true,
}

var subagentParamNames = map[string]bool{"subagent_type": true, "agent_type": true}

var asyncSubagentFields = map[string]bool{"run_in_background": true, "is_async": true}

// SubagentTarget 是下游声明里最像子代理的那个工具。
type SubagentTarget struct {
	Name   string
	Params map[string]bool
}

// SubagentTargetFor 挑出客户端声明的子代理工具；没有返回 nil。
func SubagentTargetFor(tools []model.Tool, backMap map[string]string) *SubagentTarget {
	declared := map[string]bool{}
	for _, name := range backMap {
		declared[name] = true
	}
	var best *SubagentTarget
	bestScore := 0
	for _, tool := range tools {
		name := strings.TrimSpace(tool.Function.Name)
		if name == "" || !declared[name] {
			continue
		}
		params := map[string]bool{}
		if len(tool.Function.Parameters) > 0 {
			var schema map[string]any
			if json.Unmarshal(tool.Function.Parameters, &schema) == nil {
				if props, ok := schema["properties"].(map[string]any); ok {
					for key := range props {
						params[key] = true
					}
				}
			}
		}
		lowered := strings.ToLower(name)
		score := 0
		if lowered == "agent" || lowered == "task" {
			score = 2
		} else if subagentToolNames[lowered] {
			score = 1
		} else {
			for param := range params {
				if subagentParamNames[param] {
					score = 1
					break
				}
			}
		}
		if score == 0 {
			continue
		}
		if best == nil || score > bestScore {
			best = &SubagentTarget{Name: name, Params: params}
			bestScore = score
		}
	}
	return best
}

func mergePatchFields(state map[string]any, fragment string) map[string]any {
	var patch map[string]any
	if json.Unmarshal([]byte(fragment), &patch) != nil || patch == nil {
		return state
	}
	for key, value := range patch {
		current, exists := state[key]
		if !exists {
			state[key] = value
			continue
		}
		if curStr, ok := current.(string); ok {
			if valStr, ok := value.(string); ok {
				if strings.HasPrefix(valStr, curStr) {
					state[key] = valStr
				} else if !strings.HasPrefix(curStr, valStr) {
					state[key] = curStr + valStr
				}
				continue
			}
		}
		state[key] = value
	}
	return state
}

func subagentArguments(patch map[string]any, target *SubagentTarget) string {
	mapped := map[string]any{}
	for key, value := range patch {
		name := key
		if asyncSubagentFields[name] {
			continue
		}
		if name == "query" && (target.Params["prompt"] || len(target.Params) == 0) {
			name = "prompt"
		}
		if len(target.Params) > 0 && !target.Params[name] {
			continue
		}
		if s, ok := value.(string); ok && strings.TrimSpace(s) == "" {
			continue
		}
		mapped[name] = value
	}
	raw, _ := json.Marshal(mapped)
	return string(raw)
}

func isClientTool(name string, backMap map[string]string, subagent *SubagentTarget) bool {
	if subagent != nil && builtinSubagentCalls[name] {
		return true
	}
	clientName, _ := NativeClientCall(name, "{}", backMap)
	if _, ok := backMap[clientName]; ok {
		return true
	}
	for _, v := range backMap {
		if v == clientName {
			return true
		}
	}
	return false
}

// NativeIsClientTool 判断上游工具名背后是否有客户端实现。
func NativeIsClientTool(name, arguments string, backMap map[string]string, subagent *SubagentTarget) bool {
	if subagent != nil && builtinSubagentCalls[name] {
		return true
	}
	clientName, _ := NativeClientCall(name, arguments, backMap)
	if _, ok := backMap[clientName]; ok {
		return true
	}
	for _, v := range backMap {
		if v == clientName {
			return true
		}
	}
	return false
}

func NativeClientCall(name, arguments string, backMap map[string]string) (string, string) {
	if arguments == "" {
		arguments = "{}"
	}
	if mcpRunnerNames[name] {
		var payload map[string]any
		if json.Unmarshal([]byte(arguments), &payload) == nil && payload != nil {
			inner := stringField(payload, "tool_name")
			rawTool := strings.TrimSpace(inner)
			inner = strings.TrimPrefix(rawTool, NativeMcpToolPrefix)
			server := stringField(payload, "server_name")
			if inner != "" && (server == "" || server == McpServer) {
				// 先按原始 tool_name 精确查（兼容工具名本身带 mcp_local_ 前缀），再剥一层前缀查，避免 mcp_local_Read 串到 Read。
				mapped := backMap[NativeMcpToolPrefix+rawTool]
				if mapped == "" {
					mapped = backMap[rawTool]
				}
				if mapped == "" {
					mapped = backMap[NativeMcpToolPrefix+inner]
				}
				if mapped == "" {
					mapped = backMap[inner]
				}
				if mapped == "" {
					mapped = inner
				}
				innerArgs := payload["args"]
				if _, ok := innerArgs.(map[string]any); !ok {
					if _, ok := innerArgs.([]any); !ok {
						innerArgs = map[string]any{}
					}
				}
				raw, _ := json.Marshal(innerArgs)
				return mapped, string(raw)
			}
		}
	}
	if strings.HasPrefix(name, NativeMcpToolPrefix) {
		stripped := strings.TrimPrefix(name, NativeMcpToolPrefix)
		if mapped, ok := backMap[NativeMcpToolPrefix+name]; ok {
			return mapped, arguments
		}
		if mapped, ok := backMap[name]; ok {
			return mapped, arguments
		}
		if mapped, ok := backMap[stripped]; ok {
			return mapped, arguments
		}
		return stripped, arguments
	}
	if mapped, ok := backMap[name]; ok {
		return mapped, arguments
	}
	return name, arguments
}

// NativeAdapt 把原生事件适配成翻译层认得的形状，参考 native_agent.py adapt。
type NativeAdaptOptions struct {
	EarlyHeader bool
	Subagent    *SubagentTarget
}

// nativeHTTPStatusError 构造 HTTP 4xx 原生错误：解析响应体业务码，4011 即使走 HTTP 403 也归为设备限流（429、不记账号故障），
// 避免上游风控拒绝（access_rejected [U002]）被误判成 token 失效导致账号进入 relogin_required。
func nativeHTTPStatusError(status int, detail string) *UpstreamError {
	code := ""
	message := ""
	var parsed map[string]any
	if json.Unmarshal([]byte(strings.TrimSpace(detail)), &parsed) == nil && parsed != nil {
		code = codeString(parsed["code"])
		message = firstString(parsed, "message", "error")
	}
	if message == "" {
		message = detail
	}
	message = ErrorMessageWithCode(message, code)
	if code == "4011" {
		return &UpstreamError{Message: message, Status: http.StatusTooManyRequests, AccountFault: false, Code: code}
	}
	return &UpstreamError{Message: message, Status: status, AccountFault: true, Code: code}
}

// nativeStreamErrorData 保留原生流错误类型语义：UpstreamError 传递 status/code/account_fault，
// NativeUnavailable 转为 native_fallback/deterministic（流中已产出载荷时按普通中断处理）。
func nativeStreamErrorData(err error, emittedPayload bool) map[string]any {
	if err == nil {
		return map[string]any{"code": "", "message": "native stream interrupted", "account_fault": false}
	}
	var ue *UpstreamError
	if errors.As(err, &ue) {
		message := ue.Message
		if message == "" {
			message = err.Error()
		}
		if IsContextLengthExceeded(ue.Code, message) || IsMessageTooLong(ue.Code, message) {
			return map[string]any{"code": ue.Code, "message": message, "account_fault": false, "status": http.StatusBadRequest}
		}
		data := map[string]any{"code": ue.Code, "message": message, "account_fault": ue.AccountFault}
		if ue.Status > 0 {
			data["status"] = ue.Status
		}
		return data
	}
	var na *NativeUnavailable
	if errors.As(err, &na) {
		if emittedPayload {
			return map[string]any{"code": "", "message": "native stream interrupted: " + na.Message, "account_fault": false}
		}
		return map[string]any{"code": "", "message": na.Message, "fallback": true, "deterministic": na.Deterministic}
	}
	return map[string]any{"code": "", "message": err.Error(), "account_fault": false}
}

// nativeHistoryObject 返回 history 事件里携带 history_id/agent_type 的对象（加密时先解密，不改原事件）。
func nativeHistoryObject(data map[string]any) map[string]any {
	if data == nil {
		return nil
	}
	holder := data
	if hd, ok := data["history_data"].(map[string]any); ok && hd != nil {
		holder = hd
	}
	if IsEncryptedHistory(holder) {
		if plain, err := DecryptEncryptedHistory(holder); err == nil && plain != nil {
			return plain
		}
	}
	return holder
}

// nativeEventFromSubagent 判断 SSE 事件是否来自子代理而非根代理 solo_agent。
// 抓包实测：子代理 tool_call/thought/turn_completion 的 parent_agent_run_id 非空且 agent_type 非 solo_agent；
// 子代理 history 的 parent_agent_run_id 可能为空、agent_id 为空，但 agent_type 为子代理类型（如 search_agent）。
func nativeEventFromSubagent(data map[string]any, rootRunID string) bool {
	if data == nil {
		return false
	}
	switch p := data["parent_agent_run_id"].(type) {
	case string:
		if strings.TrimSpace(p) != "" {
			return true
		}
	case []any:
		if len(p) > 0 {
			return true
		}
	case []string:
		if len(p) > 0 {
			return true
		}
	}
	if at := strValue(data["agent_type"]); at != "" && at != "solo_agent" {
		return true
	}
	if aid := strValue(data["agent_id"]); aid != "" && aid != "solo_agent" {
		return true
	}
	if rootRunID != "" {
		if runID := strValue(data["agent_run_id"]); runID != "" && runID != rootRunID {
			// 仅对不带 agent_id/agent_type 的事件按 run id 兜底，避免内部新根 run 被误杀。
			if strValue(data["agent_type"]) == "" && strValue(data["agent_id"]) == "" {
				return true
			}
		}
	}
	return false
}

// nativeStateRequest 发送 history 状态握手请求（与原生请求同一套请求头与 masticate 加密，响应为明文 JSON）。
func nativeStateRequest(ctx context.Context, client *http.Client, cfg *config.Config, ep Endpoints, token, userID string, device account.DeviceProfile, body map[string]any, path string) (map[string]any, error) {
	plain, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	if client == nil {
		client = newHTTPClientForConfig(cfg)
	}
	resp, lastFailure, _, err := nativeRequestOnce(ctx, client, cfg, ep, token, userID, device, plain, path)
	if err != nil {
		return nil, err
	}
	if resp == nil {
		return nil, &NativeUnavailable{Message: firstNonEmpty(lastFailure, "native state endpoint not found")}
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	var parsed map[string]any
	if err := json.Unmarshal(data, &parsed); err != nil {
		return nil, fmt.Errorf("native state response decode: %w", err)
	}
	if code := codeString(parsed["code"]); code != "" && code != "0" {
		return nil, fmt.Errorf("native state %s code=%s message=%s", path, code, strValue(parsed["message"]))
	}
	return parsed, nil
}

// NativeSyncHistoryState 向服务端确认已收到的本轮新增 history_id。
func NativeSyncHistoryState(ctx context.Context, client *http.Client, cfg *config.Config, ep Endpoints, token, userID string, device account.DeviceProfile, received []string) error {
	if len(received) == 0 {
		return nil
	}
	_, err := nativeStateRequest(ctx, client, cfg, ep, token, userID, device, map[string]any{
		"received": received, "deleted": []any{}, "missing": []any{},
	}, NativeSyncHistoryPath)
	return err
}

// NativeHistoryID 从 V3 history 事件 data 中取 history_id。
// 明文形态在 history_data.history_id；加密形态需先解密 history_data（只读，不回写事件）。
func NativeHistoryID(data map[string]any) string {
	if data == nil {
		return ""
	}
	holder := data
	if hd, ok := data["history_data"].(map[string]any); ok && hd != nil {
		holder = hd
	}
	if id := strValue(holder["history_id"]); id != "" {
		return id
	}
	if !IsEncryptedHistory(holder) {
		return ""
	}
	plain, err := DecryptEncryptedHistory(holder)
	if err != nil || plain == nil {
		return ""
	}
	return strValue(plain["history_id"])
}

func NativeAdapt(ctx context.Context, events <-chan NativeSSEEvent, turn *NativeTurn, backMap map[string]string, opts NativeAdaptOptions) <-chan map[string]any {
	out := make(chan map[string]any, 16)
	go func() {
		defer close(out)
		calls := map[string]map[string]any{}
		var order []string
		started := map[string]bool{}
		compactedThisTurn := false
		prevTurnPrompt := 0
		peakPrompt := 0
		prevChecked := false
		if turn.ConversationID != "" {
			prevTurnPrompt = v5PromptTrackLoad("v3:" + turn.ConversationID)
		}
		flush := func() []map[string]any {
			var res []map[string]any
			for _, id := range order {
				item := calls[id]
				name := strValue(item["name"])
				if name == "" {
					continue
				}
				var clientName, clientArgs string
				if patch, ok := item["patch"].(map[string]any); ok && opts.Subagent != nil {
					clientName = opts.Subagent.Name
					clientArgs = subagentArguments(patch, opts.Subagent)
				} else {
					clientName, clientArgs = NativeClientCall(name, strValue(item["arguments"]), backMap)
				}
				res = append(res, map[string]any{"event": "tool_call", "data": map[string]any{
					"tool_calls": []map[string]any{{"id": id, "function": map[string]any{"name": clientName, "arguments": clientArgs}}},
				}})
			}
			pending := make([]map[string]any, 0, len(calls))
			for _, id := range order {
				if strValue(calls[id]["name"]) == "" {
					continue
				}
				pending = append(pending, calls[id])
			}
			turn.Pending = pending
			return res
		}
		removeCalls := func(ids []string) {
			drop := map[string]bool{}
			for _, id := range ids {
				if id != "" {
					drop[id] = true
					delete(calls, id)
					delete(started, id)
				}
			}
			if len(drop) == 0 {
				return
			}
			keptOrder := make([]string, 0, len(order))
			pending := make([]map[string]any, 0, len(order))
			for _, id := range order {
				if drop[id] {
					continue
				}
				keptOrder = append(keptOrder, id)
				if strValue(calls[id]["name"]) != "" {
					pending = append(pending, calls[id])
				}
			}
			order = keptOrder
			turn.Pending = pending
		}
		emittedPayload := false
		send := func(ev map[string]any) bool {
			select {
			case out <- ev:
				switch ev["event"] {
				case "text_delta", "reasoning_delta", "output", "tool_call", "tool_call_start":
					emittedPayload = true
				}
				return true
			case <-ctx.Done():
				return false
			}
		}
		for {
			select {
			case <-ctx.Done():
				return
			case ev, ok := <-events:
				if !ok {
					for _, call := range flush() {
						send(call)
					}
					return
				}
				if ev.Err != nil {
					send(map[string]any{"event": "error", "data": nativeStreamErrorData(ev.Err, emittedPayload)})
					return
				}
				name := ev.Event
				data := ev.Data
				if name != "history" && nativeEventFromSubagent(data, turn.AgentRunID) {
					continue
				}
				switch name {
				case "request_wait_in_queue", "queue_continue":
					send(map[string]any{"event": name, "data": data})
				case "error":
					code := codeString(data["code"])
					message := firstString(data, "message", "error")
					if message == "" {
						message = "native error " + code
					}
					message = ErrorMessageWithCode(message, code)
					lower := strings.ToLower(message)
					if IsModelServiceUnavailable(code, message) {
						// 上游模型服务瞬时内部错误：不记账号故障，交给网关换号重试原生通道。
						send(map[string]any{"event": "error", "data": map[string]any{
							"code": code, "message": message, "status": http.StatusServiceUnavailable, "account_fault": false,
						}})
						return
					}
					if IsContextLengthExceeded(code, message) || IsMessageTooLong(code, message) {
						// 上下文超长 / 单条消息过长是请求侧问题：不冷却账号，直接以 400 返回。
						send(map[string]any{"event": "error", "data": map[string]any{
							"code": code, "message": message, "status": http.StatusBadRequest, "account_fault": false,
						}})
						return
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
					if requestSide {
						send(map[string]any{"event": "error", "data": map[string]any{
							"code": code, "message": "native request rejected: " + message,
							"fallback": true, "deterministic": nativeModelUnsupportedText(lower),
						}})
						return
					}
					send(map[string]any{"event": "error", "data": map[string]any{"code": code, "message": message, "account_fault": ErrorIsAccountFault(code, message)}})
					return
				case "task_created":
					turn.TaskID = firstNonEmpty(stringField(data, "task_id"), turn.TaskID)
					turn.AgentRunID = firstNonEmpty(stringField(data, "agent_run_id"), turn.AgentRunID)
				case "agent_identity":
					if turn.AgentRunID == "" && strValue(data["agent_id"]) == "solo_agent" {
						turn.AgentRunID = strValue(data["agent_run_id"])
					}
				case "required_context", "obtain_context":
					log.Printf("[trae] native v3 upstream context demand: event=%s conv=%s task=%s", name, turn.ConversationID, turn.TaskID)
					continue
				case "compact", "compact_finish", "compact_token_usage", "generate_summary":
					compactedThisTurn = true
					log.Printf("[trae] native v3 upstream compaction signal: event=%s compact_id=%s history_id=%s agent_run_id=%s conv=%s task=%s", name, strValue(data["compact_id"]), strValue(data["history_id"]), firstNonEmpty(strValue(data["agent_run_id"]), turn.AgentRunID), turn.ConversationID, turn.TaskID)
					continue
				case "history":
					// 服务端续聊：只记录根代理的 history_id（子代理 history_id 不进根会话列表，与官方一致）。
					ho := nativeHistoryObject(data)
					if nativeEventFromSubagent(ho, turn.AgentRunID) || nativeEventFromSubagent(data, turn.AgentRunID) {
						continue
					}
					if hid := firstNonEmpty(strValue(ho["history_id"]), NativeHistoryID(data)); hid != "" && !slices.Contains(turn.HistoryIDs, hid) {
						turn.HistoryIDs = append(turn.HistoryIDs, hid)
					}
					continue
				case "missing_history":
					// 服务端续聊引用的 history_id 缺失：交回 provider 清会话，由网关换号后裁切重放。
					send(map[string]any{"event": "error", "data": map[string]any{
						"code": "history_missing", "message": "native v3 missing history", "account_fault": false,
					}})
					return
				case "model_config", "context_usage":
					continue
				case "tool_call":
					callID := stringField(data, "toolcall_id")
					if callID == "" {
						continue
					}
					item := calls[callID]
					if item == nil {
						item = map[string]any{
							"id": callID, "name": "", "arguments": "",
							"agent_run_id":  firstNonEmpty(strValue(data["agent_run_id"]), turn.AgentRunID),
							"start_time_ms": time.Now().UnixMilli(),
						}
						calls[callID] = item
						order = append(order, callID)
					}
					if tn := stringField(data, "tool_name"); tn != "" {
						item["name"] = tn
					}
					toolName := strValue(item["name"])
					builtinSubagent := opts.Subagent != nil && builtinSubagentCalls[toolName]
					if fragment, ok := data["arguments"].(string); ok && fragment != "" {
						if builtinSubagent {
							patch, _ := item["patch"].(map[string]any)
							if patch == nil {
								patch = map[string]any{}
							}
							item["patch"] = mergePatchFields(patch, fragment)
						} else {
							prev := strValue(item["arguments"])
							item["arguments"] = mergeFragment(prev, fragment)
						}
					}
					pending := make([]map[string]any, 0, len(calls))
					for _, id := range order {
						if strValue(calls[id]["name"]) == "" {
							continue
						}
						pending = append(pending, calls[id])
					}
					turn.Pending = pending
					if opts.EarlyHeader && !started[callID] && !builtinSubagent {
						resolved := partialClientTool(toolName, strValue(item["arguments"]), backMap)
						if resolved != "" && isClientTool(resolved, backMap, opts.Subagent) {
							started[callID] = true
							send(map[string]any{"event": "tool_call_start", "data": map[string]any{"tool_call": map[string]any{"id": callID, "name": resolved}}})
						}
					}
				case "tool_call_cancel":
					ids := append(stringSlice(data["toolcall_ids"]), strValue(data["toolcall_id"]))
					removeCalls(ids)
					continue
				case "thought":
					if reasoning := stringField(data, "reasoning_content"); reasoning != "" {
						send(map[string]any{"event": "reasoning_delta", "data": map[string]any{"delta": reasoning}})
					} else if frag := firstString(data, "thought", "content", "text"); frag != "" {
						send(map[string]any{"event": "text_delta", "data": map[string]any{"delta": frag}})
					}
				case "text_delta", "reasoning_delta", "output":
					send(map[string]any{"event": name, "data": data})
				case "token_usage":
					usage, _ := data["usage"].(map[string]any)
					if usage == nil {
						usage = data
					}
					prompt := 0
					if rp, ok := toInt(usage["prompt_tokens"]); ok && rp > 0 {
						prompt = rp
					} else if uctx, ok := usage["context_usage"].(map[string]any); ok {
						if rp, ok := toInt(uctx["prompt_tokens"]); ok && rp > 0 {
							prompt = rp
						}
					}
					if prompt > 0 {
						if turn.ConversationID != "" {
							v5PromptTrackSave("v3:"+turn.ConversationID, prompt)
						}
						if !prevChecked {
							prevChecked = true
							if v5PromptDropped(prevTurnPrompt, prompt) {
								compactedThisTurn = true
								log.Printf("[trae] native v3 prompt drop across turns: conv=%s task=%s prev_prompt=%d cur_prompt=%d", turn.ConversationID, turn.TaskID, prevTurnPrompt, prompt)
							}
						}
						if v5PromptDropped(peakPrompt, prompt) {
							compactedThisTurn = true
							log.Printf("[trae] native v3 prompt drop within turn: conv=%s task=%s prev_prompt=%d cur_prompt=%d", turn.ConversationID, turn.TaskID, peakPrompt, prompt)
							peakPrompt = prompt
						} else if prompt > peakPrompt {
							peakPrompt = prompt
						}
					}
					outData := map[string]any{"usage": usage}
					if compactedThisTurn {
						outData["upstream_compaction"] = true
					}
					send(map[string]any{"event": "token_usage", "data": outData})
				case "task_completion", "chat_done":
					for _, call := range flush() {
						send(call)
					}
					turn.Completed = true
					send(map[string]any{"event": "turn_completion", "data": data})
				case "done", "turn_completion", "workflow_finish":
					for _, call := range flush() {
						send(call)
					}
					turn.Completed = true
					send(map[string]any{"event": name, "data": data})
				}
			}
		}
	}()
	return out
}

var rePartialToolName = regexp.MustCompile(`"tool_name"\s*:\s*"([^"\\]{1,120})"`)
var rePartialServerName = regexp.MustCompile(`"server_name"\s*:\s*"([^"\\]{0,40})"`)

func partialClientTool(toolName, arguments string, backMap map[string]string) string {
	if !mcpRunnerNames[toolName] {
		clientName, _ := NativeClientCall(toolName, "{}", backMap)
		return clientName
	}
	if arguments == "" {
		return ""
	}
	if m := rePartialServerName.FindStringSubmatch(arguments); len(m) == 2 && m[1] != "" && m[1] != McpServer {
		return ""
	}
	m := rePartialToolName.FindStringSubmatch(arguments)
	if len(m) != 2 {
		return ""
	}
	inner := strings.TrimPrefix(m[1], NativeMcpToolPrefix)
	if inner == "" {
		return ""
	}
	if mapped := backMap[NativeMcpToolPrefix+inner]; mapped != "" {
		return mapped
	}
	return backMap[inner]
}

func mergeFragment(previous, fragment string) string {
	if previous == "" {
		return fragment
	}
	if strings.HasPrefix(fragment, previous) {
		return fragment
	}
	// 上游参数分片有两种形态：部分 JSON 对象（按字段合并，同字段字符串增量拼接）和裸字符串增量。
	var prevMap, fragMap map[string]any
	prevIsObj := json.Unmarshal([]byte(previous), &prevMap) == nil && prevMap != nil
	fragIsObj := json.Unmarshal([]byte(fragment), &fragMap) == nil && fragMap != nil
	if prevIsObj && fragIsObj {
		if raw, err := json.Marshal(mergePatchFields(prevMap, fragment)); err == nil {
			return string(raw)
		}
	}
	if !prevIsObj && strings.HasPrefix(previous, fragment) {
		return previous
	}
	return previous + fragment
}

// NativeSession 是工具轮次之间持久化的原生任务状态。
type NativeSession struct {
	ConversationKey string
	ConversationID  string
	TaskID          string
	AgentRunID      string
	AccountID       string
	RequestSeq      int
	Pending         []map[string]any
	UpdatedAt       int64
	Protocol        string
	ContextID       string
	UserMessageID   string
	HistoryIDs      []string
	Histories       []map[string]any
	AutoResults     []map[string]any
	AfterCompaction bool
	Family          string
	Model           string
	// ContSig 是上一轮助手回复正文的哈希签名，服务端续聊时用来确认客户端历史与本地会话一致。
	ContSig string
	// ChainSig 是截至上一轮助手回复的完整历史链哈希；续聊要求整条前缀一致，ContSig 只作初筛。
	ChainSig string
	// DeferredFollowup 是待送达的插话正文：插话两步 Step 1 又产出客户端工具调用时暂存到 pending 会话，
	// 等工具循环结束、pending 工具结果回灌后仍在同会话补发，避免插话被静默丢弃。
	DeferredFollowup string

	// historiesLoaded 标记 Histories 是否已从库里加载，避免重复查询与重复解码。
	historiesLoaded bool
}

// NativeSessionStore 管理 native_sessions 表。
type NativeSessionStore struct {
	db *store.DB
}

func NewNativeSessionStore(db *store.DB) *NativeSessionStore { return &NativeSessionStore{db: db} }

func scanNativeSession(rows *sql.Rows) (*NativeSession, error) {
	s := &NativeSession{}
	var pending, historyIDs, histories, autoResults string
	var after int
	if err := rows.Scan(&s.ConversationKey, &s.ConversationID, &s.TaskID, &s.AgentRunID, &s.AccountID,
		&s.RequestSeq, &pending, &s.UpdatedAt, &s.Protocol, &s.ContextID, &s.UserMessageID,
		&historyIDs, &histories, &autoResults, &after, &s.Family, &s.Model, &s.ContSig, &s.ChainSig, &s.DeferredFollowup); err != nil {
		return nil, err
	}
	_ = json.Unmarshal([]byte(pending), &s.Pending)
	_ = json.Unmarshal([]byte(historyIDs), &s.HistoryIDs)
	_ = json.Unmarshal([]byte(histories), &s.Histories)
	_ = json.Unmarshal([]byte(autoResults), &s.AutoResults)
	s.AfterCompaction = after != 0
	s.historiesLoaded = true
	return s, nil
}

const nativeSessionCols = "conversation_key, conversation_id, task_id, agent_run_id, account_id, request_seq, pending, updated_at, protocol, context_id, user_message_id, history_ids, histories, auto_results, after_compaction, family, model, cont_sig, chain_sig, deferred_followup"

func (s *NativeSessionStore) Get(ctx context.Context, key, conversationID string) (*NativeSession, error) {
	if s == nil || s.db == nil || key == "" {
		return nil, nil
	}
	query := "SELECT " + nativeSessionCols + " FROM native_sessions WHERE conversation_key = ?"
	args := []any{key}
	if conversationID != "" {
		query += " AND conversation_id = ?"
		args = append(args, conversationID)
	} else {
		query += " ORDER BY updated_at DESC, rowid DESC LIMIT 1"
	}
	rows, err := s.db.Read().QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	if !rows.Next() {
		return nil, rows.Err()
	}
	return scanNativeSession(rows)
}

func (s *NativeSessionStore) List(ctx context.Context, key string) ([]*NativeSession, error) {
	if s == nil || s.db == nil || key == "" {
		return nil, nil
	}
	rows, err := s.db.Read().QueryContext(ctx, "SELECT "+nativeSessionCols+" FROM native_sessions WHERE conversation_key = ? ORDER BY updated_at DESC, rowid DESC", key)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*NativeSession
	for rows.Next() {
		sess, err := scanNativeSession(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, sess)
	}
	return out, rows.Err()
}

func (s *NativeSessionStore) ListFamily(ctx context.Context, family string) ([]*NativeSession, error) {
	if s == nil || s.db == nil || family == "" {
		return nil, nil
	}
	rows, err := s.db.Read().QueryContext(ctx, "SELECT "+nativeSessionCols+" FROM native_sessions WHERE family = ? ORDER BY updated_at DESC, rowid DESC", family)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*NativeSession
	for rows.Next() {
		sess, err := scanNativeSession(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, sess)
	}
	return out, rows.Err()
}

const nativeSessionMetaCols = "conversation_key, conversation_id, task_id, agent_run_id, account_id, request_seq, pending, updated_at, protocol, context_id, user_message_id, history_ids, auto_results, after_compaction, family, model, cont_sig, chain_sig, deferred_followup"

// scanNativeSessionMeta 扫描不含 histories 的会话元数据，避免列表查询把大体积历史全部解码进内存。
func scanNativeSessionMeta(rows *sql.Rows) (*NativeSession, error) {
	s := &NativeSession{}
	var pending, historyIDs, autoResults string
	var after int
	if err := rows.Scan(&s.ConversationKey, &s.ConversationID, &s.TaskID, &s.AgentRunID, &s.AccountID,
		&s.RequestSeq, &pending, &s.UpdatedAt, &s.Protocol, &s.ContextID, &s.UserMessageID,
		&historyIDs, &autoResults, &after, &s.Family, &s.Model, &s.ContSig, &s.ChainSig, &s.DeferredFollowup); err != nil {
		return nil, err
	}
	_ = json.Unmarshal([]byte(pending), &s.Pending)
	_ = json.Unmarshal([]byte(historyIDs), &s.HistoryIDs)
	_ = json.Unmarshal([]byte(autoResults), &s.AutoResults)
	s.AfterCompaction = after != 0
	return s, nil
}

// ListMeta 与 List 相同但跳过 histories 列；调用方按需用 EnsureHistories 补载。
func (s *NativeSessionStore) ListMeta(ctx context.Context, key string) ([]*NativeSession, error) {
	if s == nil || s.db == nil || key == "" {
		return nil, nil
	}
	rows, err := s.db.Read().QueryContext(ctx, "SELECT "+nativeSessionMetaCols+" FROM native_sessions WHERE conversation_key = ? ORDER BY updated_at DESC, rowid DESC", key)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*NativeSession
	for rows.Next() {
		sess, err := scanNativeSessionMeta(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, sess)
	}
	return out, rows.Err()
}

// ListFamilyMeta 与 ListFamily 相同但跳过 histories 列。
func (s *NativeSessionStore) ListFamilyMeta(ctx context.Context, family string) ([]*NativeSession, error) {
	if s == nil || s.db == nil || family == "" {
		return nil, nil
	}
	rows, err := s.db.Read().QueryContext(ctx, "SELECT "+nativeSessionMetaCols+" FROM native_sessions WHERE family = ? ORDER BY updated_at DESC, rowid DESC", family)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*NativeSession
	for rows.Next() {
		sess, err := scanNativeSessionMeta(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, sess)
	}
	return out, rows.Err()
}

// EnsureHistories 按需为会话加载 histories；已加载的会话直接返回。
func (s *NativeSessionStore) EnsureHistories(ctx context.Context, sess *NativeSession) error {
	if s == nil || s.db == nil || sess == nil {
		return nil
	}
	if sess.historiesLoaded || len(sess.Histories) > 0 {
		sess.historiesLoaded = true
		return nil
	}
	if sess.ConversationKey == "" || sess.ConversationID == "" {
		sess.historiesLoaded = true
		return nil
	}
	var raw string
	err := s.db.Read().QueryRowContext(ctx,
		"SELECT histories FROM native_sessions WHERE conversation_key = ? AND conversation_id = ?",
		sess.ConversationKey, sess.ConversationID).Scan(&raw)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			sess.historiesLoaded = true
			return nil
		}
		return err
	}
	var histories []map[string]any
	if raw != "" {
		_ = json.Unmarshal([]byte(raw), &histories)
	}
	sess.Histories = histories
	sess.historiesLoaded = true
	return nil
}

func (s *NativeSessionStore) Save(ctx context.Context, sess *NativeSession) error {
	if s == nil || s.db == nil || sess == nil {
		return nil
	}
	pending, _ := json.Marshal(nonNilSlice(sess.Pending))
	historyIDs, _ := json.Marshal(nonNilStrings(sess.HistoryIDs))
	histories, _ := json.Marshal(nonNilSlice(sess.Histories))
	autoResults, _ := json.Marshal(nonNilSlice(sess.AutoResults))
	protocol := sess.Protocol
	if protocol == "" {
		protocol = "v3"
	}
	seq := sess.RequestSeq
	if seq <= 0 {
		seq = 1
	}
	after := 0
	if sess.AfterCompaction {
		after = 1
	}
	return s.db.Tx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `
		INSERT INTO native_sessions(`+nativeSessionCols+`) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
ON CONFLICT(conversation_key, conversation_id) DO UPDATE SET task_id=excluded.task_id,
 agent_run_id=excluded.agent_run_id, account_id=excluded.account_id, request_seq=excluded.request_seq,
 pending=excluded.pending, updated_at=excluded.updated_at, protocol=excluded.protocol,
 context_id=excluded.context_id, user_message_id=excluded.user_message_id,
 history_ids=excluded.history_ids, histories=excluded.histories, auto_results=excluded.auto_results,
 after_compaction=excluded.after_compaction, family=excluded.family, model=excluded.model,
 cont_sig=excluded.cont_sig, chain_sig=excluded.chain_sig, deferred_followup=excluded.deferred_followup`,
			sess.ConversationKey, sess.ConversationID, sess.TaskID, sess.AgentRunID, sess.AccountID,
			seq, string(pending), time.Now().Unix(), protocol, sess.ContextID, sess.UserMessageID,
			string(historyIDs), string(histories), string(autoResults), after, sess.Family, sess.Model, sess.ContSig, sess.ChainSig, sess.DeferredFollowup); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx,
			"DELETE FROM native_sessions WHERE conversation_key = ? AND conversation_id NOT IN ("+
				"SELECT conversation_id FROM native_sessions WHERE conversation_key = ? ORDER BY updated_at DESC, rowid DESC LIMIT 6)",
			sess.ConversationKey, sess.ConversationKey)
		return err
	})
}

func (s *NativeSessionStore) Clear(ctx context.Context, key, conversationID string) error {
	if s == nil || s.db == nil || key == "" {
		return nil
	}
	if conversationID != "" {
		_, err := s.db.Write().ExecContext(ctx, "DELETE FROM native_sessions WHERE conversation_key = ? AND conversation_id = ?", key, conversationID)
		return err
	}
	_, err := s.db.Write().ExecContext(ctx, "DELETE FROM native_sessions WHERE conversation_key = ?", key)
	return err
}

func (s *NativeSessionStore) Prune(ctx context.Context, ttl int64) error {
	if s == nil || s.db == nil {
		return nil
	}
	if ttl < 3600 {
		ttl = 3600
	}
	_, err := s.db.Write().ExecContext(ctx, "DELETE FROM native_sessions WHERE updated_at < ?", time.Now().Unix()-ttl)
	return err
}

func nonNilSlice[T any](s []T) []T {
	if s == nil {
		return []T{}
	}
	return s
}

func nonNilStrings(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

// NativeGate 按账号限速原生请求发起：仅在已有请求在途时错开起点。
type NativeGate struct {
	mu       sync.Mutex
	locks    map[string]*sync.Mutex
	last     map[string]time.Time
	inflight map[string]int
}

func NewNativeGate() *NativeGate {
	return &NativeGate{locks: map[string]*sync.Mutex{}, last: map[string]time.Time{}, inflight: map[string]int{}}
}

func (g *NativeGate) accountLock(accountID string) *sync.Mutex {
	g.mu.Lock()
	defer g.mu.Unlock()
	lock := g.locks[accountID]
	if lock == nil {
		lock = &sync.Mutex{}
		g.locks[accountID] = lock
	}
	return lock
}

// Acquire 登记一次在途原生请求；返回是否登记成功（在途计数需要 Release）。
func (g *NativeGate) Acquire(ctx context.Context, accountID string, interval float64) bool {
	if g == nil || interval <= 0 || accountID == "" {
		return false
	}
	lock := g.accountLock(accountID)
	lock.Lock()
	defer lock.Unlock()
	now := time.Now()
	if g.inflight[accountID] > 0 {
		if last, ok := g.last[accountID]; ok {
			wait := time.Duration(interval*float64(time.Second)) - now.Sub(last)
			if wait > 0 {
				select {
				case <-ctx.Done():
					return false
				case <-time.After(wait):
				}
			}
		}
	}
	g.last[accountID] = time.Now()
	g.inflight[accountID]++
	return true
}

// Release 归还一次在途原生请求。
func (g *NativeGate) Release(accountID string) {
	if g == nil || accountID == "" {
		return
	}
	lock := g.accountLock(accountID)
	lock.Lock()
	defer lock.Unlock()
	if g.inflight[accountID] <= 1 {
		delete(g.inflight, accountID)
	} else {
		g.inflight[accountID]--
	}
}

// Wait 等待发起时机并返回是否可以继续（不长期占用在途计数）。
func (g *NativeGate) Wait(ctx context.Context, accountID string, interval float64) bool {
	if g == nil || interval <= 0 || accountID == "" {
		return true
	}
	if !g.Acquire(ctx, accountID, interval) {
		return ctx.Err() == nil
	}
	g.Release(accountID)
	return true
}

var errNativeNoEvents = errors.New("native stream produced no events")
