package trae

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/backends/trae/upstream"
	"github.com/many-mouth/many-mouth/internal/core/convkey"
	"github.com/many-mouth/many-mouth/internal/core/model"
)

func strValue(v any) string { return stringValue(v) }

func nativeAccountFault(err *model.APIError, fault bool) *model.APIError {
	err.AccountFault = boolPtr(fault)
	return err
}

func nativeErrorFault(data map[string]any, code, message string) bool {
	if v, ok := data["account_fault"].(bool); ok {
		return v
	}
	switch strings.TrimSpace(code) {
	case "tool_required", "reasoning_only", "tool_call_failed", "unrecognized_tool_call", "empty_response":
		return false
	}
	return upstream.ErrorIsAccountFault(code, message)
}

func modelKey(modelName string) string {
	key := strings.ToLower(strings.TrimSpace(modelName))
	for _, suffix := range []string{":1m", "-1m", "__max"} {
		if strings.HasSuffix(key, suffix) {
			return key[:len(key)-len(suffix)]
		}
	}
	return key
}

func promptRules(choice *model.ToolChoice, parallel *bool, entries []map[string]any) string {
	var rules []string
	if choice != nil && len(entries) > 0 {
		switch choice.Mode {
		case "required":
			rules = append(rules, "请先直接调用一个合适的工具来处理上述请求，不要先回复文字说明。参数不全时可结合上下文合理推断后直接发起工具调用。")
		case "function":
			name := strings.TrimSpace(choice.Name)
			if name != "" {
				rules = append(rules, "请先调用 "+name+" 工具获取完成上述请求所需的信息，本轮直接发起该工具调用，不要只回复文字说明；参数可结合上下文合理推断。")
			}
		}
	}
	if parallel != nil && !*parallel {
		rules = append(rules, "每轮只调用一个工具。")
	}
	if len(rules) == 0 {
		return ""
	}
	return "\n\n" + strings.Join(rules, "\n")
}

func nativeRetryNote(code string, choice *model.ToolChoice) string {
	switch code {
	case "tool_required":
		if choice != nil && choice.Mode == "function" && strings.TrimSpace(choice.Name) != "" {
			name := strings.TrimSpace(choice.Name)
			return "\n\n上一次回复没有调用工具，这是错误的。本轮你必须立即调用工具 " + name + "，不要输出任何解释或拒绝文字。"
		}
		return "\n\n上一次回复没有调用工具，这是错误的。本轮你必须立即调用至少一个可用工具，不要直接回复文字。"
	case "reasoning_only":
		return "\n\n上一次回复只输出了思考过程。请直接给出可见正文或立即调用工具，不要只输出思考。"
	}
	return ""
}

func imageMediaType(url string) string {
	if mime, _, ok := upstream.ParseDataURL(url); ok {
		return mime
	}
	if strings.HasPrefix(url, "data:") {
		if header, _, ok := strings.Cut(url[5:], ","); ok {
			if mime := strings.ToLower(strings.TrimSpace(strings.Split(header, ";")[0])); mime != "" {
				return mime
			}
		}
	}
	return "image/png"
}

func uploadWithCtx(ctx context.Context, p *Provider, accountID, token, userID string, device account.DeviceProfile, dataURL string) string {
	attempts := 1
	if p.cfg != nil && p.cfg.NativeRetries > 0 {
		attempts += p.cfg.NativeRetries
	}
	for attempt := 0; attempt < attempts; attempt++ {
		id := upstream.UploadImage(ctx, p.endpoints, token, userID, device, dataURL, upstream.UploadOptions{AccountID: accountID, Client: p.client})
		if id != "" {
			return id
		}
		if attempt+1 < attempts {
			delay := time.Duration(500*(attempt+1)) * time.Millisecond
			if delay > 2*time.Second {
				delay = 2 * time.Second
			}
			select {
			case <-ctx.Done():
				return ""
			case <-time.After(delay):
			}
		}
	}
	return ""
}

// imageHistoryKey 对齐 Python _image_scope：隐式会话按客户端 IP 隔离历史图片，
// 显式会话 id 不掺 IP，避免 IP 变化导致图片引用丢失。
func imageHistoryKey(req *model.ChatRequest, convKey string) string {
	if req == nil || convKey == "" {
		return convKey
	}
	if req.ConversationFamily == "explicit:"+convKey || req.ClientIP == "" {
		return convKey
	}
	sum := sha256.Sum256([]byte("trae-mouth-image-v1\x1f" + convKey + "\x1f" + req.ClientIP))
	return hex.EncodeToString(sum[:])
}

func (p *Provider) historyImageRefs(ctx context.Context, key string) []upstream.ImageRef {
	if p == nil || p.imageHistory == nil {
		return nil
	}
	ttl := int64(0)
	if p.cfg != nil {
		ttl = int64(p.cfg.ImageHistoryTTL)
	}
	refs, _ := p.imageHistory.List(ctx, key, ttl)
	return refs
}

func computeNativeHistoryLimitForSize(chars, bytesLen int, resolved *upstream.ResolvedModel, cfgRatio float64, cfgChars int, conversationKey string) int {
	if cfgRatio <= 0 && cfgChars <= 0 {
		return 0
	}
	budget := chars
	if cfgRatio > 0 && resolved != nil && resolved.Entry != nil {
		inputLimit := promptTokenLimit(resolved.Entry)
		tokenBudget := int(float64(inputLimit) * cfgRatio)
		ratioValue, source := upstream.TextHistoryRatioFor(conversationKey)
		charsPerToken := ratioValue
		if source != "measured" {
			estimated := estimateTokensForSize(bytesLen, chars)
			if estimated > 0 {
				charsPerToken = float64(chars) / float64(estimated)
			} else {
				charsPerToken = 4.0
			}
			if charsPerToken > 3.0 {
				charsPerToken = 3.0
			}
		}
		budget = int(float64(tokenBudget) * charsPerToken)
	}
	if cfgChars > 0 && (budget <= 0 || cfgChars < budget) {
		budget = cfgChars
	}
	if budget <= 0 || budget >= chars {
		return 0
	}
	if budget < 4096 {
		budget = 4096
	}
	return budget
}

// 上游全量重放的字节墙卡的是「用户消息字段序列化后的 JSON 字节数」，不是整个 HTTP 请求体
// （2027-01-02 用 ide-deepseek-v4.1-flash-1214 实测，超限返回 HTTP 403 code 4011 access_rejected [U002]）：
//   - V3 卡 user_input（含 messages 分片与 query）：262,144 字节（256 KiB）过、262,145 拒。
//     user_input JSON 预算取 230 KiB（约 88%）。
//   - V5 卡 input.user_message：1,048,576 字节（1 MiB）过、1,048,577 拒。
//     user_message JSON 预算取 900 KiB（约 88%）。
//
// 预算按调用方传入的字段序列化字节数计量（含分片包装、rules 后缀与 JSON 转义），余量约 12%。
// 超过预算仍走原有 truncateNativeBlocks 头/尾中间裁剪（本次只调预算值，不改裁切/压缩策略）。
const (
	NativeV3ReplayMaxBytes = 230 * 1024
	NativeV5ReplayMaxBytes = 900 * 1024
)

// uploadNativeImages 上传进入 messages[].image_id 的用户图片：走 TOS（UploadImage）拿 store_uri，
// 再过官方 check_content 安检（pass=true 才采用）。
// 工具结果图片不经过这里，由 commit.images / V5 tool result images 回传。
func uploadNativeImages(ctx context.Context, p *Provider, accountID, token, userID string, device account.DeviceProfile, urls []string) []string {
	attempts := 1
	if p.cfg != nil && p.cfg.NativeRetries > 0 {
		attempts += p.cfg.NativeRetries
	}
	// 保持与 urls 一一对应的位置：上传或安检失败的位置保留空串占位。
	ids := make([]string, 0, len(urls))
	for _, url := range urls {
		id := ""
		for attempt := 0; attempt < attempts && id == ""; attempt++ {
			if attempt > 0 && !sleepCtx(ctx, min(time.Duration(500*attempt)*time.Millisecond, 2*time.Second)) {
				break
			}
			candidate := upstream.UploadImage(ctx, p.endpoints, token, userID, device, url, upstream.UploadOptions{AccountID: accountID, Client: p.client})
			if candidate != "" && upstream.CheckImageContent(ctx, p.endpoints, token, userID, device, candidate, p.client) {
				id = candidate
			}
		}
		ids = append(ids, id)
	}
	return ids
}

func hasUploadedImage(ids []string) bool {
	for _, id := range ids {
		if id != "" {
			return true
		}
	}
	return false
}

// prepareNativeImages 上传当前用户图片作为 messages[].image_id，并记录图片历史供历史图片引用。
// 工具结果图片不塞进用户 image_id，由 V3 commit.images / V5 tool result images 各自回传。
func (p *Provider) prepareNativeImages(ctx context.Context, req *model.ChatRequest, resolved *upstream.ResolvedModel, accountID, token, userID string, device account.DeviceProfile, imageKey string, carryMessages []model.Message) ([]string, [][2]string, []model.Message, error) {
	messages := req.Messages
	if carryMessages != nil {
		messages = carryMessages
	}
	_, imageContent := upstream.LastUserImage(messages)
	var urls []string
	for _, part := range imageContent {
		if part.Type == "image_url" || part.Type == "input_image" || part.Type == "image" {
			url := part.ImageURL
			if url == "" && part.Data != "" {
				mime := part.MimeType
				if mime == "" {
					mime = "image/png"
				}
				url = part.Data
				if !strings.HasPrefix(url, "data:") {
					url = "data:" + mime + ";base64," + url
				}
			}
			if url != "" && !slices.Contains(urls, url) {
				urls = append(urls, url)
			}
		}
	}
	uploaded := uploadNativeImages(ctx, p, accountID, token, userID, device, urls)
	if len(urls) > 0 && !hasUploadedImage(uploaded) {
		return nil, nil, nil, &upstream.NativeUnavailable{Message: "image upload failed"}
	}
	imageIDs := append([]string{}, uploaded...)
	var pairs [][2]string
	for i, url := range urls {
		if i < len(uploaded) && uploaded[i] != "" {
			pairs = append(pairs, [2]string{uploaded[i], imageMediaType(url)})
		}
	}
	if len(pairs) > 0 && p.imageHistory != nil && imageKey != "" {
		_, _ = p.imageHistory.Append(ctx, imageKey, pairs)
	}
	_ = resolved
	return imageIDs, pairs, messages, nil
}

func estimateTokensForSize(bytesLen, chars int) int {
	if chars <= 0 {
		return 0
	}
	cjk := (bytesLen - chars) / 2
	if cjk > chars {
		cjk = chars
	}
	if cjk < 0 {
		cjk = 0
	}
	other := chars - cjk
	return int(float64(cjk)/1.8+float64(other)/4.3) + 1
}

// normalizeAssistantTextForSig 对齐客户端落库历史前的清洗：剥掉末尾 <alma_notification> 块并规范化换行。
// 只剥末尾块，避免误删正文中讨论该标签的示例文本。
func normalizeAssistantTextForSig(text string) string {
	text = strings.ReplaceAll(text, "\r\n", "\n")
	const openTag = "<alma_notification>"
	const closeTag = "</alma_notification>"
	for {
		idx := strings.LastIndex(text, openTag)
		if idx < 0 {
			break
		}
		rest := text[idx:]
		end := strings.Index(rest, closeTag)
		if end < 0 {
			// 末尾未闭合的通知标签同样不进入客户端历史。
			if strings.TrimSpace(text[:idx]) == "" {
				break
			}
			text = text[:idx]
			continue
		}
		if strings.TrimSpace(rest[end+len(closeTag):]) != "" {
			break
		}
		text = text[:idx]
	}
	return strings.TrimSpace(text)
}

// assistantTextSig 返回助手回复正文的哈希签名，服务端续聊时用来确认客户端历史与本地会话一致。
func assistantTextSig(text string) string {
	text = normalizeAssistantTextForSig(text)
	if text == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:])
}

func chainSigMessageHash(msg model.Message) string {
	role := strings.ToLower(strings.TrimSpace(string(msg.Role)))
	text := strings.ReplaceAll(upstreamTextOfMessage(msg), "\r\n", "\n")
	if role == "assistant" {
		text = normalizeAssistantTextForSig(text)
	} else {
		text = strings.TrimSpace(text)
	}
	entry := struct {
		Role       string           `json:"r"`
		Text       string           `json:"t"`
		ToolCallID string           `json:"tc,omitempty"`
		ToolCalls  []model.ToolCall `json:"cs,omitempty"`
		Images     []string         `json:"im,omitempty"`
	}{
		Role:       role,
		Text:       text,
		ToolCallID: msg.ToolCallID,
		ToolCalls:  msg.ToolCalls,
	}
	for _, part := range msg.Content {
		if part.ImageURL != "" {
			entry.Images = append(entry.Images, part.ImageURL)
		}
	}
	raw, _ := json.Marshal(entry)
	return string(raw)
}

// historyChainSig 计算对话链前缀滚动哈希：对传入 messages 中非 system/developer 的消息依次写入
// chainSigMessageHash(msg)，相邻消息之间写 NUL 分隔符，域分隔前缀为 "c4\x00"。
// 特意忽略 system/developer：客户端几乎每轮都会在 system 里注入时间/记忆/环境状态，若哈希 system 会导致
// 每轮失配走全量重放；而网关压缩后客户端全量回放原始历史时，忽略 system 也能匹配书签直接续聊。
// 非 system 对话消息（user/assistant/tool）任何中间编辑/删除/插入都会改变签名，防止分叉。
func historyChainSig(messages []model.Message) string {
	h := sha256.New()
	_, _ = h.Write([]byte("c4\x00"))
	count := 0
	for _, msg := range messages {
		role := strings.ToLower(strings.TrimSpace(string(msg.Role)))
		if role == "system" || role == "developer" {
			continue
		}
		if count > 0 {
			_, _ = h.Write([]byte{0})
		}
		_, _ = h.Write([]byte(chainSigMessageHash(msg)))
		count++
	}
	if count == 0 {
		return ""
	}
	return hex.EncodeToString(h.Sum(nil))
}

func historyChainSigWithReply(messages []model.Message, replyText string) string {
	full := make([]model.Message, 0, len(messages)+1)
	full = append(full, messages...)
	full = append(full, model.Message{Role: model.RoleAssistant, Content: []model.ContentPart{{Type: "text", Text: replyText}}})
	return historyChainSig(full)
}

// acquireUpstreamSession 为某个上游会话加进程内互斥租约；已被占用时返回 nil（调用方应跳过该会话回退全量重放）。
// 返回的 release 幂等，可安全重复调用。
func (p *Provider) acquireUpstreamSession(accountID, conversationID string) func() {
	if p == nil || conversationID == "" {
		return func() {}
	}
	key := accountID + "\x00" + conversationID
	p.sessionLeaseMu.Lock()
	if p.sessionLeases == nil {
		p.sessionLeases = make(map[string]bool)
	}
	if p.sessionLeases[key] {
		p.sessionLeaseMu.Unlock()
		return nil
	}
	p.sessionLeases[key] = true
	p.sessionLeaseMu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			p.sessionLeaseMu.Lock()
			delete(p.sessionLeases, key)
			p.sessionLeaseMu.Unlock()
		})
	}
}

// continuationTail 判断客户端请求是否接续自 (contSig, chainSig) 对应的那一轮回复：
// 最后一条 assistant 消息正文签名一致（忽略末尾 alma_notification）、锚点链签名
// （最近一条 user 消息 + 该 assistant 消息）一致，且后面跟着新的用户消息时，
// 返回该消息之后的尾部消息。chainSig 为空（升级前的旧会话记录）时不做服务端续聊，回退全量重放。
func systemMessagesForResume(messages []model.Message) []model.Message {
	var out []model.Message
	for _, msg := range messages {
		role := strings.ToLower(strings.TrimSpace(string(msg.Role)))
		if role == "system" || role == "developer" {
			out = append(out, msg)
		}
	}
	return out
}

func continuationTail(messages []model.Message, contSig, chainSig string) ([]model.Message, bool) {
	if contSig == "" || chainSig == "" {
		return nil, false
	}
	for i := len(messages) - 1; i >= 0; i-- {
		if messages[i].Role != model.RoleAssistant {
			continue
		}
		if assistantTextSig(upstreamTextOfMessage(messages[i])) != contSig {
			return nil, false
		}
		if historyChainSig(messages[:i+1]) != chainSig {
			return nil, false
		}
		tail := messages[i+1:]
		if len(tail) == 0 {
			return nil, false
		}
		hasUser := false
		for _, msg := range tail {
			switch msg.Role {
			case model.RoleTool:
				return nil, false
			case model.RoleUser:
				if strings.TrimSpace(upstreamTextOfMessage(msg)) != "" || messagesHaveImages([]model.Message{msg}) {
					hasUser = true
				}
			}
		}
		if !hasUser {
			return nil, false
		}
		return tail, true
	}
	return nil, false
}

// nativeContinuationEnabled 返回是否启用服务端续聊（设置项 native_continuation，默认开）。
func (p *Provider) nativeContinuationEnabled() bool {
	return p != nil && p.cfg != nil && p.cfg.NativeContinuation
}

// canReuseNativeSession 判断本地会话书签能否参与本轮续聊：服务端续聊关闭时一律不读
// （pending 工具续接与历史续聊都依赖服务端状态复用）；多模型续聊关闭时换模型的会话不可复用。
func (p *Provider) canReuseNativeSession(item *upstream.NativeSession, modelKeyStr string) bool {
	if item == nil || !p.nativeContinuationEnabled() {
		return false
	}
	if sessionModelChanged(item, modelKeyStr) && !p.multiModelContinuationEnabled() {
		return false
	}
	return true
}

func (p *Provider) persistNativeSession(ctx context.Context, convKey, convID, taskID, agentRunID, accountID string, requestSeq int, pending []map[string]any, protocol, contextID, userMessageID string, historyIDs []string, histories []map[string]any, autoResults []map[string]any, afterCompaction bool, family, modelKeyStr, contSig, chainSig, deferredFollowup string) bool {
	if p == nil || p.nativeSessions == nil {
		return false
	}
	// 服务端续聊关闭时不落任何书签（含 pending 工具轮），避免后续请求仍复用服务端上下文。
	if !p.nativeContinuationEnabled() {
		_ = p.nativeSessions.Clear(ctx, convKey, convID)
		return false
	}
	// 服务端续聊：只有带匹配签名（contSig + chainSig）的完成轮才可续聊；pending 会话仍可凭工具结果续接。
	keep := contSig != "" && chainSig != "" && ((protocol == "v5" && contextID != "" && len(historyIDs) > 0) ||
		(protocol == "v3" && len(historyIDs) > 0))
	if !keep {
		keep = len(pending) > 0 && (taskID != "" || protocol == "v5" || contextID != "")
	}
	if !keep {
		_ = p.nativeSessions.Clear(ctx, convKey, convID)
		return false
	}
	_ = p.nativeSessions.Save(ctx, &upstream.NativeSession{
		ConversationKey: convKey, ConversationID: convID, TaskID: taskID, AgentRunID: agentRunID,
		AccountID: accountID, RequestSeq: requestSeq, Pending: pending, Protocol: protocol,
		ContextID: contextID, UserMessageID: userMessageID, HistoryIDs: historyIDs,
		Histories: histories, AutoResults: autoResults, AfterCompaction: afterCompaction,
		Family: family, Model: modelKeyStr, ContSig: contSig, ChainSig: chainSig,
		DeferredFollowup: deferredFollowup,
	})
	return true
}

// postReplyConversationKey 计算隐式会话在拿到本轮助手回复后的「完整键」：
// 用网关透传的 namespace / user，加上请求消息与本轮回复拼出的首条 user / 首条 assistant 文本，
// 按与网关完全相同的规则（internal/core/convkey）派生。只有网关提供了材料（隐式会话）且本轮有正文时才返回 ok。
func (p *Provider) postReplyConversationKey(req *model.ChatRequest, assistantText string) (string, bool) {
	if req == nil || strings.TrimSpace(req.ConversationNamespace) == "" || strings.TrimSpace(assistantText) == "" {
		return "", false
	}
	msgs := append(append([]model.Message(nil), req.Messages...), model.Message{
		Role: model.RoleAssistant, Content: []model.ContentPart{{Type: "text", Text: assistantText}},
	})
	return convkey.MaterialFromMessages(req.ConversationNamespace, req.ConversationUser, msgs).Key(), true
}

// clearNativeSessions 清理会话状态；传入 onlyConvID 时只删该上游会话，避免误删同 key 下其他对话的分支。
func (p *Provider) clearNativeSessions(ctx context.Context, convKey, accountID, protocol string, onlyConvID ...string) {
	if p == nil || p.nativeSessions == nil {
		return
	}
	if len(onlyConvID) > 0 && onlyConvID[0] != "" {
		_ = p.nativeSessions.Clear(ctx, convKey, onlyConvID[0])
		return
	}
	list, err := p.nativeSessions.ListMeta(ctx, convKey)
	if err != nil {
		return
	}
	for _, item := range list {
		if item == nil || (accountID != "" && item.AccountID != accountID) || (protocol != "" && item.Protocol != protocol) {
			continue
		}
		_ = p.nativeSessions.Clear(ctx, convKey, item.ConversationID)
	}
}

// 文本退出码只匹配行首短命令摘要或 JSON exit_code 字段，避免 Read/Grep 读取的日志/代码正文里的 "exit code 1" 被误判失败并清空结果。
var reNonZeroExitCode = regexp.MustCompile(`(?im)("exit_code"\s*:\s*[1-9][0-9]*\b|^[ \t]*(?:process\s+)?exit(?:ed)?(?:\s+with)?\s+code\s*[:=]?\s*[1-9][0-9]*\b)`)

func toolResultFailedMessage(msg model.Message) bool {
	if msg.IsError {
		return true
	}
	text := strings.TrimSpace(upstreamTextOfMessage(msg))
	if strings.HasPrefix(text, "{") {
		var payload map[string]any
		if json.Unmarshal([]byte(text), &payload) == nil {
			if v, ok := payload["is_error"].(bool); ok && v {
				return true
			}
			if v, ok := payload["success"].(bool); ok && !v {
				return true
			}
		}
	}
	lower := strings.ToLower(text)
	for _, prefix := range []string{"error:", "error\n", "error\r", "failed:", "failed\n", "failed\r", "script failed"} {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	if lower == "error" || lower == "failed" {
		return true
	}
	return strings.Contains(lower, "command response error") || reNonZeroExitCode.MatchString(text)
}

func upstreamTextOfMessage(msg model.Message) string {
	var parts []string
	for _, part := range msg.Content {
		if part.Type == "text" || part.Type == "input_text" || part.Type == "" {
			parts = append(parts, part.Text)
		}
	}
	return strings.Join(parts, "")
}
