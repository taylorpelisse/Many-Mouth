package upstream

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/many-mouth/many-mouth/internal/core/model"
)

var attachmentBlockTypes = []string{"file", "input_file", "document", "attachment", "video_url", "video", "input_video"}

// marshalCompactString 序列化为紧凑 JSON 字符串，避免 json.Marshal + string() 的双份拷贝。
func marshalCompactString(v any) string {
	var b strings.Builder
	enc := json.NewEncoder(&b)
	if err := enc.Encode(v); err != nil {
		return ""
	}
	return strings.TrimSuffix(b.String(), "\n")
}

func nativeTextOfPart(part model.ContentPart) string {
	typ := strings.ToLower(part.Type)
	switch typ {
	case "text", "input_text", "output_text", "":
		return part.Text
	case "image_url", "input_image", "image":
		return ""
	}
	// 附件/视频等上游协议承载不了的块原样丢弃，不生成任何占位文本。
	if slices.Contains(attachmentBlockTypes, typ) {
		return ""
	}
	if part.Text != "" {
		return part.Text
	}
	if len(part.Raw) > 0 {
		var compact bytes.Buffer
		if json.Compact(&compact, part.Raw) == nil {
			return compact.String()
		}
		return string(part.Raw)
	}
	raw, _ := json.Marshal(map[string]any{
		"type": part.Type, "text": part.Text, "image_url": part.ImageURL,
		"mime_type": part.MimeType, "file_name": part.FileName,
	})
	return string(raw)
}

func nativeTextOfParts(parts []model.ContentPart) string {
	if len(parts) == 0 {
		return ""
	}
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		text := nativeTextOfPart(part)
		if text != "" {
			out = append(out, text)
		}
	}
	return strings.Join(out, "\n")
}

func nativeTextOfMessage(msg model.Message) string { return nativeTextOfParts(msg.Content) }

func isImageType(t string) bool {
	switch strings.ToLower(t) {
	case "image_url", "image", "input_image":
		return true
	}
	return false
}

func contentHasImages(parts []model.ContentPart) bool {
	for _, part := range parts {
		if isImageType(part.Type) {
			return true
		}
	}
	return false
}

func imagePartURL(part model.ContentPart) string {
	if part.ImageURL != "" {
		return part.ImageURL
	}
	if part.Data != "" {
		mime := part.MimeType
		if mime == "" {
			mime = "image/png"
		}
		if strings.HasPrefix(part.Data, "data:") {
			return part.Data
		}
		return "data:" + mime + ";base64," + part.Data
	}
	return ""
}

// CollectImageURLs 按出现顺序收集消息中的图片地址。
func CollectImageURLs(messages []model.Message) []string {
	var urls []string
	for _, msg := range messages {
		for _, part := range msg.Content {
			if !isImageType(part.Type) {
				continue
			}
			if url := imagePartURL(part); url != "" {
				urls = append(urls, url)
			}
		}
	}
	return urls
}

// LastUserImage 取尾部连续用户消息里最近一条带图消息（下标和内容）。
func LastUserImage(messages []model.Message) (int, []model.ContentPart) {
	items := messages
	for i := len(items) - 1; i >= 0; i-- {
		if strings.ToLower(string(items[i].Role)) != "user" {
			break
		}
		if contentHasImages(items[i].Content) {
			return i, items[i].Content
		}
	}
	return -1, nil
}

func currentToolIndexes(messages []model.Message) map[int]bool {
	lastAssistant := -1
	for i, msg := range messages {
		if strings.ToLower(string(msg.Role)) == "assistant" {
			lastAssistant = i
		}
	}
	out := map[int]bool{}
	for i := lastAssistant + 1; i < len(messages); i++ {
		role := strings.ToLower(string(messages[i].Role))
		if role == "tool" || role == "function" {
			out[i] = true
		}
	}
	return out
}

// ToolImageURLs 收集本轮工具结果里的图片地址（去重）。
func ToolImageURLs(messages []model.Message) []string {
	var urls []string
	seen := map[string]bool{}
	for _, idx := range sortedIndexes(currentToolIndexes(messages)) {
		for _, part := range messages[idx].Content {
			if !isImageType(part.Type) {
				continue
			}
			url := imagePartURL(part)
			if url != "" && !seen[url] {
				seen[url] = true
				urls = append(urls, url)
			}
		}
	}
	return urls
}

func sortedIndexes(set map[int]bool) []int {
	out := make([]int, 0, len(set))
	for i := range set {
		out = append(out, i)
	}
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

func textWithImageRefs(parts []model.ContentPart, refs []ImageRef, cursor *int) string {
	var blocks []string
	for _, part := range parts {
		if isImageType(part.Type) {
			if *cursor < len(refs) {
				seq := refs[*cursor].Seq
				*cursor = *cursor + 1
				blocks = append(blocks, fmt.Sprintf("[历史图片 #%d]", seq))
			} else {
				blocks = append(blocks, "[历史图片（已省略）]")
			}
			continue
		}
		if text := nativeTextOfPart(part); text != "" {
			blocks = append(blocks, text)
		}
	}
	return strings.Join(blocks, "\n")
}

// RenderMessageBlocks 把统一消息渲染成原生通道使用的纯文本块（尚未拼接），
// 便于调用方先用 NativeBlocksMetrics 计算规模再决定截断额度。
func RenderMessageBlocks(messages []model.Message, imageRefs []ImageRef, attachedImageIndex int) []string {
	return renderNativeBlocks(messages, imageRefs, attachedImageIndex)
}

func renderNativeBlocks(messages []model.Message, imageRefs []ImageRef, attachedImageIndex int) []string {
	cursor := 0
	var blocks []string
	for index, msg := range messages {
		role := strings.ToLower(string(msg.Role))
		var text string
		// 只有图片确实作为原生 image_id 附加（attachedImageIndex）时才不在文本里重复引用；
		// 若末尾跟了 tool/system 导致图片未作为 image_id 上传，仍保留图片占位，避免图片静默消失。
		if role == "user" && index != attachedImageIndex {
			text = textWithImageRefs(msg.Content, imageRefs, &cursor)
		} else {
			text = nativeTextOfMessage(msg)
		}
		if role == "tool" {
			callID := msg.ToolCallID
			if callID == "" {
				callID = "unknown"
			}
			blocks = append(blocks, fmt.Sprintf("[tool result for %s | the client already executed this call; the result is final and must not be re-run]\n%s", callID, text))
			continue
		}
		if role == "assistant" {
			if len(msg.ToolCalls) > 0 {
				var rendered []string
				for _, call := range msg.ToolCalls {
					args := call.Function.Arguments
					if args == "" {
						args = "{}"
					}
					name := call.Function.Name
					if name == "" {
						name = "tool"
					}
					rendered = append(rendered, name+"("+args+")")
				}
				blocks = append(blocks, "[assistant tool calls]\n"+strings.Join(rendered, "\n"))
				if text == "" {
					continue
				}
			}
			blocks = append(blocks, "[assistant]\n"+text)
			continue
		}
		blocks = append(blocks, "["+role+"]\n"+text)
	}
	return blocks
}

// NativeBlocksMetrics 返回过滤空白块并按 "\n\n" 拼接后的字符数与字节数，
// 与对拼接结果做 rune 计数/len 完全一致。
func NativeBlocksMetrics(blocks []string) (chars int, bytesLen int) {
	count := 0
	for _, block := range blocks {
		if strings.TrimSpace(block) == "" {
			continue
		}
		if count > 0 {
			chars += 2
			bytesLen += 2
		}
		chars += utf8.RuneCountInString(block)
		bytesLen += len(block)
		count++
	}
	return chars, bytesLen
}

// JoinNativeBlocks 过滤空白块后按 "\n\n" 拼接；limit > 0 时按字符数截断。
func JoinNativeBlocks(blocks []string, limit int) string {
	if limit > 0 {
		return truncateNativeBlocks(blocks, limit)
	}
	count := 0
	total := 0
	for _, block := range blocks {
		if strings.TrimSpace(block) == "" {
			continue
		}
		if count > 0 {
			total += 2
		}
		total += len(block)
		count++
	}
	if count == 0 {
		return ""
	}
	if count == 1 {
		for _, block := range blocks {
			if strings.TrimSpace(block) != "" {
				return block
			}
		}
	}
	var b strings.Builder
	b.Grow(total)
	first := true
	for _, block := range blocks {
		if strings.TrimSpace(block) == "" {
			continue
		}
		if !first {
			b.WriteString("\n\n")
		}
		b.WriteString(block)
		first = false
	}
	return b.String()
}

func runeLen(s string) int { return utf8.RuneCountInString(s) }

// prefixRunes 返回前 n 个字符；返回原字符串切片的子串，不复制内容。
func prefixRunes(s string, n int) string {
	if n <= 0 {
		return ""
	}
	count := 0
	for i := range s {
		if count == n {
			return s[:i]
		}
		count++
	}
	return s
}

// suffixRunes 返回后 n 个字符；返回原字符串切片的子串，不复制内容。
func suffixRunes(s string, n int) string {
	if n <= 0 {
		return ""
	}
	count := 0
	for i := len(s); i > 0; {
		_, size := utf8.DecodeLastRuneInString(s[:i])
		if size <= 0 {
			size = 1
		}
		i -= size
		count++
		if count == n {
			return s[i:]
		}
	}
	return s
}

func clipNativeBlock(block string, room int) string {
	const template = "\n...[omitted %d chars of this message]...\n"
	if room <= runeLen(fmt.Sprintf(template, 0))+64 {
		return ""
	}
	total := runeLen(block)
	if total <= room {
		return block
	}
	inner := room - 24
	headLen := int(float64(inner) * 0.7)
	tailLen := inner - headLen
	if headLen < 0 {
		headLen = 0
	}
	if tailLen < 0 {
		tailLen = 0
	}
	omitted := total - headLen - tailLen
	if omitted < 0 {
		omitted = 0
	}
	return prefixRunes(block, headLen) + fmt.Sprintf(template, omitted) + suffixRunes(block, tailLen)
}

func truncateNativeBlocks(blocks []string, limit int) string {
	filtered := make([]string, 0, len(blocks))
	for _, block := range blocks {
		if strings.TrimSpace(block) != "" {
			filtered = append(filtered, block)
		}
	}
	joined := strings.Join(filtered, "\n\n")
	if limit <= 0 || runeLen(joined) <= limit {
		return joined
	}
	marker := "...[history truncated]..."
	preserveBudget := 0
	if limit >= 200 {
		preserveBudget = limit / 5
		if preserveBudget > 6000 {
			preserveBudget = 6000
		}
	}
	bodyBudget := limit - preserveBudget
	headBudget := bodyBudget / 4
	var head []string
	used := 0
	for _, block := range filtered {
		cost := runeLen(block) + 2
		if used+cost > headBudget && len(head) > 0 {
			break
		}
		if cost > bodyBudget {
			break
		}
		head = append(head, block)
		used += cost
	}
	headChars := runeLen(strings.Join(head, "\n\n"))
	tailBudget := bodyBudget - headChars - runeLen(marker) - 4
	if tailBudget < 0 {
		tailBudget = 0
	}
	var tail []string
	var tailIdx []int
	used = 0
	for i := len(filtered) - 1; i >= len(head); i-- {
		block := filtered[i]
		cost := runeLen(block) + 2
		if used+cost <= tailBudget {
			tail = append(tail, block)
			tailIdx = append(tailIdx, i)
			used += cost
			continue
		}
		piece := clipNativeBlock(block, tailBudget-used)
		if piece != "" {
			tail = append(tail, piece)
			tailIdx = append(tailIdx, i)
		}
		// 不 break：单个大块放不下时继续尝试装入前面更小的块，避免整段尾部被连带丢弃。
	}
	for i, j := 0, len(tail)-1; i < j; i, j = i+1, j-1 {
		tail[i], tail[j] = tail[j], tail[i]
		tailIdx[i], tailIdx[j] = tailIdx[j], tailIdx[i]
	}
	// 被省略中段里的 user/system 指令与插话单独保留到 prompt 末尾，避免模型漏看用户中途要求。
	represented := make(map[int]bool, len(head)+len(tailIdx))
	for i := 0; i < len(head); i++ {
		represented[i] = true
	}
	for _, idx := range tailIdx {
		represented[idx] = true
	}
	var keep []string
	keepChars := 0
	for i, block := range filtered {
		if represented[i] {
			continue
		}
		if !strings.HasPrefix(block, "[user]\n") && !strings.HasPrefix(block, "[system]\n") && !strings.HasPrefix(block, "[developer]\n") {
			continue
		}
		piece := block
		if runeLen(piece) > 400 {
			piece = prefixRunes(piece, 399) + "…"
		}
		cost := runeLen(piece) + 2
		if keepChars+cost > preserveBudget {
			continue
		}
		keep = append(keep, piece)
		keepChars += cost
	}
	joinAll := func(t []string) string {
		parts := make([]string, 0, len(head)+len(t)+len(keep)+1)
		parts = append(parts, head...)
		if len(t) > 0 || len(head) > 0 {
			parts = append(parts, marker)
		}
		parts = append(parts, t...)
		parts = append(parts, keep...)
		return strings.Join(parts, "\n\n")
	}
	joined = joinAll(tail)
	for runeLen(joined) > limit && len(tail) > 0 {
		oldestLen := runeLen(tail[0])
		excess := runeLen(joined) - limit
		if oldestLen > excess+32 {
			tail[0] = prefixRunes(tail[0], oldestLen-excess-16) + "…"
		} else {
			tail = tail[1:]
		}
		joined = joinAll(tail)
	}
	return joined
}

func pendingIDsFor(session *NativeSession, id string) bool {
	for _, item := range session.Pending {
		if strValue(item["id"]) == id {
			return true
		}
	}
	return false
}

func pendingToolAnchor(messages []model.Message, pending []map[string]any) (int, bool) {
	pendingIDs := map[string]bool{}
	for _, item := range pending {
		if id := strValue(item["id"]); id != "" {
			pendingIDs[id] = true
		}
	}
	for i := len(messages) - 1; i >= 0; i-- {
		if strings.ToLower(string(messages[i].Role)) != "assistant" {
			continue
		}
		for _, call := range messages[i].ToolCalls {
			if pendingIDs[call.ID] {
				return i + 1, true
			}
		}
	}
	return 0, false
}

// PendingSessionBaseSig 在第 1 轮保存 pending 会话时计算基线签名：
// 本轮 assistant(tool_calls) 是模型输出、尚未出现在 req.Messages 中，因此拼接一条锚点 assistant 消息再计算。
func PendingSessionBaseSig(reqMessages []model.Message, pending []map[string]any) string {
	var calls []model.ToolCall
	for _, item := range pending {
		if id := strValue(item["id"]); id != "" {
			calls = append(calls, model.ToolCall{ID: id, Type: "function"})
		}
	}
	if len(calls) == 0 {
		return ""
	}
	echo := append(append([]model.Message(nil), reqMessages...), model.Message{Role: model.RoleAssistant, ToolCalls: calls})
	return PendingPrefixSig(echo, pending)
}

// PendingPrefixSig 计算发起 pending 工具调用的 assistant 锚点之前的非 system 消息 + 锚点 ToolCall IDs 哈希，
// 存于 pending 会话的 ChainSig（pending 会话不参与 resume，ChainSig 空闲），防止前缀被插入/改写后仍走纯 commit。
func PendingPrefixSig(messages []model.Message, pending []map[string]any) string {
	end, ok := pendingToolAnchor(messages, pending)
	if !ok || end <= 0 {
		return ""
	}
	anchorIdx := end - 1
	h := sha256.New()
	for _, msg := range messages[:anchorIdx] {
		role := strings.ToLower(strings.TrimSpace(string(msg.Role)))
		// system/developer/instructions 变更同样必须触发全量重放，否则纯 commit 会吞掉前缀里的系统插话。
		entry := struct {
			Role       string           `json:"r"`
			Text       string           `json:"t"`
			ToolCallID string           `json:"tc,omitempty"`
			ToolCalls  []model.ToolCall `json:"cs,omitempty"`
			Images     []string         `json:"im,omitempty"`
		}{Role: role, Text: nativeTextOfMessage(msg), ToolCallID: msg.ToolCallID, ToolCalls: msg.ToolCalls, Images: CollectImageURLs([]model.Message{msg})}
		raw, _ := json.Marshal(entry)
		h.Write(raw)
		h.Write([]byte{0})
	}
	var ids []string
	for _, c := range messages[anchorIdx].ToolCalls {
		ids = append(ids, c.ID)
	}
	raw, _ := json.Marshal(struct {
		AnchorIDs []string `json:"anchor_ids"`
	}{AnchorIDs: ids})
	h.Write(raw)
	return "pp1:" + hex.EncodeToString(h.Sum(nil))
}

// PendingToolResultMessages 返回本轮实际选中的 pending 工具结果消息（锚点之后、每个 callID 取第一条）。
// contents/failed/images 必须共用同一条消息，避免重复 ID 时正文与失败状态、截图拼自不同消息。
func PendingToolResultMessages(session *NativeSession, messages []model.Message) map[string]model.Message {
	out := map[string]model.Message{}
	if session == nil || len(session.Pending) == 0 {
		return out
	}
	start, ok := pendingToolAnchor(messages, session.Pending)
	if !ok {
		start = 0
	}
	pendingIDs := map[string]bool{}
	for _, item := range session.Pending {
		pendingIDs[strValue(item["id"])] = true
	}
	for _, msg := range messages[start:] {
		if strings.ToLower(string(msg.Role)) != "tool" {
			continue
		}
		callID := msg.ToolCallID
		if pendingIDs[callID] {
			if _, dup := out[callID]; dup {
				continue
			}
			out[callID] = msg
		}
	}
	return out
}

// PendingForMessages 只在发起 pending 调用的 assistant 消息之后窗口内匹配本轮要回灌的工具结果，
// 避免历史里旧轮或迟到重复的 tool 消息被误提到已推进的会话上。
func PendingForMessages(session *NativeSession, messages []model.Message) ([]map[string]any, map[string]string) {
	if session == nil || len(session.Pending) == 0 {
		return nil, nil
	}
	resultMsgs := PendingToolResultMessages(session, messages)
	contents := map[string]string{}
	for callID, msg := range resultMsgs {
		contents[callID] = nativeTextOfMessage(msg)
	}
	var matched []map[string]any
	for _, item := range session.Pending {
		callID := strValue(item["id"])
		if _, ok := contents[callID]; !ok {
			continue
		}
		copyItem := copyMapShallow(item)
		copyItem["agent_run_id"] = session.AgentRunID
		matched = append(matched, copyItem)
	}
	return matched, contents
}

func messageHasPayload(msg model.Message) bool {
	for _, part := range msg.Content {
		if strings.TrimSpace(part.Text) != "" {
			return true
		}
		if part.Type != "" && part.Type != "text" {
			return true
		}
	}
	return false
}

// HasFollowupInstruction 判断请求是否不适合直接 commit / tool_results 纯工具续接。
// 返回 true 表示存在插话、前缀不一致、锚点缺失或已声明工具结果未集齐，必须回退全量重放让模型看到完整上下文。
func HasFollowupInstruction(session *NativeSession, messages []model.Message, backMap map[string]string) bool {
	if session == nil || len(session.Pending) == 0 {
		return false
	}
	start, ok := pendingToolAnchor(messages, session.Pending)
	if !ok {
		if strings.HasPrefix(session.ChainSig, "pp1:") {
			// 有前缀基线的会话现在找不到发起 pending 的 assistant 锚点，说明历史被改写，不能盲 commit。
			return true
		}
		// 无前缀基线的旧会话：退化为从第一条匹配 tool 之后检查，并检查 tool 前最后一条 assistant 之后是否夹了 user 插话。
		start = len(messages)
		for i, msg := range messages {
			if strings.ToLower(string(msg.Role)) == "tool" && pendingIDsFor(session, msg.ToolCallID) {
				start = i
				break
			}
		}
		if start > 0 {
			lastAsst := -1
			for i := start - 1; i >= 0; i-- {
				if strings.ToLower(string(messages[i].Role)) == "assistant" {
					lastAsst = i
					break
				}
			}
			if lastAsst > 0 {
				for _, msg := range messages[lastAsst+1 : start] {
					if strings.ToLower(string(msg.Role)) != "tool" && !(strings.ToLower(string(msg.Role)) == "user" && !messageHasPayload(msg)) {
						return true
					}
				}
			}
		}
	} else if strings.HasPrefix(session.ChainSig, "pp1:") {
		if sig := PendingPrefixSig(messages, session.Pending); sig == "" || sig != session.ChainSig {
			return true
		}
	}
	pendingIDs := map[string]bool{}
	for _, item := range session.Pending {
		pendingIDs[strValue(item["id"])] = true
	}
	answered := map[string]bool{}
	for _, msg := range messages[start:] {
		role := strings.ToLower(string(msg.Role))
		if role == "tool" && pendingIDs[msg.ToolCallID] {
			answered[msg.ToolCallID] = true
			continue
		}
		if role == "user" && !messageHasPayload(msg) {
			continue
		}
		return true
	}
	for _, item := range session.Pending {
		id := strValue(item["id"])
		if answered[id] || strValue(item["name"]) == "" {
			continue
		}
		if backMap != nil && NativeIsClientTool(strValue(item["name"]), strValue(item["arguments"]), backMap, nil) {
			clientName, _ := NativeClientCall(strValue(item["name"]), strValue(item["arguments"]), backMap)
			if clientName != ViewImageName && clientName != ReadToolResultName {
				return true
			}
		}
	}
	return false
}

// StateIsFresh 判断会话状态是否还在 TTL 内。
func StateIsFresh(session *NativeSession, ttl int64) bool {
	if session == nil || ttl <= 0 {
		return true
	}
	if session.UpdatedAt <= 0 {
		return true
	}
	return time.Now().Unix()-session.UpdatedAt <= ttl
}

func BuiltinSubagentPending(pending []map[string]any) bool {
	for _, item := range pending {
		if _, ok := item["patch"]; ok {
			return true
		}
	}
	return false
}

func ViewImageEntry() map[string]any {
	return map[string]any{
		"name":         ViewImageName,
		"description":  "查看对话历史里的图片。参数 index 取自正文中的 [历史图片 #n]，只在需要确认历史图片内容时调用。",
		"input_schema": `{"type":"object","properties":{"index":{"type":"integer"}},"required":["index"]}`,
	}
}

func ReadToolResultEntry() map[string]any {
	return map[string]any{
		"name":         ReadToolResultName,
		"description":  "当某条工具结果因过长被截断（正文里有省略提示）时，按 offset/limit 分段读取该工具调用保存的完整结果。tool_call_id 取省略提示中的调用 id，offset 为字符偏移，limit 为本次最多返回的字符数（默认 4000）。",
		"input_schema": `{"type":"object","properties":{"tool_call_id":{"type":"string"},"offset":{"type":"integer"},"limit":{"type":"integer"}},"required":["tool_call_id"]}`,
	}
}

// NativeToolsForRequest 构造原生通道工具清单与回映。
func NativeToolsForRequest(tools []model.Tool, toolChoice *model.ToolChoice, useV5, hasImages bool) ([]map[string]any, map[string]string) {
	if toolChoice != nil && toolChoice.Mode == "none" {
		return nil, map[string]string{}
	}
	entries, backMap := ToolPayload(tools, toolChoice)
	haveName := make(map[string]bool, len(entries))
	for _, e := range entries {
		if n := strValue(e["name"]); n != "" {
			haveName[n] = true
		}
	}
	// 内建条目不进 backMap values（避免污染客户端声明工具集合导致内建工具漏放给客户端或误判 isClientTool）；
	// 不与客户端同名工具重复追加（NativeClientCall 自带 mcp_local_ 剥前缀回退，不依赖 backMap 也能回映内建名）。
	if hasImages && !haveName[ViewImageName] {
		entries = append(entries, ViewImageEntry())
	}
	if !useV5 && !haveName[ReadToolResultName] {
		entries = append(entries, ReadToolResultEntry())
	}
	return entries, backMap
}
