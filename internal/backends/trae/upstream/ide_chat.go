package upstream

import (
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/many-mouth/many-mouth/internal/core/model"
)

// ModelChannels 是支持带前缀的模型通道。
var ModelChannels = []string{"ide", "solo", "agent"}

// UpstreamError 表示上游 HTTP / 流式错误，实现 account 包需要的状态码/业务码接口。
type UpstreamError struct {
	Message      string
	Status       int
	AccountFault bool
	Code         string
}

func (e *UpstreamError) Error() string {
	if e == nil {
		return ""
	}
	return e.Message
}

func (e *UpstreamError) StatusCode() int {
	if e == nil {
		return 0
	}
	return e.Status
}

func (e *UpstreamError) ErrorCode() string {
	if e == nil {
		return ""
	}
	return e.Code
}

// ResolvedModel 是目录解析后的模型路由结果，别名指向 core/model.ResolvedModel，
// 避免 core 反向依赖具体后端。
type ResolvedModel = model.ResolvedModel

// SplitModelPrefix 把 ide-model / solo-model 拆成 (通道, 模型名)。
func SplitModelPrefix(name string) (string, string) {
	requested := strings.TrimSpace(name)
	lowered := strings.ToLower(requested)
	for _, ch := range ModelChannels {
		prefix := ch + "-"
		if strings.HasPrefix(lowered, prefix) && len(requested) > len(prefix) {
			return ch, strings.TrimSpace(requested[len(prefix):])
		}
	}
	return "", requested
}

// IsAutoResolved 判断解析结果是否为 Auto 自动选模型模式。
func IsAutoResolved(resolved *ResolvedModel) bool {
	if resolved == nil {
		return false
	}
	if flag, ok := resolved.Entry["is_auto"].(bool); ok && flag {
		return true
	}
	return strings.TrimSpace(resolved.ConfigName) == "" && strings.TrimSpace(resolved.ModelName) == ""
}

func autoResolvedModel(channel string) *ResolvedModel {
	channel = strings.ToLower(strings.TrimSpace(channel))
	switch channel {
	case "ide", "solo", "agent":
	default:
		channel = "ide"
	}
	return &ResolvedModel{
		RawChatFunction: "solo_agent", ConfigSource: 1, Channel: channel,
		Entry: map[string]any{"is_auto": true},
	}
}

// ResolveModel 在目录快照中解析模型 ID，规则参考 ide_chat.py resolve_model。
// 另支持显式 Auto 模式：模型名 "auto" / "ide-auto" / "solo-auto" / "agent-auto" / "trae-auto"。
func ResolveModel(catalog map[string]any, requested string, preferMax bool, channel string) *ResolvedModel {
	requested = strings.TrimSpace(requested)
	if requested == "" {
		return nil
	}
	if strings.HasPrefix(strings.ToLower(requested), "trae-") {
		rest := strings.TrimSpace(requested[len("trae-"):])
		if rest == "" {
			return nil
		}
		if strings.EqualFold(rest, "auto") {
			return autoResolvedModel(channel)
		}
		return resolveModelInChannel(catalog, rest, preferMax, "ide")
	}
	if prefixed, stripped := SplitModelPrefix(requested); prefixed != "" {
		channel = prefixed
		requested = stripped
	} else if channel == "" {
		if strings.EqualFold(requested, "auto") {
			channel = "ide"
		} else {
			return nil
		}
	}
	if strings.EqualFold(requested, "auto") {
		return autoResolvedModel(channel)
	}
	return resolveModelInChannel(catalog, requested, preferMax, channel)
}

func resolveModelInChannel(catalog map[string]any, requested string, preferMax bool, channel string) *ResolvedModel {
	channel = strings.ToLower(strings.TrimSpace(channel))
	validChannel := false
	for _, ch := range ModelChannels {
		if ch == channel {
			validChannel = true
			break
		}
	}
	if !validChannel || requested == "" {
		return nil
	}
	lower := strings.ToLower(requested)
	if strings.HasSuffix(lower, "__max") {
		preferMax = true
		requested = requested[:len(requested)-len("__max")]
		lower = strings.ToLower(requested)
	} else if strings.HasSuffix(lower, ":1m") || strings.HasSuffix(lower, "-1m") {
		preferMax = true
		requested = requested[:len(requested)-3]
		lower = strings.ToLower(requested)
	}
	if catalog == nil {
		return nil
	}
	groups, _ := catalog["groups"].(map[string]any)
	lookupChannel := channel
	if lookupChannel == "agent" {
		lookupChannel = "solo"
	}
	group, _ := groups[lookupChannel].(map[string]any)
	if group == nil {
		return nil
	}
	entries, _ := group["models"].([]any)
	var matches []map[string]any
	for _, raw := range entries {
		entry, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if strings.ToLower(stringField(entry, "config_name")) == lower {
			matches = append(matches, entry)
		}
	}
	if len(matches) == 0 {
		for _, raw := range entries {
			entry, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			if strings.ToLower(stringField(entry, "display_name")) == lower {
				matches = append(matches, entry)
			}
		}
	}
	type candidate struct {
		entry     map[string]any
		providers []string
	}
	var candidates []candidate
	for _, entry := range matches {
		providers := stringSlice(entry["provider_models"])
		if len(providers) == 0 {
			continue
		}
		candidates = append(candidates, candidate{entry: entry, providers: providers})
	}
	if preferMax {
		for _, item := range candidates {
			selected := ""
			for _, p := range item.providers {
				if strings.HasSuffix(strings.ToLower(p), "__max") {
					selected = p
					break
				}
			}
			if selected != "" {
				return buildResolved(channel, item.entry, selected, requested, preferMax)
			}
		}
	}
	for _, item := range candidates {
		selected := ""
		for _, p := range item.providers {
			if strings.HasSuffix(strings.ToLower(p), "__dev") {
				selected = p
				break
			}
		}
		if selected == "" {
			selected = item.providers[0]
		}
		return buildResolved(channel, item.entry, selected, requested, preferMax)
	}
	return nil
}

func buildResolved(channel string, entry map[string]any, selected, requested string, preferMax bool) *ResolvedModel {
	functions := stringSlice(entry["functions"])
	function := ""
	if len(functions) > 0 {
		function = functions[0]
	} else if channel == "ide" {
		function = "chat_v3"
	} else {
		function = "solo_agent"
	}
	if channel == "solo" && slices.Contains(functions, "solo_agent") {
		function = "solo_agent"
	}
	if channel == "agent" {
		function = "solo_agent"
	}
	configName := stringField(entry, "config_name")
	if configName == "" {
		configName = requested
	}
	configSource := intField(entry, "config_source")
	if configSource == 0 {
		configSource = 1
	}
	return &ResolvedModel{
		ConfigName:      configName,
		ModelName:       selected,
		RawChatFunction: function,
		ConfigSource:    configSource,
		Endpoint:        channel,
		Channel:         channel,
		MaxModeApplied:  preferMax && strings.HasSuffix(strings.ToLower(selected), "__max"),
		Entry:           entry,
	}
}

type textHistoryRatioEntry struct {
	ratio   float64
	updated time.Time
}

var textHistoryRatios = struct {
	sync.Mutex
	items map[string]textHistoryRatioEntry
}{items: map[string]textHistoryRatioEntry{}}

const maxTextHistoryRatios = 1024

// TextHistoryRatioFor 返回会话上次实测的字符/token 比例。
func TextHistoryRatioFor(key string) (float64, string) {
	if key == "" {
		return textHistoryRatioDefault, "default"
	}
	textHistoryRatios.Lock()
	defer textHistoryRatios.Unlock()
	entry, ok := textHistoryRatios.items[key]
	if ok {
		if time.Since(entry.updated) <= textHistoryRatioTTL {
			return entry.ratio, "measured"
		}
		delete(textHistoryRatios.items, key)
	}
	return textHistoryRatioDefault, "default"
}

// RememberTextHistoryRatio 记录一轮整段重放的字符/token 实测比例。
func RememberTextHistoryRatio(key string, promptChars, promptTokens int) {
	if key == "" || promptChars <= 0 || promptTokens <= 0 {
		return
	}
	ratio := float64(promptChars) / float64(promptTokens)
	if ratio < textHistoryRatioMin {
		ratio = textHistoryRatioMin
	}
	if ratio > textHistoryRatioMax {
		ratio = textHistoryRatioMax
	}
	now := time.Now()
	textHistoryRatios.Lock()
	defer textHistoryRatios.Unlock()
	for k, entry := range textHistoryRatios.items {
		if now.Sub(entry.updated) > textHistoryRatioTTL {
			delete(textHistoryRatios.items, k)
		}
	}
	if _, exists := textHistoryRatios.items[key]; !exists && len(textHistoryRatios.items) >= maxTextHistoryRatios {
		var oldestKey string
		var oldest time.Time
		for k, entry := range textHistoryRatios.items {
			if oldestKey == "" || entry.updated.Before(oldest) {
				oldestKey = k
				oldest = entry.updated
			}
		}
		if oldestKey != "" {
			delete(textHistoryRatios.items, oldestKey)
		}
	}
	textHistoryRatios.items[key] = textHistoryRatioEntry{ratio: ratio, updated: now}
}

const (
	textHistoryRatioDefault = 1.6
	textHistoryRatioMin     = 1.2
	textHistoryRatioMax     = 4.0
	textHistoryRatioTTL     = 6 * time.Hour
	historyImageTokens      = 1600
)

// Translator 把上游 SSE 事件翻译成统一 ChatEvent。
type Translator struct {
	finishReason      string
	sawDone           bool
	reasoningEmitted  bool
	Tools             []model.Tool
	ToolChoice        string
	ParallelToolCalls *bool
	ToolFilter        *ToolBlockFilter

	// 以下对齐 OpenAIStreamTranslator 的工具/思考处理配置。
	ReasoningAsContent   bool
	StrictToolArgs       bool
	ToolsExpected        bool
	ToolsRequired        bool
	StreamToolArgs       bool
	ToolSchemas          map[string]map[string]any
	reasoning            TextAccumulator
	response             TextAccumulator
	visible              string
	emittedText          string
	calls                []map[string]any
	callKeys             map[string]bool
	signatureIDs         map[string]map[string]bool
	nativeCallIDs        map[string]bool
	callIndex            map[string]int
	nextCallIndex        int
	openedCalls          map[string]bool
	emittedCallIndexes   map[int]bool
	streamCalls          map[string]*streamCallRecord
	emittedContent       bool
	droppedTruncatedCall bool
	invalidToolArguments bool
	bareCallAttempt      bool
	contentFiltered      bool
	queueContinue        bool
	queueSeen            bool
	stateInited          bool
	finalized            bool
}

func (t *Translator) initState() {
	if t.stateInited {
		return
	}
	t.stateInited = true
	if t.ToolSchemas == nil {
		t.ToolSchemas = map[string]map[string]any{}
	}
	if t.ToolsExpected && t.ToolFilter == nil {
		t.ToolFilter = NewToolBlockFilter(true)
	}
	if t.callKeys == nil {
		t.callKeys = map[string]bool{}
	}
	if t.signatureIDs == nil {
		t.signatureIDs = map[string]map[string]bool{}
	}
	if t.nativeCallIDs == nil {
		t.nativeCallIDs = map[string]bool{}
	}
	if t.callIndex == nil {
		t.callIndex = map[string]int{}
	}
	if t.openedCalls == nil {
		t.openedCalls = map[string]bool{}
	}
	if t.emittedCallIndexes == nil {
		t.emittedCallIndexes = map[int]bool{}
	}
	if t.streamCalls == nil {
		t.streamCalls = map[string]*streamCallRecord{}
	}
}

func (t *Translator) emitVisible(fragment string) []model.ChatEvent {
	t.initState()
	if t.ToolFilter == nil {
		if fragment == "" {
			return nil
		}
		t.emittedContent = true
		return []model.ChatEvent{{Type: model.EventTextDelta, Text: fragment}}
	}
	if fragment != "" {
		t.response.AddDelta(fragment)
	}
	visible, newCalls := t.ToolFilter.Feed(t.response.Text, false)
	var out []model.ChatEvent
	if delta := textDelta(t.visible, visible); delta != "" {
		out = append(out, model.ChatEvent{Type: model.EventTextDelta, Text: delta})
		t.emittedContent = true
	}
	t.visible = visible
	for _, call := range newCalls {
		out = append(out, t.addExpanded(call.Name, call.Arguments, "")...)
	}
	return out
}

func textDelta(previous, current string) string {
	if current == previous {
		return ""
	}
	if strings.HasPrefix(current, previous) {
		return current[len(previous):]
	}
	if strings.HasPrefix(previous, current) {
		return ""
	}
	limit := len(previous)
	if len(current) < limit {
		limit = len(current)
	}
	common := 0
	for common < limit && previous[common] == current[common] {
		common++
	}
	return current[common:]
}

func (t *Translator) toolCallID(index int, name string, arguments any) string {
	payload, _ := json.Marshal(arguments)
	sum := sha1.Sum([]byte(fmt.Sprintf("chatcmpl-trae:%d:%s:%s", index, name, string(payload))))
	return "call_" + hex.EncodeToString(sum[:])[:24]
}

func (t *Translator) assignIndex(callID string) int {
	t.initState()
	if idx, ok := t.callIndex[callID]; ok {
		return idx
	}
	idx := t.nextCallIndex
	t.nextCallIndex++
	if callID != "" {
		t.callIndex[callID] = idx
	}
	return idx
}

func (t *Translator) addCall(name string, arguments any, callID string) []model.ChatEvent {
	t.initState()
	name = strings.TrimSpace(name)
	if name == "" {
		return nil
	}
	var out []model.ChatEvent
	for _, item := range t.expandCalls(name, arguments) {
		itemName, itemArgs := item.name, item.arguments
		schema, hasSchema := t.ToolSchemas[itemName]
		if hasSchema {
			normalized, err := NormalizeToolArguments(itemName, itemArgs, schema, t.StrictToolArgs)
			if err != nil {
				t.invalidToolArguments = true
				continue
			}
			itemArgs = normalized
		} else if _, ok := itemArgs.(map[string]any); !ok {
			itemArgs = map[string]any{"value": itemArgs}
		}
		argsMap, _ := itemArgs.(map[string]any)
		payload, _ := json.Marshal(map[string]any{"name": itemName, "arguments": argsMap})
		key := string(payload)
		if callID != "" {
			ids := t.signatureIDs[key]
			if ids == nil {
				ids = map[string]bool{}
				t.signatureIDs[key] = ids
			}
			if ids[callID] || t.callKeys[key] {
				continue
			}
			ids[callID] = true
		} else {
			if t.callKeys[key] || t.signatureIDs[key] != nil {
				continue
			}
			t.callKeys[key] = true
		}
		id := callID
		if id == "" {
			id = t.toolCallID(len(t.calls), itemName, argsMap)
		}
		rawArgs, _ := json.Marshal(argsMap)
		call := map[string]any{
			"id": id, "type": "function",
			"function": map[string]any{"name": itemName, "arguments": string(rawArgs)},
		}
		t.calls = append(t.calls, call)
		idxPos := len(t.calls) - 1
		if t.emittedCallIndexes[idxPos] {
			continue
		}
		t.emittedCallIndexes[idxPos] = true
		idx := t.assignIndex(id)
		if t.openedCalls[id] {
			out = append(out, model.ChatEvent{Type: model.EventToolCallDelta, ToolCall: &model.ToolCallDelta{
				Index: idx, Arguments: string(rawArgs), Done: true,
			}})
		} else {
			out = append(out, model.ChatEvent{Type: model.EventToolCallDelta, ToolCall: &model.ToolCallDelta{
				Index: idx, ID: id, Name: itemName, Arguments: string(rawArgs), Done: true,
			}})
		}
	}
	return out
}

type expandedCall struct {
	name      string
	arguments any
}

func (t *Translator) expandCalls(name string, arguments any) []expandedCall {
	t.initState()
	if len(t.ToolSchemas) == 0 {
		if !t.ToolsExpected {
			return nil
		}
		return []expandedCall{{name: name, arguments: arguments}}
	}
	if _, ok := t.ToolSchemas[name]; ok {
		return []expandedCall{{name: name, arguments: arguments}}
	}
	lowered := strings.ToLower(name)
	if lowered == "multi_tool_use.parallel" || lowered == "multi_tool_use" || lowered == "parallel" {
		src, _ := arguments.(map[string]any)
		uses := src["tool_uses"]
		if s, ok := uses.(string); ok {
			var parsed any
			if decodeJSONUseNumber([]byte(s), &parsed) == nil {
				uses = parsed
			}
		}
		var expanded []expandedCall
		if list, ok := uses.([]any); ok {
			for _, raw := range list {
				item, ok := raw.(map[string]any)
				if !ok {
					continue
				}
				recipient := firstString(item, "recipient_name", "name", "tool_name")
				if idx := strings.LastIndex(recipient, "."); idx >= 0 {
					recipient = recipient[idx+1:]
				}
				if _, ok := t.ToolSchemas[recipient]; !ok {
					continue
				}
				params := item["parameters"]
				if params == nil {
					params = item["arguments"]
				}
				if params == nil {
					params = map[string]any{}
				}
				expanded = append(expanded, expandedCall{name: recipient, arguments: params})
			}
		}
		if len(expanded) > 0 {
			return expanded
		}
	}
	for key := range t.ToolSchemas {
		if strings.ToLower(key) == lowered {
			return []expandedCall{{name: key, arguments: arguments}}
		}
	}
	return nil
}

func (t *Translator) addExpanded(name string, arguments any, callID string) []model.ChatEvent {
	t.initState()
	var out []model.ChatEvent
	expanded := t.expandCalls(name, arguments)
	for i, item := range expanded {
		subID := callID
		if callID != "" && len(expanded) > 1 {
			// multi_tool_use.parallel 展开多个子调用时必须使用各自独立的 ID，避免共用 Index/ID 串参数。
			subID = fmt.Sprintf("%s_%d", callID, i+1)
		}
		out = append(out, t.addCall(item.name, item.arguments, subID)...)
	}
	return out
}

func (t *Translator) callsFromReasoning() ([]ParsedToolCall, bool) {
	scanner := NewToolBlockFilter(true)
	_, calls := scanner.Feed(t.reasoning.Text, true)
	_, fenced, suspicious := RecoverFencedJSONCalls(t.reasoning.Text, t.ToolSchemas)
	recovered := append(calls, fenced...)
	if len(t.ToolSchemas) > 0 {
		var filtered []ParsedToolCall
		for _, call := range recovered {
			if _, ok := t.ToolSchemas[call.Name]; ok {
				filtered = append(filtered, call)
			}
		}
		recovered = filtered
	}
	return recovered, suspicious
}

func nonAccountAPIError(status int, code, message string) *model.APIError {
	err := model.NewAPIError(status, code, message)
	fault := false
	err.AccountFault = &fault
	return err
}

func (t *Translator) computeFinishReason() string {
	finish := t.finishReason
	if len(t.calls) > 0 {
		finish = "tool_calls"
	} else if t.contentFiltered {
		finish = "content_filter"
	} else if finish == "" {
		finish = "stop"
	}
	switch finish {
	case "stop", "length", "content_filter", "tool_calls":
	default:
		finish = "stop"
	}
	if finish == "stop" && (t.droppedTruncatedCall || t.bareCallAttempt || t.invalidToolArguments) {
		finish = "length"
	}
	return finish
}

// IsFinalized 返回收尾事件是否已产出。
func (t *Translator) IsFinalized() bool { return t.finalized }

// Finalize 在流结束时收尾；未收到 done 会按错误产出，不再强制伪造 done。
func (t *Translator) Finalize() []model.ChatEvent { return t.finalizeEvents() }

// FeedEvent 处理事件名和已解析 JSON 数据，供原生适配层复用。
func (t *Translator) FeedEvent(rawName string, data map[string]any) []model.ChatEvent {
	t.initState()
	if data == nil {
		return nil
	}
	name := strings.ReplaceAll(strings.ToLower(strings.TrimSpace(rawName)), "-", "_")
	switch name {
	case "error":
		return []model.ChatEvent{{Type: model.EventError, Err: ErrorFromPayload(data)}}
	case "token_usage":
		raw := data["usage"]
		if raw == nil {
			raw = data
		}
		if usage := MapUsage(raw); usage != nil {
			return []model.ChatEvent{{Type: model.EventUsage, Usage: usage}}
		}
		return nil
	case "done", "workflow_finish", "turn_completion":
		t.sawDone = true
		if reason, ok := data["finish_reason"].(string); ok && reason != "" {
			t.finishReason = normalizeFinishReason(reason)
		}
		return t.finalizeEvents()
	case "text_delta":
		delta := stringField(data, "delta")
		if delta == "" {
			delta = stringField(data, "text")
		}
		if delta != "" {
			return t.emitVisible(delta)
		}
		return nil
	case "reasoning_delta":
		delta := stringField(data, "delta")
		if delta == "" {
			delta = stringField(data, "text")
		}
		if delta != "" {
			t.reasoning.AddDelta(delta)
			t.reasoningEmitted = true
			return []model.ChatEvent{{Type: model.EventReasoningDelta, Reasoning: delta}}
		}
		return nil
	case "thought":
		fragment := firstString(data, "thought", "reasoning_content", "content", "text")
		if fragment != "" {
			var delta string
			if strings.HasPrefix(fragment, t.reasoning.Text) {
				delta = t.reasoning.Add(fragment)
			} else {
				delta = t.reasoning.AddDelta(fragment)
			}
			if delta != "" {
				t.reasoningEmitted = true
				return []model.ChatEvent{{Type: model.EventReasoningDelta, Reasoning: delta}}
			}
		}
		return nil
	case "output":
		return t.feedOutput(data)
	case "extra_info":
		return t.feedExtraInfo(data)
	case "request_wait_in_queue":
		t.queueSeen = true
		ev := model.ChatEvent{Type: model.EventQueueWait}
		if pos, ok := toInt(data["position"]); ok && pos > 0 {
			ev.QueuePosition = pos
		}
		if wait, ok := toInt(data["wait_seconds"]); ok && wait > 0 {
			ev.QueueWaitSeconds = wait
		}
		return []model.ChatEvent{ev}
	case "queue_continue":
		t.queueContinue = true
		t.queueSeen = true
		return []model.ChatEvent{{Type: model.EventQueueContinue}}
	case "content_security":
		t.contentFiltered = true
		return nil
	case "tool_call_start":
		return t.openCall(data)
	case "tool_call_delta":
		t.streamCallDelta(data)
		return nil
	case "tool_call_params":
		return t.streamCallParams(data)
	case "tool_call_done":
		return t.streamCallDone(data)
	case "tool_call":
		return t.nativeCalls(data)
	default:
		return nil
	}
}

func (t *Translator) feedOutput(data map[string]any) []model.ChatEvent {
	var events []model.ChatEvent
	phase := strings.ToLower(stringField(data, "phase"))
	fragment := stringField(data, "response")
	if fragment != "" {
		switch phase {
		case "thinking", "reasoning", "thought", "analysis":
			t.reasoning.AddDelta(fragment)
			t.reasoningEmitted = true
			events = append(events, model.ChatEvent{Type: model.EventReasoningDelta, Reasoning: fragment})
		default:
			events = append(events, t.emitVisible(fragment)...)
		}
	}
	if reasoning := stringField(data, "reasoning_content"); reasoning != "" {
		t.reasoning.AddDelta(reasoning)
		t.reasoningEmitted = true
		events = append(events, model.ChatEvent{Type: model.EventReasoningDelta, Reasoning: reasoning})
	}
	events = append(events, t.nativeCalls(data)...)
	if raw, ok := data["usage"]; ok && raw != nil {
		if usage := MapUsage(raw); usage != nil {
			events = append(events, model.ChatEvent{Type: model.EventUsage, Usage: usage})
		}
	}
	return events
}

func (t *Translator) feedExtraInfo(data map[string]any) []model.ChatEvent {
	if t.reasoning.Text != "" {
		return nil
	}
	content := stringField(data, "content")
	if strings.TrimSpace(content) == "" {
		return nil
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(content), &parsed); err != nil || parsed == nil {
		return nil
	}
	reasoning := stringField(parsed, "reasoning_content")
	if reasoning == "" {
		return nil
	}
	t.reasoning.Text = reasoning
	t.reasoningEmitted = true
	return []model.ChatEvent{{Type: model.EventReasoningDelta, Reasoning: reasoning}}
}

func (t *Translator) nativeCalls(data map[string]any) []model.ChatEvent {
	var rawList []any
	switch list := data["tool_calls"].(type) {
	case []any:
		rawList = list
	case []map[string]any:
		for _, item := range list {
			rawList = append(rawList, item)
		}
	}
	if len(rawList) == 0 {
		if info, ok := data["tool_call_info"].(map[string]any); ok {
			rawList = []any{info}
		}
	}
	if len(rawList) == 0 {
		return nil
	}
	var out []model.ChatEvent
	for _, raw := range rawList {
		item, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		function, ok := item["function"].(map[string]any)
		if !ok {
			function = item
		}
		name := callFieldName(item, function)
		if name == "" {
			continue
		}
		arguments := callFieldArguments(item, function)
		if s, ok := arguments.(string); ok {
			dec := json.NewDecoder(strings.NewReader(s))
			dec.UseNumber()
			var parsed any
			if dec.Decode(&parsed) == nil {
				arguments = parsed
			}
		}
		callID := firstString(item, "id", "tool_call_id", "toolCallId")
		if callID != "" {
			if t.nativeCallIDs[callID] {
				continue
			}
			t.nativeCallIDs[callID] = true
		}
		out = append(out, t.addExpanded(name, arguments, callID)...)
	}
	return out
}

func (t *Translator) finalizeEvents() []model.ChatEvent {
	if t.finalized {
		return nil
	}
	t.finalized = true
	t.initState()
	var out []model.ChatEvent
	var newCalls []ParsedToolCall
	if t.ToolFilter != nil {
		visible, calls := t.ToolFilter.Feed(t.response.Text, true)
		newCalls = append(newCalls, calls...)
		if delta := textDelta(t.visible, visible); delta != "" {
			out = append(out, model.ChatEvent{Type: model.EventTextDelta, Text: delta})
			t.emittedContent = true
		}
		t.visible = visible
		if incomplete := t.ToolFilter.Incomplete; incomplete != "" {
			if salvaged := ParseToolBlock(incomplete); len(salvaged) > 0 {
				newCalls = append(newCalls, salvaged...)
			} else if strings.Contains(incomplete, "{") || len(incomplete) >= 8 {
				t.droppedTruncatedCall = true
			}
		}
		if native := t.ToolFilter.NativeIncomplete; native != "" {
			salvaged := ParseJSONToolCalls(native)
			if len(salvaged) == 0 {
				salvaged = SalvageNativeXML(native)
			}
			if len(salvaged) > 0 {
				newCalls = append(newCalls, salvaged...)
			} else if t.ToolFilter.NativeTruncated || strings.Contains(native, "{") || LooksLikeCallAttempt(native) {
				t.droppedTruncatedCall = true
			} else {
				if native != "" {
					out = append(out, model.ChatEvent{Type: model.EventTextDelta, Text: native})
					t.emittedContent = true
					t.visible += native
				}
			}
		}
	}
	cleanVisible, fenced, suspicious := RecoverFencedJSONCalls(t.visible, t.ToolSchemas)
	if fenced != nil {
		newCalls = append(newCalls, fenced...)
	}
	if suspicious {
		t.bareCallAttempt = true
	}
	t.visible = cleanVisible
	if t.ToolsExpected && len(t.calls) == 0 && strings.TrimSpace(t.reasoning.Text) != "" {
		reasoningCalls, reasoningSuspicious := t.callsFromReasoning()
		if len(reasoningCalls) > 0 {
			newCalls = append(newCalls, reasoningCalls...)
		}
		if reasoningSuspicious {
			t.bareCallAttempt = true
		}
	}
	for _, call := range newCalls {
		out = append(out, t.addExpanded(call.Name, call.Arguments, "")...)
	}
	if !t.sawDone {
		if t.contentFiltered {
			// 内容被上游安全过滤：允许按已有事件正常收尾
		} else if t.queueContinue {
			out = append(out, model.ChatEvent{Type: model.EventError, Truncated: t.droppedTruncatedCall, Err: nonAccountAPIError(http.StatusServiceUnavailable, "queued", "upstream requested a queued retry before completing the turn")})
			return out
		} else {
			out = append(out, model.ChatEvent{Type: model.EventError, Truncated: t.droppedTruncatedCall, Err: model.NewAPIError(http.StatusBadGateway, "stream_incomplete", "upstream stream ended before the done event")})
			return out
		}
	}
	if t.ToolsRequired && len(t.calls) == 0 {
		out = append(out, model.ChatEvent{Type: model.EventError, Truncated: t.droppedTruncatedCall, Err: nonAccountAPIError(http.StatusBadGateway, "tool_required", "model did not call a required tool")})
		return out
	}
	if t.ReasoningAsContent && len(t.calls) == 0 && !t.emittedContent && !t.contentFiltered && strings.TrimSpace(t.reasoning.Text) != "" {
		if t.ToolsExpected {
			out = append(out, model.ChatEvent{Type: model.EventError, Truncated: t.droppedTruncatedCall, Err: nonAccountAPIError(http.StatusBadGateway, "reasoning_only", "model returned reasoning but no tool call")})
			return out
		}
		if t.reasoning.Text != "" {
			out = append(out, model.ChatEvent{Type: model.EventTextDelta, Text: t.reasoning.Text})
			t.visible = t.reasoning.Text
			t.emittedContent = true
		}
	}
	if (t.droppedTruncatedCall || t.invalidToolArguments) && len(t.calls) == 0 && !t.emittedContent && !t.contentFiltered {
		msg := "tool call output was truncated before completion"
		if !t.droppedTruncatedCall {
			msg = "model returned a tool call with invalid arguments"
		}
		out = append(out, model.ChatEvent{Type: model.EventError, Truncated: t.droppedTruncatedCall, Err: nonAccountAPIError(http.StatusBadGateway, "tool_call_failed", msg)})
		return out
	}
	if t.bareCallAttempt && len(t.calls) == 0 && !t.emittedContent && !t.contentFiltered {
		out = append(out, model.ChatEvent{Type: model.EventError, Truncated: t.droppedTruncatedCall, Err: nonAccountAPIError(http.StatusBadGateway, "unrecognized_tool_call", "model returned an unrecognized tool call")})
		return out
	}
	if t.ToolsExpected && len(t.calls) == 0 && !t.emittedContent && !t.reasoningEmitted && !t.contentFiltered {
		out = append(out, model.ChatEvent{Type: model.EventError, Truncated: t.droppedTruncatedCall, Err: nonAccountAPIError(http.StatusBadGateway, "empty_response", "model returned neither text nor a tool call")})
		return out
	}
	out = append(out, model.ChatEvent{Type: model.EventFinish, FinishReason: t.computeFinishReason(), Truncated: t.droppedTruncatedCall})
	return out
}

func normalizeFinishReason(reason string) string {
	reason = strings.ToLower(strings.TrimSpace(reason))
	switch reason {
	case "max_tokens", "max_output_tokens", "model_output_truncated":
		return "length"
	case "stop", "length", "content_filter", "tool_calls":
		return reason
	default:
		return "stop"
	}
}

// MapUsage 把上游多种用量结构归一为 model.Usage（参考 ide_chat.py map_usage）。
func MapUsage(raw any) *model.Usage {
	usage, ok := raw.(map[string]any)
	if !ok || usage == nil {
		// V5 适配层会传 map[string]int，先转成 map[string]any 再解析。
		if typed, isInts := raw.(map[string]int); isInts && len(typed) > 0 {
			usage = make(map[string]any, len(typed))
			for key, value := range typed {
				usage[key] = value
			}
			ok = true
		}
	}
	if !ok || usage == nil {
		return nil
	}
	for i := 0; i < 3; i++ {
		var nested map[string]any
		for _, key := range []string{"usage", "token_usage", "tokenUsage", "metrics", "data"} {
			if v, ok := usage[key].(map[string]any); ok {
				nested = v
				break
			}
		}
		if nested == nil {
			break
		}
		usage = nested
	}
	prompt, okPrompt := firstInt(usage, "prompt_tokens", "input_tokens")
	completion, okCompletion := firstInt(usage, "completion_tokens", "output_tokens")
	if !okPrompt && !okCompletion {
		// 至少存在 total_tokens 也认。
		if _, okTotal := toInt(usage["total_tokens"]); !okTotal {
			return nil
		}
	}
	total, okTotal := toInt(usage["total_tokens"])
	if !okTotal || total == 0 {
		total = prompt + completion
	}
	out := &model.Usage{
		PromptTokens:     prompt,
		CompletionTokens: completion,
		TotalTokens:      total,
	}
	if n, ok := toInt(usage["reasoning_tokens"]); ok && n > 0 {
		out.ReasoningTokens = n
	}
	for _, key := range []string{"cache_creation_input_tokens", "cache_creation_tokens"} {
		if n, ok := toInt(usage[key]); ok && n > 0 {
			out.CacheCreationTokens = n
			break
		}
	}
	for _, key := range []string{
		"cache_read_input_tokens", "cache_read_tokens", "cache_read_token",
		"prompt_cache_hit_tokens", "cached_tokens",
	} {
		if n, ok := toInt(usage[key]); ok && n > 0 {
			out.CachedTokens = n
			break
		}
	}
	if out.CachedTokens == 0 {
		for _, holder := range []string{"prompt_tokens_details", "input_tokens_details"} {
			if nested, ok := usage[holder].(map[string]any); ok {
				if n, ok := toInt(nested["cached_tokens"]); ok && n > 0 {
					out.CachedTokens = n
					break
				}
			}
		}
	}
	return out
}

var (
	embeddedStatusRe = regexp.MustCompile(`(?i)error code[:\s]+(\d{3})`)
	requestCodes     = map[string]bool{"400": true, "4001": true, "4023": true, "1005": true, "413": true}
	busyCodes        = map[string]bool{"991210": true, "9090": true, "5200000": true, "5900002": true}
	requestMarkers   = []string{
		"param is invalid", "invalid param", "invalidparameter",
		"invalid_parameter", "invalid_request_error", "model is unknown",
		"config item is empty", "failed to select model", "model service is unavailable",
	}
)

// ErrorFromPayload 把上游 error 事件转成统一 APIError（分类参考 openai_routes.py）。
func ErrorFromPayload(data map[string]any) *model.APIError {
	code := codeString(data["code"])
	message := stringField(data, "message")
	if message == "" {
		switch errVal := data["error"].(type) {
		case string:
			message = errVal
		case map[string]any:
			message = stringField(errVal, "message")
		}
	}
	if message == "" {
		message = "upstream error"
	}
	if code != "" {
		message = fmt.Sprintf("%s (code %s)", message, code)
	}
	status := classifyUpstreamError(code, message)
	err := model.NewAPIError(status, code, message)
	fault := ErrorIsAccountFault(code, message)
	err.AccountFault = &fault
	return err
}

func classifyUpstreamError(code, message string) int {
	code = strings.TrimSpace(code)
	lowerMsg := strings.ToLower(message)
	if IsContextLengthExceeded(code, message) || IsMessageTooLong(code, message) {
		return http.StatusBadRequest
	}
	if IsModelServiceUnavailable(code, message) {
		return http.StatusServiceUnavailable
	}
	switch code {
	case "401", "403":
		if n, err := strconv.Atoi(code); err == nil {
			return n
		}
	case "1001", "1002", "20403", "20324", "20101", "20315", "20125", "20126", "20401":
		return http.StatusUnauthorized
	case "429", "4011":
		return http.StatusTooManyRequests
	}
	if requestCodes[code] {
		return http.StatusBadRequest
	}
	for _, marker := range requestMarkers {
		if strings.Contains(lowerMsg, marker) {
			return http.StatusBadRequest
		}
	}
	if m := embeddedStatusRe.FindStringSubmatch(lowerMsg); len(m) == 2 {
		if status, err := strconv.Atoi(m[1]); err == nil {
			if status >= http.StatusBadRequest && status < http.StatusInternalServerError && status != http.StatusUnauthorized && status != http.StatusForbidden && status != http.StatusRequestTimeout && status != http.StatusTooManyRequests {
				return http.StatusBadRequest
			}
			if status == http.StatusUnauthorized || status == http.StatusForbidden || status == http.StatusTooManyRequests {
				return status
			}
		}
	}
	if busyCodes[code] {
		return http.StatusServiceUnavailable
	}
	return http.StatusBadGateway
}

func stringField(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	if v, ok := m[key].(string); ok {
		return v
	}
	return ""
}

func firstString(m map[string]any, keys ...string) string {
	for _, key := range keys {
		if v := stringField(m, key); v != "" {
			return v
		}
	}
	return ""
}

func stringSlice(v any) []string {
	list, ok := v.([]any)
	if !ok {
		if ss, ok := v.([]string); ok {
			return append([]string(nil), ss...)
		}
		return nil
	}
	out := make([]string, 0, len(list))
	for _, item := range list {
		if s, ok := item.(string); ok && s != "" {
			out = append(out, s)
		}
	}
	return out
}

func intField(m map[string]any, key string) int {
	if n, ok := toInt(m[key]); ok {
		return n
	}
	return 0
}

func firstInt(m map[string]any, keys ...string) (int, bool) {
	for _, key := range keys {
		if n, ok := toInt(m[key]); ok {
			return n, true
		}
	}
	return 0, false
}

func toInt(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case int64:
		return int(n), true
	case float64:
		if math.IsNaN(n) || math.IsInf(n, 0) || n != math.Trunc(n) {
			return 0, false
		}
		if n > float64(math.MaxInt) || n < float64(math.MinInt) {
			return 0, false
		}
		return int(n), true
	case json.Number:
		if i, err := n.Int64(); err == nil {
			return int(i), true
		}
		f, err := n.Float64()
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) || f != math.Trunc(f) {
			return 0, false
		}
		if f > float64(math.MaxInt) || f < float64(math.MinInt) {
			return 0, false
		}
		return int(f), true
	case string:
		i, err := strconv.Atoi(strings.TrimSpace(n))
		return i, err == nil
	default:
		return 0, false
	}
}

func codeString(v any) string {
	switch c := v.(type) {
	case nil:
		return ""
	case string:
		return strings.TrimSpace(c)
	case float64:
		if c == 0 {
			return ""
		}
		return strconv.FormatInt(int64(c), 10)
	case int:
		if c == 0 {
			return ""
		}
		return strconv.Itoa(c)
	case int64:
		if c == 0 {
			return ""
		}
		return strconv.FormatInt(c, 10)
	default:
		return strings.TrimSpace(fmt.Sprint(v))
	}
}
