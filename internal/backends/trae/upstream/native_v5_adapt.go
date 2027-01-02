package upstream

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"slices"
	"sort"
	"strings"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/core/config"
)

// maxV5CloudRounds 限制云端工具调用连续续接轮次，防止上游反复返回云端工具时无限循环。
const maxV5CloudRounds = 8

// V5AdaptOptions 控制 V5 适配器的网关内部工具处理。
type V5AdaptOptions struct {
	AutoTool      func(item map[string]any, arguments string) map[string]any
	InternalTools map[string]bool
}

type v5CallState struct {
	Index      int
	ID         string
	Name       string
	Target     string
	Args       map[string]any
	RawDeltas  []map[string]any
	RawText    string
	ParamOrder []string
	Writer     *IncrementalParamsWriter
	Started    bool
	MappedName string
	Declared   bool
	Finished   bool
	Done       bool
	SawParams  bool
}

func mapClientTool(nativeName string, backMap map[string]string) (string, bool) {
	name := strings.TrimSpace(nativeName)
	if name == "" {
		return "", false
	}
	// 先查标准 backMap 键（mcp_local_ + 原名），兼容客户端工具名本身带 mcp_local_ 前缀且同时声明了去前缀工具的情况。
	if mapped := backMap[NativeMcpToolPrefix+name]; mapped != "" {
		return mapped, true
	}
	if mapped, ok := backMap[name]; ok {
		return mapped, true
	}
	if strings.HasPrefix(name, NativeMcpToolPrefix) {
		inner := strings.TrimPrefix(name, NativeMcpToolPrefix)
		if mapped := backMap[NativeMcpToolPrefix+inner]; mapped != "" {
			return mapped, true
		}
		if mapped := backMap[inner]; mapped != "" {
			return mapped, true
		}
		return inner, false
	}
	if mapped := backMap[NativeMcpToolPrefix+name]; mapped != "" {
		return mapped, true
	}
	for _, declared := range backMap {
		if declared == name {
			return name, true
		}
	}
	return name, false
}

func ambiguousName(nativeName string, backMap map[string]string) bool {
	if nativeName == "" {
		return true
	}
	for key := range backMap {
		if len(key) > len(nativeName) && strings.HasPrefix(key, nativeName) {
			return true
		}
	}
	return false
}

func deepCopyJSON(v any) any {
	switch val := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(val))
		for k, item := range val {
			out[k] = deepCopyJSON(item)
		}
		return out
	case []any:
		out := make([]any, len(val))
		for i, item := range val {
			out[i] = deepCopyJSON(item)
		}
		return out
	default:
		return val
	}
}

func mergeJSONValue(acc, delta any) any {
	switch a := acc.(type) {
	case map[string]any:
		if d, ok := delta.(map[string]any); ok {
			for k, v := range d {
				if existing, ok := a[k]; ok {
					a[k] = mergeJSONValue(existing, v)
				} else {
					a[k] = deepCopyJSON(v)
				}
			}
			return a
		}
	case []any:
		if d, ok := delta.([]any); ok {
			for i, v := range d {
				if i < len(a) {
					a[i] = mergeJSONValue(a[i], v)
				} else {
					a = append(a, deepCopyJSON(v))
				}
			}
			return a
		}
	case string:
		if d, ok := delta.(string); ok {
			return a + d
		}
	}
	return deepCopyJSON(delta)
}

func mergeJSONIntoMap(dst map[string]any, src map[string]any) {
	for k, v := range src {
		if existing, ok := dst[k]; ok {
			dst[k] = mergeJSONValue(existing, v)
		} else {
			dst[k] = deepCopyJSON(v)
		}
	}
}

func v5FinalArguments(call *v5CallState) string {
	text := ""
	if call.Writer != nil {
		text = call.Writer.Text()
	}
	params, ok := call.Args["params"].(map[string]any)
	if !ok {
		if text == "" {
			return "{}"
		}
		return text
	}
	var parsed any
	if json.Unmarshal([]byte(text), &parsed) == nil && jsonEqualValue(parsed, params) {
		return text
	}
	return mustCompactJSON(params)
}

func jsonEqualValue(a, b any) bool {
	rawA, errA := json.Marshal(a)
	rawB, errB := json.Marshal(b)
	if errA != nil || errB != nil {
		return false
	}
	return string(rawA) == string(rawB)
}

func v5StreamedStringParams(call *v5CallState) map[string]string {
	params, ok := call.Args["params"].(map[string]any)
	if !ok {
		return nil
	}
	out := map[string]string{}
	for k, v := range params {
		if s, ok := v.(string); ok {
			out[k] = s
		}
	}
	return out
}

func v5StreamedStringParamOrder(call *v5CallState) []string {
	params, ok := call.Args["params"].(map[string]any)
	if !ok {
		return nil
	}
	order := make([]string, 0, len(params))
	seen := map[string]bool{}
	for _, key := range call.ParamOrder {
		if seen[key] {
			continue
		}
		if _, isStr := params[key].(string); !isStr {
			continue
		}
		seen[key] = true
		order = append(order, key)
	}
	var rest []string
	for key, value := range params {
		if _, isStr := value.(string); isStr && !seen[key] {
			rest = append(rest, key)
		}
	}
	sort.Strings(rest)
	return append(order, rest...)
}

func v5StreamedStringParamsPayload(call *v5CallState, current map[string]string) map[string]any {
	payload := map[string]any{"id": call.ID, "name": call.MappedName, "params": current}
	if order := v5StreamedStringParamOrder(call); len(order) > 0 {
		payload["params_order"] = order
	}
	return payload
}

// parseV5DeltaObject 解析一条 V5 tool_call_delta 的 arguments_delta，返回对象与字段顺序；
// 片段不完整或不是 JSON 对象时返回 ok=false。
func parseV5DeltaObject(raw string) (map[string]any, map[string][]string, bool) {
	node, err := parseOrderedJSON([]byte(raw))
	if err != nil || node == nil || node.kind != '{' {
		return nil, nil, false
	}
	orders := map[string][]string{}
	m, ok := orderedNodeToAny(node, "", orders).(map[string]any)
	if !ok || m == nil {
		return nil, nil, false
	}
	return m, orders, true
}

// applyV5ToolDelta 把一条已解析的增量合并进调用状态：追加原始增量、合并 args、记录 params 字段顺序。
func applyV5ToolDelta(call *v5CallState, m map[string]any, orders map[string][]string) map[string]any {
	call.RawDeltas = append(call.RawDeltas, m)
	mergeJSONIntoMap(call.Args, m)
	if _, has := m["params"]; has {
		call.SawParams = true
	}
	if order := orders["params"]; len(order) > 0 {
		seen := map[string]bool{}
		for _, key := range call.ParamOrder {
			seen[key] = true
		}
		for _, key := range order {
			if !seen[key] {
				seen[key] = true
				call.ParamOrder = append(call.ParamOrder, key)
			}
		}
	}
	return m
}

func v5ErrorEvent(err error, emitted bool) map[string]any {
	var na *NativeUnavailable
	if errors.As(err, &na) {
		if emitted {
			return map[string]any{"event": "error", "data": map[string]any{"code": "", "message": "native v5 mid-stream failure: " + na.Message, "account_fault": false}}
		}
		return map[string]any{"event": "error", "data": map[string]any{"code": "", "message": na.Message, "fallback": true, "deterministic": na.Deterministic}}
	}
	var ue *UpstreamError
	data := map[string]any{"code": "", "message": err.Error()}
	if errors.As(err, &ue) {
		data["code"] = ue.Code
		data["account_fault"] = ue.AccountFault
		if ue.Status > 0 {
			data["status"] = ue.Status
		}
	} else {
		// 未知/普通流中断不属于账号故障，避免误冷却账号。
		data["account_fault"] = false
	}
	return map[string]any{"event": "error", "data": data}
}

// V5AdaptFull 把 V5 原生事件流适配为对外事件，并支持网关内部工具自动代答。
func V5AdaptFull(ctx context.Context, client *http.Client, cfg *config.Config, ep Endpoints, token, userID string, device account.DeviceProfile, turn *NativeTurn, body map[string]any, backMap map[string]string, retries int, opts V5AdaptOptions) <-chan map[string]any {
	out := make(chan map[string]any, 16)
	ctx, scopeKey := withNativeRequestScope(ctx)
	go func() {
		defer close(out)
		if scopeKey != "" {
			defer nativeRequestIDs.Delete(scopeKey)
		}
		emittedAny := false
		send := func(ev map[string]any) bool {
			emittedAny = true
			select {
			case out <- ev:
				return true
			case <-ctx.Done():
				return false
			}
		}
		usageTotal := map[string]int{}
		usageCtx := map[string]int{}
		rounds := 0
		outputRetries := 0
		currentBody := body
		declaredNames := map[string]bool{}
		for _, name := range backMap {
			declaredNames[name] = true
		}
		turn.AutoResults = nil
		skip := V5SkipCompaction(cfg)
		compactedThisTurn := false
		maxRoundPrompt := 0
		lastRoundPrompt := 0
		prevTurnPrompt := v5PromptTrackLoad(turn.ConversationID)
		if prevTurnPrompt == 0 {
			prevTurnPrompt = v5PromptTrackLoad(turn.ContextID)
		}
		prevChecked := false
		if after, _ := body["after_compaction"].(bool); after && !skip {
			turn.AfterCompaction = true
		}
		if histories, ok := body["histories"].([]map[string]any); ok {
			for _, item := range histories {
				hid := strValue(item["history_id"])
				if hid == "" {
					continue
				}
				if !slices.Contains(turn.HistoryIDs, hid) {
					turn.HistoryIDs = append(turn.HistoryIDs, hid)
				}
				found := false
				for i, existing := range turn.Histories {
					if strValue(existing["history_id"]) == hid {
						turn.Histories[i] = item
						found = true
						break
					}
				}
				if !found {
					turn.Histories = append(turn.Histories, item)
				}
			}
		} else if historiesAny, ok := body["histories"].([]any); ok {
			for _, raw := range historiesAny {
				item, ok := raw.(map[string]any)
				if !ok {
					continue
				}
				hid := strValue(item["history_id"])
				if hid == "" {
					continue
				}
				if !slices.Contains(turn.HistoryIDs, hid) {
					turn.HistoryIDs = append(turn.HistoryIDs, hid)
				}
				found := false
				for i, existing := range turn.Histories {
					if strValue(existing["history_id"]) == hid {
						turn.Histories[i] = item
						found = true
						break
					}
				}
				if !found {
					turn.Histories = append(turn.Histories, item)
				}
			}
		}
		usageEvent := func() map[string]any {
			if len(usageTotal) == 0 {
				return nil
			}
			turn.BilledPromptTokens = usageTotal["prompt_tokens"]
			turn.BilledCachedTokens = usageTotal["cache_read_input_tokens"] + usageTotal["cache_creation_input_tokens"]
			turn.BilledCompletionTokens = usageTotal["completion_tokens"]
			turn.ReportedPromptTokens = usageCtx["prompt_tokens"]
			data := map[string]any{"usage": v5ReportedUsage(usageTotal, usageCtx)}
			if compactedThisTurn {
				data["upstream_compaction"] = true
			}
			if lastRoundPrompt > 0 {
				v5PromptTrackSave(turn.ConversationID, lastRoundPrompt)
				v5PromptTrackSave(turn.ContextID, lastRoundPrompt)
			}
			return map[string]any{"event": "token_usage", "data": data}
		}
		failOrFallback := func(message string) {
			if emittedAny {
				send(map[string]any{"event": "error", "data": map[string]any{"code": "", "message": message, "account_fault": false}})
				return
			}
			send(map[string]any{"event": "error", "data": map[string]any{"code": "", "message": message, "fallback": true}})
		}
		finishWithPending := func(pending, stored []map[string]any) {
			turn.AutoResults = stored
			turn.Pending = pending
			turn.Completed = true
			if usage := usageEvent(); usage != nil {
				send(usage)
			}
			send(map[string]any{"event": "turn_completion", "data": map[string]any{"finish_reason": "tool_calls"}})
		}
		for {
			if ctx.Err() != nil {
				return
			}
			calls := map[string]*v5CallState{}
			var order []string
			var finishReason string
			completed := false
			completionStatus := ""
			missingHistory := false
			var rejectedTools []string
			var outputFailure map[string]any
			var outputErrorData map[string]any
			reasoningSeen := false
			streamRetries := 0
			if rounds == 0 {
				streamRetries = retries
			}
			events, closeFn, err := NativeStream(ctx, client, cfg, ep, token, userID, device, currentBody, V5GeneratePath, streamRetries)
			if err != nil {
				send(v5ErrorEvent(err, emittedAny))
				return
			}

			var streamErr error
			for ev := range events {
				if ev.Err != nil {
					// 保留原生流错误类型（UpstreamError 的 status/code/account_fault、NativeUnavailable 的 fallback）。
					streamErr = ev.Err
					break
				}
				name := ev.Event
				data := ev.Data
				switch name {
				case "context_config":
					if cid := stringField(data, "context_id"); cid != "" {
						turn.ContextID = cid
					}
				case "history":
					if replaces, ok := data["replaces_history_ids"].([]any); ok {
						drop := map[string]bool{}
						for _, item := range replaces {
							if s, ok := item.(string); ok && s != "" {
								drop[s] = true
							}
						}
						if len(drop) > 0 {
							kept := turn.HistoryIDs[:0]
							for _, item := range turn.HistoryIDs {
								if !drop[item] {
									kept = append(kept, item)
								}
							}
							turn.HistoryIDs = kept
							keptH := turn.Histories[:0]
							for _, item := range turn.Histories {
								if !drop[strValue(item["history_id"])] {
									keptH = append(keptH, item)
								}
							}
							turn.Histories = keptH
						}
					}
					if history, ok := data["history"].(map[string]any); ok {
						hid := stringField(history, "history_id")
						if hid != "" {
							if !slices.Contains(turn.HistoryIDs, hid) {
								turn.HistoryIDs = append(turn.HistoryIDs, hid)
							}
							replaced := false
							for i, item := range turn.Histories {
								if strValue(item["history_id"]) == hid {
									turn.Histories[i] = history
									replaced = true
									break
								}
							}
							if !replaced {
								turn.Histories = append(turn.Histories, history)
							}
						}
						// 加密 history 原样保存并透传，不做明文解析或字段改写。
						if !IsEncryptedHistory(history) {
							source := stringField(history, "source")
							if source != "" && !slices.Contains(rejectedTools, source) && strings.Contains(strValue(history["messages"]), "not available in given tool list") {
								rejectedTools = append(rejectedTools, source)
							}
						}
					}
					replaceCount := 0
					if replaces, ok := data["replaces_history_ids"].([]any); ok {
						replaceCount = len(replaces)
					}
					if historyObj, ok := data["history"].(map[string]any); ok && replaceCount > 0 {
						hasSummary := strings.TrimSpace(strValue(historyObj["summary"])) != ""
						micro, _ := historyObj["micro_compacted"].(bool)
						summarizedAbove, _ := historyObj["summarized_above"].(bool)
						if n, ok := toInt(historyObj["summarized_above"]); ok && n > 0 {
							summarizedAbove = true
						}
						truncatedAbove, _ := historyObj["truncated_above"].(bool)
						if isComp := hasSummary || micro || summarizedAbove || truncatedAbove; isComp {
							compactedThisTurn = true
							log.Printf("[trae] native v5 history replace compaction: conv=%s context_id=%s replaced=%d new_history=%s summary=%t micro_compacted=%t summarized_above=%t truncated_above=%t", turn.ConversationID, turn.ContextID, replaceCount, stringField(historyObj, "history_id"), hasSummary, micro, summarizedAbove, truncatedAbove)
						}
					}
				case "reasoning_delta":
					delta := stringField(data, "delta")
					if delta == "" {
						delta = firstString(data, "reasoning_content", "text")
					}
					if delta != "" {
						reasoningSeen = true
						send(map[string]any{"event": "reasoning_delta", "data": map[string]any{"delta": delta}})
					}
				case "output_text_delta":
					delta := stringField(data, "delta")
					phase := strings.ToLower(stringField(data, "phase"))
					if phase == "thinking" || phase == "reasoning" || phase == "thought" || phase == "analysis" {
						if delta != "" {
							reasoningSeen = true
							send(map[string]any{"event": "reasoning_delta", "data": map[string]any{"delta": delta}})
						}
					} else if delta != "" {
						send(map[string]any{"event": "text_delta", "data": map[string]any{"delta": delta}})
					}
				case "reasoning_done":
					if !reasoningSeen {
						if txt := firstString(data, "text", "reasoning_content"); txt != "" {
							send(map[string]any{"event": "reasoning_delta", "data": map[string]any{"delta": txt}})
						}
					}
					reasoningSeen = false
				case "output_text_done", "context_usage", "timing_cost", "metadata", "tool_schema_snapshot", "progress_notice":
				case "missing_history":
					missingHistory = true
				case "compaction":
					if updates, ok := data["updates"].([]any); ok && len(updates) > 0 {
						compactedThisTurn = true
						sumTokens := 0
						microCount := 0
						for _, item := range updates {
							m, ok := item.(map[string]any)
							if !ok {
								continue
							}
							if tok, ok := toInt(m["token_usage"]); ok {
								sumTokens += tok
							}
							if micro, ok := m["micro_compacted"].(bool); ok && micro {
								microCount++
							}
						}
						log.Printf("[trae] native v5 compaction event: conv=%s context_id=%s updates=%d update_tokens=%d micro_updates=%d", turn.ConversationID, turn.ContextID, len(updates), sumTokens, microCount)
					}
				case "token_usage":
					v5MergeRoundUsage(usageTotal, usageCtx, data)
					roundUsage := data
					if nested, ok := data["usage"].(map[string]any); ok {
						roundUsage = nested
					}
					if rp, ok := toInt(roundUsage["prompt_tokens"]); ok && rp > 0 {
						lastRoundPrompt = rp
						if !prevChecked {
							prevChecked = true
							if v5PromptDropped(prevTurnPrompt, rp) {
								compactedThisTurn = true
								log.Printf("[trae] native v5 prompt drop across turns: conv=%s context_id=%s prev_prompt=%d cur_prompt=%d", turn.ConversationID, turn.ContextID, prevTurnPrompt, rp)
							}
						}
						if v5PromptDropped(maxRoundPrompt, rp) {
							compactedThisTurn = true
							log.Printf("[trae] native v5 prompt drop within turn: conv=%s context_id=%s prev_prompt=%d cur_prompt=%d", turn.ConversationID, turn.ContextID, maxRoundPrompt, rp)
							maxRoundPrompt = rp
						} else if rp > maxRoundPrompt {
							maxRoundPrompt = rp
						}
					}
				case "request_wait_in_queue", "queue_continue":
					send(map[string]any{"event": name, "data": data})
				case "content_security":
					send(map[string]any{"event": "content_security", "data": data})
				case "tool_call_delta":
					callID := stringField(data, "tool_call_id")
					if callID == "" {
						continue
					}
					call := calls[callID]
					if call == nil {
						call = &v5CallState{Index: intField(data, "index"), ID: callID, Args: map[string]any{}}
						calls[callID] = call
						order = append(order, callID)
					}
					if tn := stringField(data, "tool_name"); tn != "" {
						call.Name = tn
					}
					if target := stringField(data, "execution_target"); target != "" {
						call.Target = target
					}
					var parsed map[string]any
					if rawDelta, ok := data["arguments_delta"].(string); ok && rawDelta != "" {
						if m, orders, ok := parseV5DeltaObject(rawDelta); ok {
							parsed = applyV5ToolDelta(call, m, orders)
						} else {
							call.RawText += rawDelta
							// 增量被拆成多个事件时单个片段不是完整 JSON；拼起来能解析就补应用，
							// 避免把片段静默丢掉导致参数缺内容。
							if m, orders, ok := parseV5DeltaObject(call.RawText); ok {
								call.RawText = ""
								parsed = applyV5ToolDelta(call, m, orders)
							} else {
								log.Printf("[trae] native v5 tool_call_delta unparsable fragment: conv=%s call=%s len=%d", turn.ConversationID, callID, len(call.RawText))
							}
						}
					}
					if call.Name == V5DeferTool || (call.Target == "harness" && call.Name != V5SearchTool) {
						if !call.Started {
							nativeName := strValue(call.Args["toolName"])
							mapped, declared := mapClientTool(nativeName, backMap)
							if declared && call.SawParams && !ambiguousName(nativeName, backMap) && !(opts.InternalTools != nil && opts.InternalTools[mapped]) {
								call.Started = true
								call.MappedName = mapped
								call.Declared = true
								call.Writer = NewIncrementalParamsWriter()
								send(map[string]any{"event": "tool_call_start", "data": map[string]any{"tool_call": map[string]any{"id": call.ID, "name": mapped}}})
								for _, item := range call.RawDeltas {
									if params, ok := item["params"].(map[string]any); ok {
										joined := strings.Join(call.Writer.Apply(params), "")
										if joined != "" {
											send(map[string]any{"event": "tool_call_delta", "data": map[string]any{"id": call.ID, "name": mapped, "arguments_delta": joined}})
										}
									}
								}
								if current := v5StreamedStringParams(call); len(current) > 0 {
									send(map[string]any{"event": "tool_call_params", "data": v5StreamedStringParamsPayload(call, current)})
								}
							}
						} else {
							if parsed != nil && call.Writer != nil {
								if params, ok := parsed["params"].(map[string]any); ok {
									joined := strings.Join(call.Writer.Apply(params), "")
									if joined != "" {
										send(map[string]any{"event": "tool_call_delta", "data": map[string]any{"id": call.ID, "name": call.MappedName, "arguments_delta": joined}})
									}
								}
							}
							if parsed != nil && call.Declared && call.MappedName != "" {
								if current := v5StreamedStringParams(call); len(current) > 0 {
									send(map[string]any{"event": "tool_call_params", "data": v5StreamedStringParamsPayload(call, current)})
								}
							}
						}
					}
				case "tool_call_done":
					callID := stringField(data, "tool_call_id")
					call := calls[callID]
					if call == nil {
						continue
					}
					call.Done = true
					if call.RawText != "" {
						if m, orders, ok := parseV5DeltaObject(call.RawText); ok {
							applyV5ToolDelta(call, m, orders)
							call.RawText = ""
						} else {
							log.Printf("[trae] native v5 tool_call_done drops unparsed arguments fragment: conv=%s call=%s len=%d", turn.ConversationID, callID, len(call.RawText))
						}
					}
					if call.Name == V5DeferTool || (call.Target == "harness" && call.Name != V5SearchTool) {
						if !call.Started {
							nativeName := strValue(call.Args["toolName"])
							mapped, declared := mapClientTool(nativeName, backMap)
							if declared && !(opts.InternalTools != nil && opts.InternalTools[mapped]) {
								call.Started = true
								call.MappedName = mapped
								call.Declared = true
								call.Writer = NewIncrementalParamsWriter()
								send(map[string]any{"event": "tool_call_start", "data": map[string]any{"tool_call": map[string]any{"id": call.ID, "name": mapped}}})
								for _, item := range call.RawDeltas {
									if params, ok := item["params"].(map[string]any); ok {
										joined := strings.Join(call.Writer.Apply(params), "")
										if joined != "" {
											send(map[string]any{"event": "tool_call_delta", "data": map[string]any{"id": call.ID, "name": mapped, "arguments_delta": joined}})
										}
									}
								}
							}
						}
						if call.Started && call.Writer != nil && !call.Finished {
							joined := strings.Join(call.Writer.Finish(), "")
							if joined != "" {
								send(map[string]any{"event": "tool_call_delta", "data": map[string]any{"id": call.ID, "name": call.MappedName, "arguments_delta": joined}})
							}
							call.Finished = true
							send(map[string]any{"event": "tool_call_done", "data": map[string]any{"id": call.ID, "name": call.MappedName, "arguments": v5FinalArguments(call)}})
						}
					}
				case "error":
					if failure, ok := data["output_length"].(map[string]any); ok && strValue(failure["partial_history_id"]) != "" && outputRetries < 3 {
						outputFailure = failure
						outputErrorData = data
						continue
					}
					streamErr = V5RaiseError(data)
					break
				case "request_completion":
					completionStatus = stringField(data, "status")
					finishReason = stringField(data, "finish_reason")
					completed = true
				}
				if streamErr != nil {
					break
				}
			}
			closeFn()
			if streamErr != nil {
				send(v5ErrorEvent(streamErr, emittedAny))
				return
			}
			if outputFailure != nil {
				partialID := strValue(outputFailure["partial_history_id"])
				sourceID := ""
				candidates := []string{
					NativeLastRequestID(ctx),
					stringField(outputErrorData, "source_request_id"),
					stringField(outputErrorData, "request_id"),
					stringField(outputErrorData, "v5_output_length_source_request_id"),
					stringField(outputErrorData, "v5_output_length_request_id"),
					stringField(outputFailure, "source_request_id"),
					stringField(outputFailure, "request_id"),
				}
				if extra, ok := outputErrorData["extra"].(string); ok {
					var parsed map[string]any
					if json.Unmarshal([]byte(extra), &parsed) == nil && parsed != nil {
						candidates = append(candidates, stringField(parsed, "source_request_id"), stringField(parsed, "request_id"), stringField(parsed, "v5_output_length_source_request_id"), stringField(parsed, "v5_output_length_request_id"))
					}
				}
				for _, item := range candidates {
					if item != "" {
						sourceID = item
						break
					}
				}
				if sourceID != "" && partialID != "" && turn.ContextID != "" {
					outputRetries++
					retryBody := map[string]any{
						"context_id":                       turn.ContextID,
						"history_id_list":                  nonNilStrings(turn.HistoryIDs),
						"input":                            map[string]any{"output_length_continuation": map[string]any{"source_request_id": sourceID, "partial_history_id": partialID}},
						"turn":                             v5TurnPayload(turn),
						"output_length_recovery_supported": true,
					}
					if options, ok := currentBody["options"].(map[string]any); ok {
						retryBody["options"] = options
					}
					if turn.AfterCompaction {
						retryBody["after_compaction"] = true
					}
					currentBody = retryBody
					retries = 0
					continue
				}
				if outputErrorData != nil {
					streamErr = V5RaiseError(outputErrorData)
					send(v5ErrorEvent(streamErr, emittedAny))
					return
				}
				failOrFallback("native v5 output length recovery unavailable")
				return
			}
			if !completed {
				failOrFallback("native v5 stream ended before request_completion")
				return
			}
			if completionStatus == "compaction_required" {
				// 不再执行自动压缩，也不再注入跳过压缩的提示语，直接回退到其他通道。
				failOrFallback("native v5 compaction_required")
				return
			}
			if completionStatus == "history_required" || missingHistory {
				// 服务端找不到上下文：不再回退同账号 V3/文本，交回 provider 返回可换号错误，
				// 由网关排除本账号、换号后裁切重放。
				send(map[string]any{"event": "error", "data": map[string]any{
					"code": "history_missing", "message": "native v5 missing history",
					"account_fault": false, "status": http.StatusBadGateway,
				}})
				return
			}
			if completionStatus != "" && completionStatus != "completed" && completionStatus != "success" {
				if completionStatus == "context_required" {
					failOrFallback("native v5 context_required")
					return
				}
				send(map[string]any{"event": "error", "data": map[string]any{"code": "", "message": "native v5 turn " + completionStatus}})
				return
			}
			if len(rejectedTools) > 0 && len(calls) == 0 {
				sort.Strings(rejectedTools)
				turn.RejectedToolNames = append([]string{}, rejectedTools...)
			}
			var cloudCalls []*v5CallState
			for _, id := range order {
				call := calls[id]
				if call.Name == V5SearchTool || (call.Target == "cloud" && call.Name != V5DeferTool) {
					cloudCalls = append(cloudCalls, call)
				}
			}
			var pendingCalls []map[string]any
			var unsupported []map[string]any
			var unfinishedExternal bool
			for _, id := range order {
				call := calls[id]
				if call.Name == V5SearchTool || (call.Target == "cloud" && call.Name != V5DeferTool) {
					continue
				}
				if call.Name == V5DeferTool || call.Target == "harness" {
					nativeName := strValue(call.Args["toolName"])
					mapped, declared := mapClientTool(nativeName, backMap)
					argsJSON := "{}"
					if call.Started && call.Finished && call.Writer != nil {
						argsJSON = v5FinalArguments(call)
					} else if params, ok := call.Args["params"].(map[string]any); ok {
						argsJSON = mustCompactJSON(params)
					}
					isInternal := opts.InternalTools != nil && opts.InternalTools[mapped]
					if (declared && declaredNames[mapped]) || isInternal {
						// 内建代答工具由网关闭环；外部声明工具必须收到 tool_call_done 且参数写完才进入 Pending。
						if isInternal || (call.Done && call.Finished) {
							pendingCalls = append(pendingCalls, map[string]any{"id": call.ID, "name": mapped, "arguments": argsJSON, "v5_name": V5DeferTool})
						} else {
							unfinishedExternal = true
						}
					} else {
						unsupported = append(unsupported, map[string]any{"id": call.ID, "name": call.Name, "v5_name": V5DeferTool, "arguments": argsJSON})
					}
					continue
				}
				// 模型直接发出的裸工具调用（例如 new_context）：客户端没有实现它，
				// 不能静默丢弃，否则 Upstream 侧等不到任何回灌，流会卡住。这里
				// 交给 unsupported 代答，回一条「不可用」让模型改用声明工具或直接回答。
				if call.Name == "" {
					continue
				}
				unsupported = append(unsupported, map[string]any{"id": call.ID, "name": call.Name, "v5_name": call.Name, "arguments": mustCompactJSON(call.Args)})
			}
			if unfinishedExternal {
				// 截断导致外部工具参数未收完整：按 length 收尾且不保存半截 Pending，避免客户端执行坏 JSON。
				turn.Pending = nil
				turn.Completed = true
				if usage := usageEvent(); usage != nil {
					send(usage)
				}
				if finishReason == "" || finishReason == "tool_calls" {
					finishReason = "length"
				}
				send(map[string]any{"event": "done", "data": map[string]any{"finish_reason": finishReason}})
				return
			}
			var internalPending, externalPending []map[string]any
			for _, item := range pendingCalls {
				name := strValue(item["name"])
				if opts.AutoTool != nil && opts.InternalTools != nil && opts.InternalTools[name] {
					internalPending = append(internalPending, item)
				} else {
					externalPending = append(externalPending, item)
				}
			}
			var autoResults []map[string]any
			for _, item := range internalPending {
				var auto map[string]any
				if opts.AutoTool != nil {
					auto = opts.AutoTool(item, strValue(item["arguments"]))
				}
				var result map[string]any
				if auto != nil {
					result = auto
				} else {
					v5Name := strValue(item["v5_name"])
					if v5Name == "" {
						v5Name = V5DeferTool
					}
					result = V5ToolResultEntry(strValue(item["id"]), v5Name, "native v5 internal tool unavailable", true)
				}
				if _, ok := result["tool_call_id"]; !ok {
					result["tool_call_id"] = item["id"]
				}
				if _, ok := result["tool_name"]; !ok {
					result["tool_name"] = firstNonEmpty(strValue(item["v5_name"]), V5DeferTool)
				}
				autoResults = append(autoResults, result)
			}
			var unsupportedResults []map[string]any
			for _, item := range unsupported {
				unsupportedResults = append(unsupportedResults, V5ToolResultEntry(strValue(item["id"]), firstNonEmpty(strValue(item["v5_name"]), V5DeferTool), UnsupportedToolResult, true))
			}
			if len(cloudCalls) > 0 {
				if rounds >= maxV5CloudRounds {
					failOrFallback("native v5 cloud tool retry limit reached")
					return
				}
				var results []map[string]any
				for _, call := range cloudCalls {
					resp, ierr := V5Invoke(ctx, client, cfg, ep, token, userID, device, map[string]any{
						"context_id": turn.ContextID, "tool_call_id": call.ID,
						"tool_name": call.Name, "arguments": mustCompactJSON(call.Args),
					})
					if ierr != nil {
						send(v5ErrorEvent(ierr, emittedAny))
						return
					}
					toolResult, ok := resp["tool_result"].(map[string]any)
					if !ok {
						failOrFallback("native v5 invoke response is missing tool_result")
						return
					}
					result := copyMapShallow(toolResult)
					if _, ok := result["tool_call_id"]; !ok {
						result["tool_call_id"] = call.ID
					}
					if _, ok := result["tool_name"]; !ok {
						result["tool_name"] = call.Name
					}
					results = append(results, result)
				}
				combined := append(append(append([]map[string]any{}, autoResults...), results...), unsupportedResults...)
				if len(externalPending) > 0 {
					finishWithPending(externalPending, combined)
					return
				}
				currentBody = V5BuildContinueBody(turn, combined, nil, skip || turn.AfterCompaction)
				rounds++
				retries = 0
				continue
			}
			if len(internalPending) > 0 {
				if rounds >= MaxAutoRounds {
					failOrFallback("native v5 internal tool retry limit reached")
					return
				}
				combined := append(append([]map[string]any{}, autoResults...), unsupportedResults...)
				if len(externalPending) > 0 {
					finishWithPending(externalPending, combined)
					return
				}
				currentBody = V5BuildContinueBody(turn, combined, nil, skip || turn.AfterCompaction)
				rounds++
				retries = 0
				continue
			}
			if len(unsupported) > 0 && len(externalPending) == 0 && rounds < MaxAutoRounds {
				currentBody = V5BuildContinueBody(turn, unsupportedResults, nil, skip || turn.AfterCompaction)
				rounds++
				retries = 0
				continue
			}
			if len(externalPending) > 0 {
				if len(unsupportedResults) > 0 {
					finishWithPending(externalPending, unsupportedResults)
					return
				}
				finishWithPending(externalPending, nil)
				return
			}
			turn.Pending = nil
			turn.Completed = true
			if usage := usageEvent(); usage != nil {
				send(usage)
			}
			if finishReason == "" {
				finishReason = "stop"
			}
			send(map[string]any{"event": "done", "data": map[string]any{"finish_reason": finishReason}})
			return
		}
	}()
	return out
}

func copyMapShallow(src map[string]any) map[string]any {
	out := make(map[string]any, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}
