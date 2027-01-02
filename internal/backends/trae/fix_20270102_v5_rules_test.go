package trae

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/backends/trae/upstream"
	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/model"
)

func v5rUserMsg(text string) model.Message {
	return model.Message{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: text}}}
}

func v5rAssistantMsg(text string) model.Message {
	return model.Message{Role: model.RoleAssistant, Content: []model.ContentPart{{Type: "text", Text: text}}}
}

func v5rWriteCompletedText(w http.ResponseWriter, contextID, reply string, historyIDs ...string) {
	w.Header().Set("Content-Type", "text/event-stream")
	if contextID != "" {
		v5WriteSSE(w, "context_config", fmt.Sprintf(`{"context_id":%q}`, contextID))
	}
	for _, hid := range historyIDs {
		v5WriteSSE(w, "history", fmt.Sprintf(`{"history":{"history_id":%q}}`, hid))
	}
	if reply != "" {
		v5WriteSSE(w, "output_text_delta", fmt.Sprintf(`{"delta":%q}`, reply))
	}
	v5WriteSSE(w, "token_usage", `{"prompt_tokens":100,"completion_tokens":10}`)
	v5WriteSSE(w, "request_completion", `{"status":"completed","finish_reason":"stop"}`)
}

func v5rInsertTwoModelCatalog(t *testing.T, p *Provider) {
	t.Helper()
	payload := `{"groups":{"ide":{"models":[` +
		`{"config_name":"m1","display_name":"M1","provider_models":["m1"],"functions":["chat_v3"],"max_context":128000},` +
		`{"config_name":"m2","display_name":"M2","provider_models":["m2"],"functions":["chat_v3"],"max_context":128000}` +
		`]}}}`
	if _, err := p.db.Write().ExecContext(context.Background(),
		"INSERT INTO model_catalog_snapshot(scope, payload, fetched_at, account_id) VALUES('ide',?,?,?)",
		payload, time.Now().Unix(), "acct"); err != nil {
		t.Fatalf("insert two model catalog: %v", err)
	}
}

// v5rPromptText 同时兼容直接构造的 []map[string]any 与 JSON 解码后的 []any。
func v5rPromptText(body map[string]any, keys ...string) string {
	var cur any = body
	for _, key := range keys {
		m, _ := cur.(map[string]any)
		if m == nil {
			return ""
		}
		cur = m[key]
	}
	var b strings.Builder
	appendItem := func(item map[string]any) {
		if text, ok := item["text_content"].(string); ok {
			b.WriteString(text)
		}
	}
	switch msgs := cur.(type) {
	case []any:
		for _, raw := range msgs {
			if m, ok := raw.(map[string]any); ok {
				appendItem(m)
			}
		}
	case []map[string]any:
		for _, m := range msgs {
			appendItem(m)
		}
	}
	return b.String()
}

func v5rUserMessageJSONBytes(t *testing.T, body map[string]any) int {
	t.Helper()
	input, _ := body["input"].(map[string]any)
	if input == nil {
		t.Fatalf("body missing input: %+v", body)
	}
	um, _ := input["user_message"].(map[string]any)
	if um == nil {
		t.Fatalf("body missing input.user_message: %+v", input)
	}
	raw, err := json.Marshal(um)
	if err != nil {
		t.Fatalf("marshal user_message: %v", err)
	}
	return len(raw)
}

func v5rToolCallAssistant(callID, name, args string) model.Message {
	return model.Message{
		Role: model.RoleAssistant,
		ToolCalls: []model.ToolCall{{
			ID: callID, Type: "function",
			Function: model.ToolFunction{Name: name, Arguments: args},
		}},
	}
}

func v5rToolResultMsg(callID, text string) model.Message {
	return model.Message{Role: model.RoleTool, ToolCallID: callID, Content: []model.ContentPart{{Type: "text", Text: text}}}
}

// 1. 多模型续聊开启：跨模型不带旧 context_id，带 A 的 history_id_list + B 的 run_context，
// 上游下发新 context_id 落库，下一轮模型 B 用新 context_id 正常 resume。
func TestV5CrossModelContinuationNewContextID(t *testing.T) {
	var mu sync.Mutex
	var bodies []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/agent/v5/generate" {
			t.Errorf("unexpected path: %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		body := decodeCapturedNativeBody(t, r)
		mu.Lock()
		idx := len(bodies)
		bodies = append(bodies, body)
		mu.Unlock()
		switch idx {
		case 0:
			v5rWriteCompletedText(w, "ctx-A", "REPLY_A_ONE", "hA1", "hA2")
		case 1:
			v5rWriteCompletedText(w, "ctx-B", "REPLY_B_TWO", "hB1", "hB2")
		default:
			v5rWriteCompletedText(w, "ctx-B", "REPLY_B_THREE", "hB3", "hB4")
		}
	}))
	defer server.Close()

	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{
		ModelGateway: server.URL, UsageAPIHost: server.URL,
		NativeTools: true, NativeV5: true, NativeContinuation: true, NativeMultiModelContinuation: true,
		NativeRetries: 0, NativeHistoryTTL: config.SecondsPerDay,
	}, db)
	p.billing = nil
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rec := addTestAccount(t, p, "user-v5-xm-on", time.Now().Unix()+3600)
	v5rInsertTwoModelCatalog(t, p)
	acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}
	tools := v5TestTool()
	convKey := "conv-v5-xm-on"

	// 默认开关检查：未显式关闭时配置默认应为开启（new config 由 config.Load 默认 true；此处验证 multiModelContinuationEnabled 反映 cfg）。
	if !p.multiModelContinuationEnabled() {
		t.Fatal("multiModelContinuationEnabled should be true when NativeMultiModelContinuation=true")
	}

	req1 := &model.ChatRequest{RequestID: "xm-req-1", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: tools,
		Messages: []model.Message{v5rUserMsg("question-alpha-qA1")}}
	s1, err := p.OpenChat(ctx, req1, acct)
	if err != nil {
		t.Fatalf("OpenChat turn1: %v", err)
	}
	if got := drainTestStream(t, ctx, s1); got != "REPLY_A_ONE" {
		t.Fatalf("turn1 reply = %q", got)
	}
	list1, _ := p.nativeSessions.List(ctx, convKey)
	if len(list1) != 1 || list1[0].ContextID != "ctx-A" || list1[0].Model != modelKey("ide-m1") {
		t.Fatalf("bookmark after turn1 = %+v", list1)
	}
	origLocalConvID := list1[0].ConversationID

	// Turn 2: 切到模型 B，签名匹配 -> 跨模型 resume。
	msgs2 := []model.Message{v5rUserMsg("question-alpha-qA1"), v5rAssistantMsg("REPLY_A_ONE"), v5rUserMsg("question-beta-qB2")}
	req2 := &model.ChatRequest{RequestID: "xm-req-2", ConversationID: convKey, Model: "ide-m2", Stream: true, Tools: tools, Messages: msgs2}
	s2, err := p.OpenChat(ctx, req2, acct)
	if err != nil {
		t.Fatalf("OpenChat turn2: %v", err)
	}
	if got := drainTestStream(t, ctx, s2); got != "REPLY_B_TWO" {
		t.Fatalf("turn2 reply = %q", got)
	}
	mu.Lock()
	if len(bodies) != 2 {
		mu.Unlock()
		t.Fatalf("bodies count after turn2 = %d, want 2", len(bodies))
	}
	b2 := bodies[1]
	mu.Unlock()
	if cid, ok := b2["context_id"]; ok && cid != nil {
		t.Fatalf("cross-model resume must not carry old context_id, got %v", cid)
	}
	if _, exists := b2["context_id"]; exists {
		t.Fatalf("cross-model body should not contain context_id key: %v", b2["context_id"])
	}
	if got := capturedStringList(b2["history_id_list"]); len(got) != 2 || got[0] != "hA1" || got[1] != "hA2" {
		t.Fatalf("cross-model history_id_list = %v, want [hA1 hA2]", got)
	}
	rc, _ := b2["run_context"].(map[string]any)
	agent, _ := rc["agent"].(map[string]any)
	if agent["model_name"] != "m2" || agent["config_name"] != "m2" {
		t.Fatalf("cross-model run_context.agent should be model B (m2), got %+v", agent)
	}
	prompt2 := v5rPromptText(b2, "input", "user_message", "messages")
	if !strings.Contains(prompt2, "question-beta-qB2") || strings.Contains(prompt2, "question-alpha-qA1") {
		t.Fatalf("cross-model resume prompt must only contain new message (no full history replay), got %q", prompt2)
	}
	list2, _ := p.nativeSessions.List(ctx, convKey)
	if len(list2) != 1 {
		t.Fatalf("bookmarks after cross-model resume = %d, want 1 (local ConversationID reused)", len(list2))
	}
	bk2 := list2[0]
	if bk2.ContextID != "ctx-B" || bk2.Model != modelKey("ide-m2") || bk2.ConversationID != origLocalConvID || bk2.ContSig != assistantTextSig("REPLY_B_TWO") {
		t.Fatalf("bookmark after turn2 = %+v, want ContextID=ctx-B Model=%s", bk2, modelKey("ide-m2"))
	}

	// Turn 3: 继续用模型 B -> 用新 context_id="ctx-B" 走普通 buildV5ResumeMode（无 run_context）。
	msgs3 := append(append([]model.Message(nil), msgs2...), v5rAssistantMsg("REPLY_B_TWO"), v5rUserMsg("question-beta-qB3"))
	req3 := &model.ChatRequest{RequestID: "xm-req-3", ConversationID: convKey, Model: "ide-m2", Stream: true, Tools: tools, Messages: msgs3}
	s3, err := p.OpenChat(ctx, req3, acct)
	if err != nil {
		t.Fatalf("OpenChat turn3: %v", err)
	}
	if got := drainTestStream(t, ctx, s3); got != "REPLY_B_THREE" {
		t.Fatalf("turn3 reply = %q", got)
	}
	mu.Lock()
	b3 := bodies[2]
	mu.Unlock()
	if cid, _ := b3["context_id"].(string); cid != "ctx-B" {
		t.Fatalf("turn3 context_id = %q, want new ctx-B via normal resume", cid)
	}
	if _, hasRC := b3["run_context"]; hasRC {
		t.Fatalf("normal same-model resume must not carry run_context")
	}
	if got := capturedStringList(b3["history_id_list"]); len(got) != 4 || got[0] != "hA1" || got[3] != "hB2" {
		t.Fatalf("turn3 history_id_list = %v, want accumulated 4 ids", got)
	}
	prompt3 := v5rPromptText(b3, "input", "user_message", "messages")
	if !strings.Contains(prompt3, "question-beta-qB3") || strings.Contains(prompt3, "question-alpha-qA1") {
		t.Fatalf("turn3 resume prompt should only have new user message, got %q", prompt3)
	}
}

// 2. 多模型续聊关闭：换模型不走跨模型 resume，落全新全量重放，预算内完整不裁不压。
func TestV5CrossModelContinuationDisabledFullReplay(t *testing.T) {
	var mu sync.Mutex
	var bodies []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/agent/v5/generate" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		body := decodeCapturedNativeBody(t, r)
		mu.Lock()
		idx := len(bodies)
		bodies = append(bodies, body)
		mu.Unlock()
		if idx == 0 {
			v5rWriteCompletedText(w, "ctx-off-A", "REPLY_A_OFF", "hOA1", "hOA2")
		} else {
			v5rWriteCompletedText(w, "ctx-off-B", "REPLY_B_OFF", "hOB1")
		}
	}))
	defer server.Close()

	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{
		ModelGateway: server.URL, UsageAPIHost: server.URL,
		NativeTools: true, NativeV5: true, NativeContinuation: true, NativeMultiModelContinuation: false,
		NativeRetries: 0, NativeHistoryTTL: config.SecondsPerDay,
	}, db)
	p.billing = nil
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rec := addTestAccount(t, p, "user-v5-xm-off", time.Now().Unix()+3600)
	v5rInsertTwoModelCatalog(t, p)
	acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}
	tools := v5TestTool()
	convKey := "conv-v5-xm-off"

	req1 := &model.ChatRequest{RequestID: "xmo-1", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: tools,
		Messages: []model.Message{v5rUserMsg("alpha-only-marker-101")}}
	s1, err := p.OpenChat(ctx, req1, acct)
	if err != nil {
		t.Fatalf("OpenChat turn1: %v", err)
	}
	if got := drainTestStream(t, ctx, s1); got != "REPLY_A_OFF" {
		t.Fatalf("turn1 reply = %q", got)
	}

	msgs2 := []model.Message{
		v5rUserMsg("alpha-only-marker-101"),
		v5rAssistantMsg("REPLY_A_OFF"),
		v5rUserMsg("beta-marker-202"),
	}
	req2 := &model.ChatRequest{RequestID: "xmo-2", ConversationID: convKey, Model: "ide-m2", Stream: true, Tools: tools, Messages: msgs2}
	s2, err := p.OpenChat(ctx, req2, acct)
	if err != nil {
		t.Fatalf("OpenChat turn2: %v", err)
	}
	if got := drainTestStream(t, ctx, s2); got != "REPLY_B_OFF" {
		t.Fatalf("turn2 reply = %q", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != 2 {
		t.Fatalf("bodies = %d, want 2", len(bodies))
	}
	b2 := bodies[1]
	if cid, _ := b2["context_id"].(string); cid != "" {
		t.Fatalf("disabled cross-model switch must not resume old context_id, got %q", cid)
	}
	if got := capturedStringList(b2["history_id_list"]); len(got) != 0 {
		t.Fatalf("disabled cross-model replay must not reference old history_id_list, got %v", got)
	}
	prompt := v5rPromptText(b2, "input", "user_message", "messages")
	for _, want := range []string{"alpha-only-marker-101", "REPLY_A_OFF", "beta-marker-202"} {
		if !strings.Contains(prompt, want) {
			t.Fatalf("within-budget full replay missing %q: %q", want, prompt)
		}
	}
	if strings.Contains(prompt, "history truncated") || strings.Contains(prompt, "[folded ") || strings.Contains(prompt, "[truncated ") {
		t.Fatalf("within-budget replay must not be trimmed or folded: %q", prompt)
	}
	if got := v5rUserMessageJSONBytes(t, b2); got > NativeV5ReplayMaxBytes {
		t.Fatalf("user_message JSON bytes = %d > budget %d", got, NativeV5ReplayMaxBytes)
	}
}

// 3. 全量重放先量大小 + 工作轮整块裁 / 用户轮折叠与兜底裁 + 规则只出现一次且与 Measure 口径一致。
func TestV5UnifiedReplayBudgetAndRules(t *testing.T) {
	resolved := &upstream.ResolvedModel{ModelName: "m1", ConfigName: "m1", Channel: "ide"}
	device := account.DeviceProfile{DeviceID: "dev-replay"}
	acct := &model.AccountRef{ID: "acct-replay", UserID: "user-replay"}

	newProvider := func(nativeChars int) *Provider {
		p := newTestProvider(t, &config.Config{
			NativeTools: true, NativeV5: true, NativeContinuation: true, NativeHistoryChars: nativeChars,
		}, newTestDB(t))
		p.billing = nil
		return p
	}

	t.Run("within_budget_untouched_and_single_rule", func(t *testing.T) {
		p := newProvider(0)
		req := &model.ChatRequest{RequestID: "rp-small", ConversationID: "conv-rp-small", Model: "ide-m1", Tools: v5TestTool(),
			Messages: []model.Message{
				{Role: model.RoleSystem, Content: []model.ContentPart{{Type: "text", Text: "SYS_RULE_MARKER"}}},
				v5rUserMsg("U1_SMALL"), v5rAssistantMsg("A1_SMALL"), v5rUserMsg("U2_SMALL"),
			}}
		entries, _ := upstream.NativeToolsForRequest(req.Tools, nil, true, false)
		_, body, partial, compressed, _, err := p.buildV5FullReplay(context.Background(), req, resolved, acct, "tok", device, "img", "conv-rp-small", nil, entries, nil, false, "", 0, nil)
		if err != nil {
			t.Fatalf("buildV5FullReplay: %v", err)
		}
		if partial || compressed {
			t.Fatalf("within-budget replay should have partial=false compacted=false, got %v %v", partial, compressed)
		}
		prompt := v5rPromptText(body, "input", "user_message", "messages")
		for _, want := range []string{"SYS_RULE_MARKER", "U1_SMALL", "A1_SMALL", "U2_SMALL"} {
			if !strings.Contains(prompt, want) {
				t.Fatalf("prompt missing %q: %q", want, prompt)
			}
		}
		if strings.Contains(prompt, "history truncated") || strings.Contains(prompt, "[folded ") {
			t.Fatalf("untouched replay contains truncation/fold marker: %q", prompt)
		}
		if got := strings.Count(prompt, "[Tool use in this session]"); got != 1 {
			t.Fatalf("tool protocol rule heading count = %d, want 1", got)
		}
		if got := strings.Count(prompt, strings.TrimSpace(upstream.V5ToolProtocolRule)); got != 1 {
			t.Fatalf("V5ToolProtocolRule count = %d, want 1", got)
		}
		// Measure 与最终 body 口径一致（含 8KB 分片 + 图片项包装后的 user_message JSON 字节）。
		if got := v5rUserMessageJSONBytes(t, body); got > NativeV5ReplayMaxBytes {
			t.Fatalf("user_message JSON bytes %d > budget", got)
		}
	})

	t.Run("retryNote_not_double_wrapped_end_to_end", func(t *testing.T) {
		var sentBody map[string]any
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			sentBody = decodeCapturedNativeBody(t, r)
			v5rWriteCompletedText(w, "ctx-rp", "OK_RP", "hrp1")
		}))
		defer server.Close()
		p := newTestProvider(t, &config.Config{
			ModelGateway: server.URL, UsageAPIHost: server.URL,
			NativeTools: true, NativeV5: true, NativeRetries: 0,
		}, newTestDB(t))
		p.billing = nil
		req := &model.ChatRequest{RequestID: "rp-retry", ConversationID: "conv-rp-retry", Model: "ide-m1", Tools: v5TestTool(),
			Messages: []model.Message{v5rUserMsg("retry-marker-msg"), v5rAssistantMsg("prev"), v5rUserMsg("go")}}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		stream, ok := p.openNativeV5ChatWith(ctx, req, acct, "tok", device, resolved, nil, true, "\nRETRY_SUFFIX_MARK", 0, nil, nil, nil)
		if !ok {
			t.Fatal("openNativeV5ChatWith ok=false")
		}
		if got := drainTestStream(t, ctx, stream); got != "OK_RP" {
			t.Fatalf("stream text = %q", got)
		}
		prompt := v5rPromptText(sentBody, "input", "user_message", "messages")
		if strings.Count(prompt, "[Tool use in this session]") != 1 || strings.Count(prompt, "RETRY_SUFFIX_MARK") != 1 {
			t.Fatalf("rule or retry suffix duplicated: %q", prompt)
		}
		if strings.Index(prompt, "RETRY_SUFFIX_MARK") < strings.Index(prompt, "[Tool use in this session]") {
			t.Fatalf("retryPart should follow V5ToolProtocolRule: %q", prompt)
		}
	})

	t.Run("over_limit_work_turn_atomic_trim_no_fold", func(t *testing.T) {
		p := newProvider(6000)
		var msgs []model.Message
		msgs = append(msgs, v5rUserMsg("EARLY_USER_SHOULD_BE_OMITTED"))
		for i := 0; i < 12; i++ {
			id := fmt.Sprintf("CALL_W_%d", i)
			msgs = append(msgs,
				v5rToolCallAssistant(id, "f", fmt.Sprintf(`{"call":"CALL_W_%d"}`, i)),
				v5rToolResultMsg(id, fmt.Sprintf("TOOL_OUT_%d_", i)+strings.Repeat(fmt.Sprintf("W%d", i), 180)),
			)
		}
		// 尾部处于工具工作轮（最后一条非空 user 之后有 tool / assistant tool_calls）。
		msgs = append(msgs, v5rUserMsg("CURRENT_TASK_USER_42"), v5rToolCallAssistant("CALL_CUR", "f", `{"call":"CALL_CUR"}`), v5rToolResultMsg("CALL_CUR", "CUR_TOOL_RESULT_SECRET"))
		req := &model.ChatRequest{RequestID: "rp-work", ConversationID: "conv-rp-work", Model: "ide-m1", Tools: v5TestTool(), Messages: msgs}
		entries, _ := upstream.NativeToolsForRequest(req.Tools, nil, true, false)
		_, body, partial, compressed, _, err := p.buildV5FullReplay(context.Background(), req, resolved, acct, "tok", device, "img", "conv-rp-work", nil, entries, nil, false, "", 0, nil)
		if err != nil {
			t.Fatalf("buildV5FullReplay work: %v", err)
		}
		if !partial {
			t.Fatal("over-limit work turn replay must report contextPartial=true")
		}
		if compressed {
			t.Fatal("work turn must not be folded/compressed")
		}
		prompt := v5rPromptText(body, "input", "user_message", "messages")
		if strings.Contains(prompt, "[folded ") {
			t.Fatalf("work turn replay must not fold text: %q", prompt)
		}
		if !strings.Contains(prompt, replayHistoryOmissionMarker) {
			t.Fatalf("work turn trimmed prompt missing omission marker: %q", prompt[:min(500, len(prompt))])
		}
		if !strings.Contains(prompt, "CURRENT_TASK_USER_42") || !strings.Contains(prompt, "CUR_TOOL_RESULT_SECRET") {
			t.Fatalf("current working set must be preserved verbatim")
		}
		// 严格时间顺序：保留的块在原文顺序下递增，旧 user 不被挪到末尾。
		idxEarly := strings.Index(prompt, "EARLY_USER_SHOULD_BE_OMITTED")
		idxOmit := strings.Index(prompt, replayHistoryOmissionMarker)
		idxCur := strings.Index(prompt, "CURRENT_TASK_USER_42")
		if idxEarly >= 0 && !(idxEarly < idxOmit && idxOmit < idxCur) {
			t.Fatalf("chronological order broken: early=%d omit=%d cur=%d", idxEarly, idxOmit, idxCur)
		}
		// 配对闭合：凡出现的 tool result callID，其 assistant tool_call 必须同组保留。
		for i := 0; i < 12; i++ {
			id := fmt.Sprintf("CALL_W_%d", i)
			hasRes := strings.Contains(prompt, "tool result for "+id+" |")
			hasCall := strings.Contains(prompt, `"call":"`+id+`"`) || strings.Contains(prompt, `"call":\"`+id+`\`)
			if hasRes && !hasCall {
				t.Fatalf("orphan tool result without assistant tool_call for %s", id)
			}
		}
	})

	t.Run("over_limit_user_turn_fold_then_trim_and_budget_bytes", func(t *testing.T) {
		// 纯文本 user 结尾 -> 用户轮，先安全折叠大段旧工具输出（预算 30000：原文 >12 万 runes 超限，折叠后 ~1 万装得下）。
		p := newProvider(30000)
		var msgs []model.Message
		for i := 0; i < 10; i++ {
			id := fmt.Sprintf("CALL_U_%d", i)
			bigText := fmt.Sprintf("BEGIN_U_%d_", i) + strings.Repeat("长文本abc<>&\"", 1200) + fmt.Sprintf("_END_U_%d", i)
			msgs = append(msgs,
				v5rToolCallAssistant(id, "f", fmt.Sprintf(`{"u":"%s"}`, id)),
				v5rToolResultMsg(id, bigText),
			)
		}
		msgs = append(msgs, v5rUserMsg("USER_TURN_FINAL_QUESTION"))
		req := &model.ChatRequest{RequestID: "rp-user", ConversationID: "conv-rp-user", Model: "ide-m1", Tools: v5TestTool(), Messages: msgs}
		entries, _ := upstream.NativeToolsForRequest(req.Tools, nil, true, false)
		_, body, _, compressed, _, err := p.buildV5FullReplay(context.Background(), req, resolved, acct, "tok", device, "img", "conv-rp-user", nil, entries, nil, false, "", 0, nil)
		if err != nil {
			t.Fatalf("buildV5FullReplay user: %v", err)
		}
		if !compressed {
			t.Fatal("over-limit user turn should trigger local safe folding (localCompressed=true)")
		}
		prompt := v5rPromptText(body, "input", "user_message", "messages")
		if !strings.Contains(prompt, "[folded ") {
			t.Fatal("folded user-turn prompt missing [folded N chars] marker")
		}
		if !strings.Contains(prompt, "USER_TURN_FINAL_QUESTION") {
			t.Fatal("last user message must remain verbatim after folding")
		}
		// 折叠不破坏 ToolCalls / ToolCallID 配对。
		for i := 0; i < 10; i++ {
			id := fmt.Sprintf("CALL_U_%d", i)
			hasRes := strings.Contains(prompt, "tool result for "+id+" |")
			hasCall := strings.Contains(prompt, `"u":"`+id+`"`) || strings.Contains(prompt, `"u":\"`+id)
			if hasRes && !hasCall {
				t.Fatalf("folded prompt broke pairing for %s", id)
			}
		}
		if got := utf8.RuneCountInString(prompt); got > 40000 {
			t.Fatalf("folded prompt should fit within limit well below raw size (~121k runes), got %d runes", got)
		}

		// 折叠后仍超更小额度时，继续走原子组整块裁兜底且 user_message JSON 仍不超预算。
		pTight := newProvider(5000)
		_, bodyTight, _, _, _, err := pTight.buildV5FullReplay(context.Background(), req, resolved, acct, "tok", device, "img", "conv-rp-user-tight", nil, entries, nil, false, "", 0, nil)
		if err != nil {
			t.Fatalf("buildV5FullReplay user tight: %v", err)
		}
		promptTight := v5rPromptText(bodyTight, "input", "user_message", "messages")
		if !strings.Contains(promptTight, "USER_TURN_FINAL_QUESTION") {
			t.Fatal("tight budget user-turn fallback must keep last user message")
		}
		if got := v5rUserMessageJSONBytes(t, bodyTight); got > NativeV5ReplayMaxBytes {
			t.Fatalf("tight user_message JSON bytes %d exceeds budget", got)
		}

		// 字节预算硬墙：构造 >900KiB JSON 的重放，不设置字符 Limit，验证 user_message JSON <= NativeV5ReplayMaxBytes。
		pByte := newProvider(0)
		var bigMsgs []model.Message
		bigMsgs = append(bigMsgs, v5rUserMsg("HEAD_ANCHOR_USER"))
		for i := 0; i < 16; i++ {
			id := fmt.Sprintf("CALL_B_%d", i)
			bigMsgs = append(bigMsgs,
				v5rToolCallAssistant(id, "f", `{"b":1}`),
				v5rToolResultMsg(id, strings.Repeat("<>&\"escape", 8000)), // ~72KB raw, ~136KB JSON 每条
			)
		}
		bigMsgs = append(bigMsgs, v5rUserMsg("TAIL_USER_PINNED"))
		reqB := &model.ChatRequest{RequestID: "rp-byte", ConversationID: "conv-rp-byte", Model: "ide-m1", Tools: v5TestTool(), Messages: bigMsgs}
		_, bodyB, _, _, _, err := pByte.buildV5FullReplay(context.Background(), reqB, resolved, acct, "tok", device, "img", "conv-rp-byte", nil, entries, nil, false, "", 0, nil)
		if err != nil {
			t.Fatalf("buildV5FullReplay byte: %v", err)
		}
		if got := v5rUserMessageJSONBytes(t, bodyB); got > NativeV5ReplayMaxBytes {
			t.Fatalf("over-budget replay user_message JSON = %d > %d", got, NativeV5ReplayMaxBytes)
		}
		promptB := v5rPromptText(bodyB, "input", "user_message", "messages")
		if strings.Count(promptB, "[Tool use in this session]") != 1 {
			t.Fatalf("trimmed prompt tool protocol rule count != 1")
		}
		if !strings.Contains(promptB, "TAIL_USER_PINNED") {
			t.Fatal("last user message must survive byte budget trim")
		}
	})
}

// 预置 pending 书签并构造「工具结果 + 插话 user」请求。
func v5rSetupInterjection(t *testing.T, p *Provider, acct *model.AccountRef, convKey string) (*model.ChatRequest, *upstream.NativeSession) {
	t.Helper()
	ctx := context.Background()
	sess := &upstream.NativeSession{
		ConversationKey: convKey, ConversationID: "local-v5-twostep-1", AccountID: acct.ID,
		Protocol: "v5", ContextID: "ctx-two-1", TaskID: "task-two-1", AgentRunID: "run-two-1",
		UserMessageID: "m-two-1", RequestSeq: 1, UpdatedAt: time.Now().Unix(), Model: modelKey("ide-m1"),
		HistoryIDs: []string{"h1", "h2"},
		Pending:    []map[string]any{{"id": "tc1", "name": "f", "arguments": `{}`, "v5_name": upstream.V5DeferTool}},
	}
	if err := p.nativeSessions.Save(ctx, sess); err != nil {
		t.Fatalf("save pending session: %v", err)
	}
	req := &model.ChatRequest{
		RequestID: "req-two-step-1", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: v5TestTool(),
		Messages: []model.Message{
			v5rUserMsg("initial tool request"),
			v5rToolCallAssistant("tc1", "f", `{}`),
			v5rToolResultMsg("tc1", "banana-771"),
			v5rUserMsg("interjection about pineapple-992"),
		},
	}
	return req, sess
}

// 4. 插话同会话两步：Step 1 回灌工具结果吞小结，Step 2 同 context_id 发插话拿 FINAL_REPLY，落库书签用 FINAL_REPLY 签名。
func TestV5InterjectionTwoStepSameSession(t *testing.T) {
	var mu sync.Mutex
	var bodies []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/agent/v5/generate" {
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		body := decodeCapturedNativeBody(t, r)
		mu.Lock()
		idx := len(bodies)
		bodies = append(bodies, body)
		mu.Unlock()
		if idx == 0 {
			v5rWriteCompletedText(w, "ctx-two-1", "STEP1_HIDDEN_SUMMARY", "h3-step1")
			return
		}
		v5rWriteCompletedText(w, "ctx-two-1", "FINAL_REPLY", "h4-step2a", "h5-step2b")
	}))
	defer server.Close()

	p := newTestProvider(t, &config.Config{
		ModelGateway: server.URL, UsageAPIHost: server.URL,
		NativeTools: true, NativeV5: true, NativeContinuation: true, NativeMultiModelContinuation: true,
		NativeRetries: 0, NativeHistoryTTL: config.SecondsPerDay,
	}, newTestDB(t))
	p.billing = nil
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rec := addTestAccount(t, p, "user-v5-twostep", time.Now().Unix()+3600)
	insertTestCatalog(t, p, "m1")
	acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}
	convKey := "conv-v5-twostep"
	req, sess := v5rSetupInterjection(t, p, acct, convKey)

	stream, err := p.OpenChat(ctx, req, acct)
	if err != nil {
		t.Fatalf("OpenChat interjection: %v", err)
	}
	var text strings.Builder
	for {
		ev, nerr := stream.Next(ctx)
		if nerr == io.EOF {
			break
		}
		if nerr != nil {
			t.Fatalf("stream.Next: %v", nerr)
		}
		if ev.Type == model.EventError && ev.Err != nil {
			t.Fatalf("unexpected error event: %+v", ev.Err)
		}
		if ev.Type == model.EventTextDelta {
			text.WriteString(ev.Text)
		}
	}
	_ = stream.Close()

	mu.Lock()
	defer mu.Unlock()
	if got := text.String(); got != "FINAL_REPLY" || strings.Contains(got, "STEP1_HIDDEN_SUMMARY") {
		t.Fatalf("client text = %q, want only FINAL_REPLY (no STEP1_HIDDEN_SUMMARY)", got)
	}
	if len(bodies) != 2 {
		t.Fatalf("upstream generate requests = %d, want exactly 2", len(bodies))
	}
	b1, b2 := bodies[0], bodies[1]
	// Step 1 是纯工具结果回灌。
	input1, _ := b1["input"].(map[string]any)
	tr1, _ := input1["tool_results"].(map[string]any)
	if tr1 == nil {
		t.Fatalf("step 1 input must be tool_results, got %+v", input1)
	}
	rawTR, _ := json.Marshal(tr1)
	if !strings.Contains(string(rawTR), "banana-771") {
		t.Fatalf("step 1 tool_results missing banana-771: %s", string(rawTR))
	}
	if cid, _ := b1["context_id"].(string); cid != "ctx-two-1" {
		t.Fatalf("step 1 context_id = %q", cid)
	}
	// Step 2 同会话 resume：含插话文本、不含工具结果暗号、带同一 context_id 与第一步更新后的 history_id_list。
	prompt2 := v5rPromptText(b2, "input", "user_message", "messages")
	if !strings.Contains(prompt2, "pineapple-992") {
		t.Fatalf("step 2 prompt missing interjection pineapple-992: %q", prompt2)
	}
	if strings.Contains(prompt2, "banana-771") || strings.Contains(prompt2, "STEP1_HIDDEN_SUMMARY") {
		t.Fatalf("step 2 prompt must not contain tool result content or step1 summary: %q", prompt2)
	}
	if cid, _ := b2["context_id"].(string); cid != "ctx-two-1" {
		t.Fatalf("step 2 context_id = %q, want ctx-two-1", cid)
	}
	hids2 := capturedStringList(b2["history_id_list"])
	foundStep1Hist := false
	for _, h := range hids2 {
		if h == "h3-step1" {
			foundStep1Hist = true
		}
	}
	if !foundStep1Hist || len(hids2) < 3 {
		t.Fatalf("step 2 history_id_list should include step1 history h3-step1, got %v", hids2)
	}

	list, lerr := p.nativeSessions.List(ctx, convKey)
	if lerr != nil {
		t.Fatalf("list sessions: %v", lerr)
	}
	var found *upstream.NativeSession
	for _, item := range list {
		if item.ConversationID == sess.ConversationID {
			found = item
		}
	}
	if found == nil {
		t.Fatalf("bookmark for conversation %s missing: %+v", sess.ConversationID, list)
	}
	if found.ContSig != assistantTextSig("FINAL_REPLY") {
		t.Fatalf("bookmark ContSig = %q, want assistantTextSig(FINAL_REPLY)", found.ContSig)
	}
	if len(found.Pending) != 0 {
		t.Fatalf("bookmark Pending = %+v, want empty", found.Pending)
	}
	if found.ChainSig != historyChainSigWithReply(req.Messages, "FINAL_REPLY") {
		t.Fatalf("bookmark ChainSig mismatch")
	}
	if found.ContextID != "ctx-two-1" {
		t.Fatalf("bookmark ContextID = %q, want ctx-two-1", found.ContextID)
	}
}

// 5. 插话 Step 1 后又产出客户端工具调用：不重放、不丢上下文，Step 1 结果直接交回客户端并落 pending 书签，
// 插话正文暂存 DeferredFollowup，等工具循环结束后在同会话补发。
func TestV5InterjectionStep1PendingHandedBack(t *testing.T) {
	var mu sync.Mutex
	var bodies []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/agent/v5/generate" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		body := decodeCapturedNativeBody(t, r)
		mu.Lock()
		idx := len(bodies)
		bodies = append(bodies, body)
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		if idx == 0 {
			// Step 1 模型又发起新的客户端工具调用 f。
			v5WriteSSE(w, "context_config", `{"context_id":"ctx-two-1"}`)
			v5WriteSSE(w, "tool_call_delta", `{"tool_call_id":"tc-new-2","tool_name":"DeferExecuteTool","arguments_delta":"{\"toolName\":\"mcp_local_f\",\"params\":{\"x\":2}}"}`)
			v5WriteSSE(w, "tool_call_done", `{"tool_call_id":"tc-new-2","tool_name":"DeferExecuteTool"}`)
			v5WriteSSE(w, "request_completion", `{"status":"completed","finish_reason":"tool_calls"}`)
			return
		}
		// 不应再有第二次上游请求：Step 1 的 pending 已原样交回客户端，不再整段重放。
		t.Errorf("unexpected extra upstream request idx=%d", idx)
		v5rWriteCompletedText(w, "ctx-fallback-new", "FALLBACK_REPLAY_OK", "hfb1", "hfb2")
	}))
	defer server.Close()

	p := newTestProvider(t, &config.Config{
		ModelGateway: server.URL, UsageAPIHost: server.URL,
		NativeTools: true, NativeV5: true, NativeContinuation: true, NativeMultiModelContinuation: true,
		NativeRetries: 0, NativeHistoryTTL: config.SecondsPerDay,
	}, newTestDB(t))
	p.billing = nil
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rec := addTestAccount(t, p, "user-v5-twofb", time.Now().Unix()+3600)
	insertTestCatalog(t, p, "m1")
	acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}
	convKey := "conv-v5-twofb"
	req, _ := v5rSetupInterjection(t, p, acct, convKey)

	stream, err := p.OpenChat(ctx, req, acct)
	if err != nil {
		t.Fatalf("OpenChat fallback: %v", err)
	}
	var text strings.Builder
	var toolIDs []string
	for {
		ev, nerr := stream.Next(ctx)
		if nerr == io.EOF {
			break
		}
		if nerr != nil {
			t.Fatalf("stream.Next: %v", nerr)
		}
		if ev.Type == model.EventError && ev.Err != nil {
			t.Fatalf("unexpected error event: %+v", ev.Err)
		}
		if ev.Type == model.EventTextDelta {
			text.WriteString(ev.Text)
		}
		if ev.ToolCall != nil && ev.ToolCall.ID != "" {
			toolIDs = append(toolIDs, ev.ToolCall.ID)
		}
	}
	_ = stream.Close()

	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != 1 {
		t.Fatalf("upstream requests = %d, want 1 (step 1 handed back, no full replay)", len(bodies))
	}
	if text.String() != "" {
		t.Fatalf("client text = %q, want empty (step 1 only had the tool call)", text.String())
	}
	gotTool := false
	for _, id := range toolIDs {
		if id == "tc-new-2" {
			gotTool = true
		}
	}
	if !gotTool {
		t.Fatalf("client must receive step 1 pending tool call tc-new-2, got %v", toolIDs)
	}
	list, lerr := p.nativeSessions.List(ctx, convKey)
	if lerr != nil {
		t.Fatalf("list sessions: %v", lerr)
	}
	var found *upstream.NativeSession
	for _, item := range list {
		if item.ConversationID == "local-v5-twostep-1" {
			found = item
		}
	}
	if found == nil {
		t.Fatalf("pending bookmark for handed-back step1 missing: %+v", list)
	}
	if len(found.Pending) != 1 || strValue(found.Pending[0]["id"]) != "tc-new-2" {
		t.Fatalf("bookmark Pending = %+v, want tc-new-2", found.Pending)
	}
	if found.ContextID != "ctx-two-1" || len(found.HistoryIDs) == 0 {
		t.Fatalf("bookmark must stay on ctx-two-1 with history ids, got context=%q history=%v", found.ContextID, found.HistoryIDs)
	}
	if !strings.HasPrefix(found.ChainSig, "pp1:") {
		t.Fatalf("bookmark ChainSig = %q, want pp1: prefix", found.ChainSig)
	}
	if !strings.Contains(found.DeferredFollowup, "pineapple-992") {
		t.Fatalf("bookmark DeferredFollowup = %q, want queued interjection pineapple-992", found.DeferredFollowup)
	}
}

// 5b. 暂存待送插话在后续工具循环结束后补发：pending 工具结果回灌 -> Step 1 正文被吞 -> 同会话 Step 2 补发插话；
// 客户端只看到插话回答，书签清空 Pending/DeferredFollowup。
func TestV5DeferredFollowupDeliveredAfterToolLoop(t *testing.T) {
	var mu sync.Mutex
	var bodies []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/agent/v5/generate" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		body := decodeCapturedNativeBody(t, r)
		mu.Lock()
		idx := len(bodies)
		bodies = append(bodies, body)
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		switch idx {
		case 0:
			// 第 1 轮插话两步 Step 1：模型又发起新的客户端工具调用 tc-new-2。
			v5WriteSSE(w, "context_config", `{"context_id":"ctx-two-1"}`)
			v5WriteSSE(w, "tool_call_delta", `{"tool_call_id":"tc-new-2","tool_name":"DeferExecuteTool","arguments_delta":"{\"toolName\":\"mcp_local_f\",\"params\":{\"x\":2}}"}`)
			v5WriteSSE(w, "tool_call_done", `{"tool_call_id":"tc-new-2","tool_name":"DeferExecuteTool"}`)
			v5WriteSSE(w, "request_completion", `{"status":"completed","finish_reason":"tool_calls"}`)
		case 1:
			// 第 2 轮先纯回灌 tc-new-2 的工具结果，Step 1 给出最终正文（应被吞掉后补发送插话）。
			v5rWriteCompletedText(w, "ctx-two-1", "ROUND2_STEP1_SUMMARY", "h3-round2")
		default:
			// Step 2 同会话发暂存的插话正文。
			v5rWriteCompletedText(w, "ctx-two-1", "DEFERRED_ANSWER", "h4-step2")
		}
	}))
	defer server.Close()

	p := newTestProvider(t, &config.Config{
		ModelGateway: server.URL, UsageAPIHost: server.URL,
		NativeTools: true, NativeV5: true, NativeContinuation: true, NativeMultiModelContinuation: true,
		NativeRetries: 0, NativeHistoryTTL: config.SecondsPerDay,
	}, newTestDB(t))
	p.billing = nil
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rec := addTestAccount(t, p, "user-v5-defer", time.Now().Unix()+3600)
	insertTestCatalog(t, p, "m1")
	acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}
	convKey := "conv-v5-defer"
	req1, _ := v5rSetupInterjection(t, p, acct, convKey)

	// 第 1 轮：拿到 Step 1 新产出的客户端工具调用，书签暂存插话。
	s1, err := p.OpenChat(ctx, req1, acct)
	if err != nil {
		t.Fatalf("OpenChat round1: %v", err)
	}
	sawTool := false
	for {
		ev, nerr := s1.Next(ctx)
		if nerr == io.EOF {
			break
		}
		if nerr != nil {
			t.Fatalf("round1 Next: %v", nerr)
		}
		if ev.Type == model.EventError && ev.Err != nil {
			t.Fatalf("unexpected round1 error: %+v", ev.Err)
		}
		if ev.ToolCall != nil && ev.ToolCall.ID == "tc-new-2" {
			sawTool = true
		}
	}
	_ = s1.Close()
	if !sawTool {
		t.Fatal("round1 must hand back tool call tc-new-2")
	}

	// 第 2 轮：客户端回传 tc-new-2 的工具结果（带完整历史）。
	req2 := &model.ChatRequest{
		RequestID: "req-two-step-2", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: v5TestTool(),
		Messages: append(append([]model.Message(nil), req1.Messages...),
			v5rToolCallAssistant("tc-new-2", "f", `{"x":2}`),
			v5rToolResultMsg("tc-new-2", "banana-222"),
		),
	}
	s2, err := p.OpenChat(ctx, req2, acct)
	if err != nil {
		t.Fatalf("OpenChat round2: %v", err)
	}
	var text strings.Builder
	for {
		ev, nerr := s2.Next(ctx)
		if nerr == io.EOF {
			break
		}
		if nerr != nil {
			t.Fatalf("round2 Next: %v", nerr)
		}
		if ev.Type == model.EventError && ev.Err != nil {
			t.Fatalf("unexpected round2 error: %+v", ev.Err)
		}
		if ev.Type == model.EventTextDelta {
			text.WriteString(ev.Text)
		}
	}
	_ = s2.Close()

	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != 3 {
		t.Fatalf("upstream requests = %d, want 3 (handback + deferred step1 + step2)", len(bodies))
	}
	if got := text.String(); got != "DEFERRED_ANSWER" || strings.Contains(got, "ROUND2_STEP1_SUMMARY") {
		t.Fatalf("client text = %q, want only DEFERRED_ANSWER", got)
	}
	// 第 2 次请求：纯工具结果回灌到同一 context。
	b2 := bodies[1]
	input2, _ := b2["input"].(map[string]any)
	tr2, _ := input2["tool_results"].(map[string]any)
	if tr2 == nil {
		t.Fatalf("deferred step1 must be tool_results commit, got %+v", input2)
	}
	rawTR, _ := json.Marshal(tr2)
	if !strings.Contains(string(rawTR), "banana-222") {
		t.Fatalf("deferred step1 tool_results missing banana-222: %s", string(rawTR))
	}
	if cid, _ := b2["context_id"].(string); cid != "ctx-two-1" {
		t.Fatalf("deferred step1 context_id = %q, want ctx-two-1", cid)
	}
	// 第 3 次请求：同会话 resume 只发暂存的插话正文。
	b3 := bodies[2]
	prompt3 := v5rPromptText(b3, "input", "user_message", "messages")
	if !strings.Contains(prompt3, "pineapple-992") {
		t.Fatalf("deferred step2 prompt missing queued interjection: %q", prompt3)
	}
	if strings.Contains(prompt3, "banana-222") || strings.Contains(prompt3, "ROUND2_STEP1_SUMMARY") {
		t.Fatalf("deferred step2 prompt must not repeat tool result or step1 summary: %q", prompt3)
	}
	if cid, _ := b3["context_id"].(string); cid != "ctx-two-1" {
		t.Fatalf("deferred step2 context_id = %q, want ctx-two-1", cid)
	}
	list, lerr := p.nativeSessions.List(ctx, convKey)
	if lerr != nil {
		t.Fatalf("list sessions: %v", lerr)
	}
	var found *upstream.NativeSession
	for _, item := range list {
		if item.ConversationID == "local-v5-twostep-1" {
			found = item
		}
	}
	if found == nil {
		t.Fatalf("bookmark after deferred delivery missing: %+v", list)
	}
	if len(found.Pending) != 0 || found.DeferredFollowup != "" {
		t.Fatalf("bookmark after deferred delivery = pending %d deferred %q, want both empty", len(found.Pending), found.DeferredFollowup)
	}
	if found.ContSig != assistantTextSig("DEFERRED_ANSWER") {
		t.Fatalf("bookmark ContSig = %q, want assistantTextSig(DEFERRED_ANSWER)", found.ContSig)
	}
}

// 6. history_missing：上游 SSE 返回 history_required 或 missing_history -> 客户端拿到 code=history_missing、502、AccountFault=false，本地坏书签被清。
func TestV5HistoryMissingClearsBookmarkAndReturns502(t *testing.T) {
	cases := []struct {
		name  string
		write func(w http.ResponseWriter)
	}{
		{
			name: "request_completion_history_required",
			write: func(w http.ResponseWriter) {
				w.Header().Set("Content-Type", "text/event-stream")
				v5WriteSSE(w, "request_completion", `{"status":"history_required","finish_reason":"stop"}`)
			},
		},
		{
			name: "missing_history_event",
			write: func(w http.ResponseWriter) {
				w.Header().Set("Content-Type", "text/event-stream")
				v5WriteSSE(w, "missing_history", `{"history_ids":["h-dead"]}`)
				v5WriteSSE(w, "request_completion", `{"status":"completed","finish_reason":"stop"}`)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = decodeCapturedNativeBody(t, r)
				tc.write(w)
			}))
			defer server.Close()
			p := newTestProvider(t, &config.Config{
				ModelGateway: server.URL, UsageAPIHost: server.URL,
				NativeTools: true, NativeV5: true, NativeContinuation: true, NativeMultiModelContinuation: true,
				NativeRetries: 0, NativeHistoryTTL: config.SecondsPerDay,
			}, newTestDB(t))
			p.billing = nil
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			rec := addTestAccount(t, p, "user-v5-hm-"+tc.name, time.Now().Unix()+3600)
			insertTestCatalog(t, p, "m1")
			acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}
			convKey := "conv-v5-hm-" + tc.name
			prev := []model.Message{v5rUserMsg("q-hm-1"), v5rAssistantMsg("a-hm-1")}
			sess := &upstream.NativeSession{
				ConversationKey: convKey, ConversationID: "local-conv-hm-dead", AccountID: acct.ID,
				Protocol: "v5", ContextID: "ctx-dead-hm", Model: modelKey("ide-m1"),
				HistoryIDs: []string{"h-dead"}, ContSig: assistantTextSig("a-hm-1"), ChainSig: historyChainSig(prev),
				UpdatedAt: time.Now().Unix(),
			}
			if err := p.nativeSessions.Save(ctx, sess); err != nil {
				t.Fatalf("save session: %v", err)
			}
			req := &model.ChatRequest{RequestID: "req-hm-" + tc.name, ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: v5TestTool(),
				Messages: append(append([]model.Message(nil), prev...), v5rUserMsg("q-hm-2"))}
			stream, err := p.OpenChat(ctx, req, acct)
			if err != nil {
				t.Fatalf("OpenChat: %v", err)
			}
			var gotErr *model.APIError
			for {
				ev, nerr := stream.Next(ctx)
				if nerr == io.EOF {
					break
				}
				if nerr != nil {
					t.Fatalf("Next: %v", nerr)
				}
				if ev.Type == model.EventError && ev.Err != nil {
					gotErr = ev.Err
				}
			}
			_ = stream.Close()
			if gotErr == nil || gotErr.Code != "history_missing" || gotErr.Status != http.StatusBadGateway {
				t.Fatalf("got error %+v, want code=history_missing status=502", gotErr)
			}
			if gotErr.AccountFault != nil && *gotErr.AccountFault {
				t.Fatalf("history_missing must have AccountFault=false, got %+v", gotErr)
			}
			if list, lerr := p.nativeSessions.ListMeta(ctx, convKey); lerr != nil {
				t.Fatalf("ListMeta: %v", lerr)
			} else {
				for _, item := range list {
					if item.ConversationID == sess.ConversationID {
						t.Fatalf("bad bookmark should have been cleared, still present: %+v", item)
					}
				}
			}
		})
	}
}

// 补充：插话两步 Step 1 回灌时上游返回 history_missing 也清本地坏书签并直接返回 502（不进入 Step 2）。
func TestV5InterjectionStep1HistoryMissing(t *testing.T) {
	var hits int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = decodeCapturedNativeBody(t, r)
		hits++
		w.Header().Set("Content-Type", "text/event-stream")
		v5WriteSSE(w, "request_completion", `{"status":"history_required","finish_reason":"stop"}`)
	}))
	defer server.Close()
	p := newTestProvider(t, &config.Config{
		ModelGateway: server.URL, UsageAPIHost: server.URL,
		NativeTools: true, NativeV5: true, NativeContinuation: true, NativeMultiModelContinuation: true,
		NativeRetries: 0, NativeHistoryTTL: config.SecondsPerDay,
	}, newTestDB(t))
	p.billing = nil
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	rec := addTestAccount(t, p, "user-v5-s1-hm", time.Now().Unix()+3600)
	insertTestCatalog(t, p, "m1")
	acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}
	convKey := "conv-v5-s1-hm"
	req, _ := v5rSetupInterjection(t, p, acct, convKey)

	stream, err := p.OpenChat(ctx, req, acct)
	if err != nil {
		t.Fatalf("OpenChat: %v", err)
	}
	var gotErr *model.APIError
	for {
		ev, nerr := stream.Next(ctx)
		if nerr == io.EOF {
			break
		}
		if nerr != nil {
			t.Fatalf("Next: %v", nerr)
		}
		if ev.Type == model.EventError && ev.Err != nil {
			gotErr = ev.Err
		}
	}
	_ = stream.Close()
	if hits != 1 {
		t.Fatalf("upstream hits = %d, want 1 (must not enter step 2)", hits)
	}
	if gotErr == nil || gotErr.Code != "history_missing" || gotErr.Status != http.StatusBadGateway {
		t.Fatalf("got error %+v, want history_missing 502", gotErr)
	}
	if list, _ := p.nativeSessions.List(ctx, convKey); len(list) != 0 {
		t.Fatalf("pending bad bookmark should be cleared after step1 history_missing, got %+v", list)
	}
}
