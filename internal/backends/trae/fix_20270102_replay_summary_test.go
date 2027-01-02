package trae

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/many-mouth/many-mouth/internal/backends/trae/upstream"
	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/model"
)

func summaryTestMeasure(budgetField string) func(string) int {
	return func(text string) int {
		raw, _ := json.Marshal(map[string]string{"text_content": text})
		// 模拟 JSON 包装开销 ~64 字节
		return len(raw) + 64
	}
}

func TestPrepareUnifiedReplayModelSummaryFirst(t *testing.T) {
	budget := 120 * 1024
	buildPrompt := func(s string) string { return s + "\n[rules]" }
	measure := summaryTestMeasure("user_input")

	// 构造超预算纯用户轮：system + 大量旧消息 + 最近若干条 + 最后一条用户压缩指令。
	var msgs []model.Message
	msgs = append(msgs, model.Message{Role: model.RoleSystem, Content: []model.ContentPart{{Type: "text", Text: "SYS_KEEP_ME"}}})
	for i := 0; i < 40; i++ {
		role := model.RoleUser
		if i%2 == 1 {
			role = model.RoleAssistant
		}
		msgs = append(msgs, model.Message{Role: role, Content: []model.ContentPart{{Type: "text", Text: fmt.Sprintf("OLD_BLOCK_%02d ", i) + strings.Repeat(fmt.Sprintf("x%d", i%10), 5000)}}})
	}
	const finalInstruction = "FINAL_COMPACTION_INSTRUCTION_SUMMARIZE_PLEASE"
	msgs = append(msgs, model.Message{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: finalInstruction}}})

	t.Run("summarizes old history only and preserves instruction verbatim", func(t *testing.T) {
		calls := 0
		var gotOldText string
		res := prepareUnifiedReplay(UnifiedReplayInput{
			Messages:    msgs,
			BudgetBytes: budget,
			BuildPrompt: buildPrompt,
			Measure:     measure,
			SummarizeOld: func(oldText string) (string, bool) {
				calls++
				gotOldText = oldText
				return "ROLLED_MODEL_SUMMARY_KEY_FACT_42 文件 a.go 已修改，暗号 bluebird-77。", true
			},
		})
		if calls != 1 {
			t.Fatalf("SummarizeOld calls = %d, want 1", calls)
		}
		if !strings.Contains(gotOldText, "OLD_BLOCK_00") {
			t.Fatal("oldText passed to summarizer should include early history blocks")
		}
		if strings.Contains(gotOldText, finalInstruction) {
			t.Fatal("client final user instruction/compaction prompt must NOT be fed into rolling summary input")
		}
		if !res.Compacted || res.Partial {
			t.Fatalf("summary-first success should set Compacted=true Partial=false, got %+v", res)
		}
		for _, want := range []string{"[前情摘要]", "ROLLED_MODEL_SUMMARY_KEY_FACT_42", "SYS_KEEP_ME", finalInstruction} {
			if !strings.Contains(res.Prompt, want) {
				t.Fatalf("summarized prompt missing %q", want)
			}
		}
		if strings.Contains(res.Prompt, "[folded ") || strings.Contains(res.Prompt, "history truncated") {
			t.Fatal("summarized prompt fitting in budget must not contain fold/cut markers")
		}
		if measure(res.Prompt) > budget {
			t.Fatalf("summarized prompt exceeds budget: %d > %d", measure(res.Prompt), budget)
		}
	})

	t.Run("summary survives when summary plus recent tail itself exceeds budget", func(t *testing.T) {
		// 返回一个很大的摘要，使 摘要+最近窗口 超预算，触发 trimReplayAtomicGroups 保护摘要兜底。
		bigSummary := "SUMMARY_HEAD_ANCHOR " + strings.Repeat("摘", 60000)
		res := prepareUnifiedReplay(UnifiedReplayInput{
			Messages:    msgs,
			BudgetBytes: budget,
			BuildPrompt: buildPrompt,
			Measure:     measure,
			SummarizeOld: func(string) (string, bool) {
				return bigSummary, true
			},
		})
		if !strings.Contains(res.Prompt, "SUMMARY_HEAD_ANCHOR") {
			t.Fatal("protected summary head must survive even when fallback trim runs")
		}
		if !strings.Contains(res.Prompt, finalInstruction) {
			t.Fatal("client final user instruction must survive fallback trim verbatim")
		}
		if measure(res.Prompt) > budget {
			t.Fatalf("after fallback trim Measure=%d still exceeds budget %d", measure(res.Prompt), budget)
		}
	})

	t.Run("summary failure falls back to local fold and keeps pairing", func(t *testing.T) {
		res := prepareUnifiedReplay(UnifiedReplayInput{
			Messages:    msgs,
			BudgetBytes: budget,
			BuildPrompt: buildPrompt,
			Measure:     measure,
			SummarizeOld: func(string) (string, bool) {
				return "", false
			},
		})
		if !strings.Contains(res.Prompt, finalInstruction) {
			t.Fatal("final instruction missing on fallback")
		}
		if measure(res.Prompt) > budget {
			t.Fatalf("fallback prompt exceeds budget: %d > %d", measure(res.Prompt), budget)
		}
	})

	t.Run("work turn never calls model summarizer", func(t *testing.T) {
		workMsgs := append([]model.Message{}, msgs[:len(msgs)-1]...)
		workMsgs = append(workMsgs,
			model.Message{Role: model.RoleAssistant, ToolCalls: []model.ToolCall{{ID: "tc_work_1", Type: "function", Function: model.ToolFunction{Name: "Read", Arguments: `{"path":"a.go"}`}}}},
			model.Message{Role: model.RoleTool, ToolCallID: "tc_work_1", Content: []model.ContentPart{{Type: "text", Text: "WORK_RESULT"}}})
		called := false
		res := prepareUnifiedReplay(UnifiedReplayInput{
			Messages:    workMsgs,
			BudgetBytes: budget,
			BuildPrompt: buildPrompt,
			Measure:     measure,
			SummarizeOld: func(string) (string, bool) {
				called = true
				return "SHOULD_NOT_HAPPEN", true
			},
		})
		if called {
			t.Fatal("work loop tail must not call model summarizer")
		}
		if strings.Contains(res.Prompt, "SHOULD_NOT_HAPPEN") {
			t.Fatal("unexpected summary in work turn prompt")
		}
	})
}

func TestSplitSummaryChunksPreservesAllBytesAndUTF8(t *testing.T) {
	var parts []string
	for i := 0; i < 30; i++ {
		parts = append(parts, fmt.Sprintf("段落%d：", i)+strings.Repeat("中文abc", 800))
	}
	src := strings.Join(parts, "\n\n")
	chunks := splitSummaryChunks(src, 16*1024)
	if len(chunks) < 2 {
		t.Fatalf("expected multiple chunks, got %d", len(chunks))
	}
	var rejoined []string
	for i, c := range chunks {
		if len(c) > 16*1024 {
			t.Fatalf("chunk %d exceeds maxBytes: %d", i, len(c))
		}
		// 只把非空拼接块还原对比（split 忽略纯空白分隔块）
		rejoined = append(rejoined, strings.Split(c, "\n\n")...)
	}
	if strings.Join(rejoined, "\n\n") != src {
		t.Fatal("rejoined chunks must equal original text exactly")
	}
}

// 验证真实 HTTP 层滚动总结：每段独立新会话、上一段摘要拼进下一段输入、使用请求选定的模型、输出取最后一段摘要。
func TestRollingSummaryHTTPModelUsesRequestedModelAndRolls(t *testing.T) {
	var mu sync.Mutex
	var prompts []string
	var convIDs []string
	var models []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == upstream.NativeCreatePath {
			body := decodeCapturedNativeBody(t, r)
			prompt := capturedUserText(body, "user_input", "messages")
			mu.Lock()
			idx := len(prompts)
			prompts = append(prompts, prompt)
			convIDs = append(convIDs, strValue(body["conversation_id"]))
			models = append(models, strValue(body["config_name"]))
			mu.Unlock()
			reply := fmt.Sprintf("SUMMARY_STEP_%d_FACT: 关键结论第%d段已记录，含路径 /src/file_%d.go 与暗号 secret-%d。", idx+1, idx+1, idx+1, idx+100)
			w.Header().Set("Content-Type", "text/event-stream")
			v3rWriteNormalReply(w, fmt.Sprintf("task-sum-%d", idx), reply, fmt.Sprintf("h%d-a", idx), fmt.Sprintf("h%d-b", idx))
			return
		}
		if strings.HasSuffix(r.URL.Path, "history_state") {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"message":"ok"}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	p := newTestProvider(t, &config.Config{
		ModelGateway: server.URL, UsageAPIHost: server.URL, NativeTools: true, NativeV5: false,
		NativeContinuation: true, NativeRetries: 0, NativeHistoryTTL: config.SecondsPerDay,
	}, newTestDB(t))
	p.billing = nil
	rec := addTestAccount(t, p, "user-sum-http-"+t.Name(), time.Now().Unix()+3600)
	insertTestCatalog(t, p, "m1")
	acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}

	// 4 个独立段落，每段约 14.5KB（< segBytes 20KB，两块相加 > 20KB），确保恰好切成 4 段。
	block := func(tag string) string { return "【" + tag + "】" + strings.Repeat("内容abc", 1600) }
	text := block("SEG_A") + "\n\n" + block("SEG_B") + "\n\n" + block("SEG_C") + "\n\n" + block("SEG_D")

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	req := &model.ChatRequest{RequestID: "sum-e2e", Model: "ide-m1"}
	out, ok := p.summarizeOldTextRolling(ctx, req, acct, text, 20*1024, "")
	if !ok {
		t.Fatalf("summarizeOldTextRolling failed, out=%q", out)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(prompts) != 4 {
		t.Fatalf("expected 4 summary calls, got %d", len(prompts))
	}
	if !strings.Contains(out, "SUMMARY_STEP_4_FACT") {
		t.Fatalf("final summary should be last rolling summary, got %q", out[:min(200, len(out))])
	}
	seenConv := map[string]bool{}
	for i, convID := range convIDs {
		if convID == "" || seenConv[convID] {
			t.Fatalf("summary call %d must use its own fresh isolated upstream conversation_id, got %q", i, convID)
		}
		seenConv[convID] = true
		if models[i] != "m1" {
			t.Fatalf("summary call %d must use request's model config m1, got %q", i, models[i])
		}
		if i == 0 && !strings.Contains(prompts[i], "（暂无，这是第一段）") {
			t.Fatal("first chunk prompt must mark empty previous summary")
		}
		if i > 0 {
			wantPrev := fmt.Sprintf("SUMMARY_STEP_%d_FACT", i)
			if !strings.Contains(prompts[i], wantPrev) {
				t.Fatalf("chunk %d prompt must carry previous rolling summary %s", i+1, wantPrev)
			}
		}
	}
	for i, tag := range []string{"【SEG_A】", "【SEG_B】", "【SEG_C】", "【SEG_D】"} {
		if !strings.Contains(prompts[i], tag) {
			t.Fatalf("chunk prompt %d missing its own segment tag %s", i, tag)
		}
		for j, other := range []string{"【SEG_A】", "【SEG_B】", "【SEG_C】", "【SEG_D】"} {
			if i != j && strings.Contains(prompts[i], other) {
				t.Fatalf("chunk prompt %d leaked another segment's tag %s", i, other)
			}
		}
	}
}

func TestV5OverBudgetCompactionReplayUsesModelSummaryAndPassesThroughResponse(t *testing.T) {
	var mu sync.Mutex
	var sumPrompts []string
	var mainBodies []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/agent/v5/generate" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"code":null,"message":"ok"}`))
			return
		}
		body := decodeCapturedNativeBody(t, r)
		prompt := v5rPromptText(body, "input", "user_message", "messages")
		if strings.Contains(prompt, "你是网关内部的上下文压缩器") {
			mu.Lock()
			sumPrompts = append(sumPrompts, prompt)
			mu.Unlock()
			w.Header().Set("Content-Type", "text/event-stream")
			v5rWriteCompletedText(w, "ctx-sum", "内部摘要：旧轮次讨论了重构目标，关键文件 main.go 已改，暗号 rolling-ok-123，未完成测试验证。", "hs1", "hs2")
			return
		}
		mu.Lock()
		mainBodies = append(mainBodies, body)
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		v5rWriteCompletedText(w, "ctx-main", "CLIENT_FORMATTED_SUMMARY: 最终交付给客户端的总结正文", "hm1", "hm2")
	}))
	defer server.Close()

	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{
		ModelGateway: server.URL, UsageAPIHost: server.URL,
		NativeTools: true, NativeV5: true, NativeContinuation: true, NativeMultiModelContinuation: true,
		NativeRetries: 0, NativeHistoryTTL: config.SecondsPerDay,
	}, db)
	p.billing = nil
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	rec := addTestAccount(t, p, "user-v5-sum-"+t.Name(), time.Now().Unix()+3600)
	insertTestCatalog(t, p, "m1")
	acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}

	const clientCompactPrompt = "CLIENT_COMPACT_TEMPLATE: 请按指定格式总结以上对话，输出 Markdown 列表"
	var msgs []model.Message
	msgs = append(msgs, v5rUserMsg("SYS_OR_INIT"))
	for i := 0; i < 60; i++ {
		role := model.RoleUser
		if i%2 == 1 {
			role = model.RoleAssistant
		}
		msgs = append(msgs, model.Message{Role: role, Content: []model.ContentPart{{Type: "text", Text: fmt.Sprintf("OLD_SEG_%02d ", i) + strings.Repeat("旧内容abc", 3000)}}})
	}
	msgs = append(msgs, v5rUserMsg(clientCompactPrompt))

	req := &model.ChatRequest{RequestID: "v5-sum-e2e", ConversationID: "conv-v5-sum-e2e", Model: "ide-m1", Stream: true, Messages: msgs}
	stream, err := p.OpenChat(ctx, req, acct)
	if err != nil {
		t.Fatalf("OpenChat: %v", err)
	}
	gotText, errs, _ := v3rDrain(ctx, stream)
	if len(errs) > 0 {
		t.Fatalf("replay returned errors: %+v", errs)
	}
	if gotText != "CLIENT_FORMATTED_SUMMARY: 最终交付给客户端的总结正文" {
		t.Fatalf("client must receive model's verbatim summary response, got %q", gotText)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(sumPrompts) == 0 {
		t.Fatal("expected internal model summary calls for over-budget user turn")
	}
	for i, sp := range sumPrompts {
		if strings.Contains(sp, "CLIENT_COMPACT_TEMPLATE") {
			t.Fatalf("summary call %d must not include client's compaction instruction", i)
		}
	}
	if len(mainBodies) != 1 {
		t.Fatalf("expected exactly 1 main replay upstream request, got %d", len(mainBodies))
	}
	mb := mainBodies[0]
	if got := v5rUserMessageJSONBytes(t, mb); got > NativeV5ReplayMaxBytes {
		t.Fatalf("main replay user_message JSON %d exceeds budget %d", got, NativeV5ReplayMaxBytes)
	}
	mainPrompt := v5rPromptText(mb, "input", "user_message", "messages")
	if !strings.Contains(mainPrompt, "[前情摘要]") || !strings.Contains(mainPrompt, "rolling-ok-123") {
		t.Fatal("main replay prompt must carry model-generated rolling summary")
	}
	if !strings.Contains(mainPrompt, clientCompactPrompt) {
		t.Fatal("main replay prompt must keep client's compaction instruction verbatim")
	}
	if strings.Contains(mainPrompt, "OLD_SEG_00") {
		t.Fatal("old history should have been summarized into summary block instead of raw-dumped or folded")
	}
	if strings.Contains(mainPrompt, "[folded ") || strings.Contains(mainPrompt, "history truncated") {
		t.Fatal("summary that fits budget must not fall back to mechanical fold/cut")
	}
}
