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

// 非工作轮（新用户消息）字节预算超：必须走模型分段总结，不能先去裁切旧消息。
func TestNewUserTurnOverByteBudgetTriggersModelSummary(t *testing.T) {
	var msgs []model.Message
	msgs = append(msgs, model.Message{Role: model.RoleSystem, Content: []model.ContentPart{{Type: "text", Text: "SYS_PROMPT_KEEP"}}})
	for i := 0; i < 200; i++ {
		role := model.RoleUser
		if i%2 == 1 {
			role = model.RoleAssistant
		}
		tag := fmt.Sprintf("TURN_TAG_%03d ", i)
		msgs = append(msgs, model.Message{Role: role, Content: []model.ContentPart{{Type: "text", Text: tag + strings.Repeat("旧轮内容段", 500)}}})
	}
	const lastUser = "最后一条用户原话_一字不动_附图片说明"
	msgs = append(msgs, model.Message{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: lastUser}}})

	measure := func(s string) int {
		raw, _ := json.Marshal(map[string]string{"text_content": s})
		return len(raw) + 128
	}
	buildPrompt := func(s string) string { return s + "\n[rules]" }
	rawJoined := upstream.JoinNativeBlocks(upstream.RenderMessageBlocks(msgs, nil, -1), 0)
	if measure(buildPrompt(rawJoined)) <= NativeV5ReplayMaxBytes {
		t.Fatalf("fixture should exceed byte budget: %d <= %d", measure(buildPrompt(rawJoined)), NativeV5ReplayMaxBytes)
	}

	called := false
	res := prepareUnifiedReplay(UnifiedReplayInput{
		Messages:    msgs,
		BudgetBytes: NativeV5ReplayMaxBytes,
		BuildPrompt: buildPrompt,
		Measure:     measure,
		SummarizeOld: func(oldText string) (string, bool) {
			called = true
			if strings.Contains(oldText, lastUser) {
				t.Fatal("last user message must not be fed into summarizer")
			}
			return "模型分段摘要_关键结论与路径已保留", true
		},
	})
	if !called {
		t.Fatal("new user turn over byte budget must trigger model summary (not local trim)")
	}
	if !res.Compacted || !strings.Contains(res.Prompt, replaySummaryHeader+"模型分段摘要_关键结论与路径已保留") {
		t.Fatalf("expected model summary block, got Compacted=%v", res.Compacted)
	}
	if strings.Contains(res.Prompt, "[folded ") || strings.Contains(res.Prompt, "history truncated") {
		t.Fatal("summary that fits budget must not fall back to local fold/cut")
	}
	if !strings.Contains(res.Prompt, lastUser) {
		t.Fatal("last user message must remain verbatim")
	}
}

// 工作轮（工具循环中）即使超预算也只走本地裁切，不调用模型总结。
func TestWorkLoopOverBudgetNeverCallsModelSummary(t *testing.T) {
	msgs := []model.Message{
		{Role: model.RoleSystem, Content: []model.ContentPart{{Type: "text", Text: "SYS"}}},
	}
	for i := 0; i < 60; i++ {
		msgs = append(msgs, model.Message{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: fmt.Sprintf("OLD_%02d ", i) + strings.Repeat("旧内容abc", 1500)}}})
	}
	msgs = append(msgs,
		model.Message{Role: model.RoleAssistant, ToolCalls: []model.ToolCall{{ID: "tc1", Type: "function", Function: model.ToolFunction{Name: "Read", Arguments: `{"path":"a.go"}`}}}},
		model.Message{Role: model.RoleTool, ToolCallID: "tc1", Content: []model.ContentPart{{Type: "text", Text: strings.Repeat("工具输出", 20000)}}},
	)
	measure := func(s string) int {
		raw, _ := json.Marshal(map[string]string{"text_content": s})
		return len(raw) + 128
	}
	buildPrompt := func(s string) string { return s + "\n[rules]" }
	called := false
	res := prepareUnifiedReplay(UnifiedReplayInput{
		Messages:    msgs,
		BudgetBytes: 120 * 1024,
		BuildPrompt: buildPrompt,
		Measure:     measure,
		SummarizeOld: func(string) (string, bool) {
			called = true
			return "SHOULD_NOT_HAPPEN", true
		},
	})
	if called {
		t.Fatal("work loop must never call model summarizer")
	}
	if strings.Contains(res.Prompt, "SHOULD_NOT_HAPPEN") {
		t.Fatal("unexpected summary in work turn")
	}
	if measure(res.Prompt) > 120*1024 {
		t.Fatalf("work turn trim result exceeds budget: %d", measure(res.Prompt))
	}
}

// 并行压缩：~1MB 旧历史切成 3 块、3 个 worker 真并发、本地按序拼接不调模型 merge、低思考档位传入上游。
func TestParallelFewChunksThreeWorkersLocalJoinAndEffort(t *testing.T) {
	var mu sync.Mutex
	inflight, maxInflight := 0, 0
	var calls int
	var mergeCalls int
	var efforts []string

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/agent/v5/generate" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"message":"ok"}`))
			return
		}
		body := decodeCapturedNativeBody(t, r)
		prompt := v5rPromptText(body, "input", "user_message", "messages")
		eff := ""
		if opt, ok := body["options"].(map[string]any); ok {
			if s, ok := opt["reasoning_effort_level"].(string); ok {
				eff = s
			}
		}
		mu.Lock()
		inflight++
		if inflight > maxInflight {
			maxInflight = inflight
		}
		calls++
		idx := calls
		efforts = append(efforts, eff)
		isMerge := strings.Contains(prompt, "多份分段摘要")
		if isMerge {
			mergeCalls++
		}
		mu.Unlock()

		time.Sleep(60 * time.Millisecond)

		mu.Lock()
		inflight--
		mu.Unlock()

		w.Header().Set("Content-Type", "text/event-stream")
		v5rWriteCompletedText(w, fmt.Sprintf("ctx-fc-%d", idx),
			fmt.Sprintf("MAP_SUMMARY_%d 本段关键事实与路径 /src/f.go 已完整记录。", idx), "hf1", "hf2")
	}))
	defer server.Close()

	p := newTestProvider(t, &config.Config{
		ModelGateway: server.URL, UsageAPIHost: server.URL, NativeTools: true, NativeV5: true,
		NativeContinuation: true, NativeSummaryParallel: true,
		NativeRetries: 0, NativeHistoryTTL: config.SecondsPerDay,
	}, newTestDB(t))
	p.billing = nil
	rec := addTestAccount(t, p, "user-fc-par", time.Now().Unix()+3600)
	insertTestCatalog(t, p, "m1")
	acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}

	resolved := &upstream.ResolvedModel{
		ModelName: "ide-m1", ConfigName: "m1", Channel: "ide",
		Entry: map[string]any{
			"context_window": 1000000,
			"reasoning":      map[string]any{"levels": []any{"light", "high", "extra_high"}},
		},
	}
	req := &model.ChatRequest{RequestID: "few-chunk-par", Model: "ide-m1", ReasoningEffort: "extra_high"}
	fn := p.makeReplaySummarizer(context.Background(), req, resolved, acct)
	if fn == nil {
		t.Fatal("makeReplaySummarizer returned nil")
	}

	// 36 段 × ~28.5KB ≈ 1.026MB：V5 目标单块 360KiB -> nStart=3，每块 JSON ~350KB 远低于预算 -> 恰好 3 块。
	var parts []string
	for s := 0; s < 36; s++ {
		parts = append(parts, fmt.Sprintf("SEG_%02d ", s)+strings.Repeat("历史内容abc", 1900))
	}
	text := strings.Join(parts, "\n\n")
	out, ok := fn(text)
	if !ok {
		t.Fatalf("summarizer failed, out=%q", out)
	}

	mu.Lock()
	defer mu.Unlock()
	if calls != 3 {
		t.Fatalf("expected exactly 3 map summary calls and 0 merge calls, got calls=%d mergeCalls=%d", calls, mergeCalls)
	}
	if mergeCalls != 0 {
		t.Fatalf("local join should avoid merge model calls, mergeCalls=%d", mergeCalls)
	}
	if maxInflight != 3 {
		t.Fatalf("expected max concurrent workers = 3, got %d", maxInflight)
	}
	for i, eff := range efforts {
		if eff != "light" {
			t.Fatalf("call %d reasoning_effort_level = %q, want light", i, eff)
		}
	}
	for i := 1; i <= 3; i++ {
		want := fmt.Sprintf("MAP_SUMMARY_%d ", i)
		if !strings.Contains(out, want) {
			t.Fatalf("joined summary missing %q: %q", want, out)
		}
	}
}

func TestSummaryLightEffortSelection(t *testing.T) {
	mk := func(levels any) *upstream.ResolvedModel {
		return &upstream.ResolvedModel{Entry: map[string]any{"reasoning": map[string]any{"levels": levels}}}
	}
	if got := summaryLightEffort(mk([]any{"light", "high", "extra_high"})); got != "light" {
		t.Fatalf("light levels -> %q, want light", got)
	}
	if got := summaryLightEffort(mk([]string{"low", "high"})); got != "low" {
		t.Fatalf("low levels -> %q, want low", got)
	}
	if got := summaryLightEffort(mk([]any{"medium", "high"})); got != "" {
		t.Fatalf("unsupported low/light -> %q, want empty", got)
	}
	if got := summaryLightEffort(nil); got != "" {
		t.Fatalf("nil resolved -> %q, want empty", got)
	}
}

func TestSplitMinimalSummaryChunksLosslessAndBounded(t *testing.T) {
	var sb strings.Builder
	for i := 0; i < 400; i++ {
		fmt.Fprintf(&sb, "第%d段内容，包含符号 <>&\" 与中文换行\n\n", i%37)
		sb.WriteString(strings.Repeat("abcdefgh", 300))
		sb.WriteString("\n\n")
	}
	src := strings.TrimSpace(sb.String())
	budget := 90 * 1024
	chunks := splitMinimalSummaryChunks(src, 64*1024, budget, summaryMaxSegments)
	if len(chunks) < 2 {
		t.Fatalf("expected multiple chunks, got %d", len(chunks))
	}
	if strings.Join(chunks, "") != src {
		t.Fatal("split chunks must concatenate back to original text losslessly")
	}
	for i, c := range chunks {
		if summaryPromptJSONBytes(buildMapSummaryPrompt(c, i+1, len(chunks))) > budget {
			t.Fatalf("chunk %d prompt exceeds JSON budget %d", i, budget)
		}
	}
}

func TestSummaryWorkersConfigurableWithMinTwo(t *testing.T) {
	check := func(cfgWorkers int, want int) {
		p := &Provider{cfg: &config.Config{NativeSummaryParallelWorkers: cfgWorkers}}
		if got := p.summaryWorkers(); got != want {
			t.Fatalf("workers cfg=%d -> %d, want %d", cfgWorkers, got, want)
		}
	}
	check(0, 3)
	check(1, 2)
	check(2, 2)
	check(5, 5)
	check(99, 10)
	var nilProvider *Provider
	if got := nilProvider.summaryWorkers(); got != 3 {
		t.Fatalf("nil provider -> %d, want 3", got)
	}
}
