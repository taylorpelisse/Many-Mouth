package trae

import (
	"context"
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

func TestRunParallelSummaryTasksOrderAndLimit(t *testing.T) {
	var mu sync.Mutex
	active, maxActive := 0, 0
	tasks := []string{"t0", "t1", "t2", "t3", "t4", "t5", "t6"}
	out, ok := runParallelSummaryTasks(context.Background(), 3, tasks, func(i int, s string) (string, bool) {
		mu.Lock()
		active++
		if active > maxActive {
			maxActive = active
		}
		mu.Unlock()
		time.Sleep(40 * time.Millisecond)
		mu.Lock()
		active--
		mu.Unlock()
		return fmt.Sprintf("done-%d-%s", i, s), true
	})
	if !ok {
		t.Fatal("runParallelSummaryTasks returned false")
	}
	if maxActive != 3 {
		t.Fatalf("max concurrent workers = %d, want 3", maxActive)
	}
	for i, s := range tasks {
		want := fmt.Sprintf("done-%d-%s", i, s)
		if out[i] != want {
			t.Fatalf("out[%d] = %q, want %q (results must keep input order)", i, out[i], want)
		}
	}
}

func TestRunParallelSummaryTasksFailureCancelsAndReturnsFalse(t *testing.T) {
	called := 0
	var mu sync.Mutex
	_, ok := runParallelSummaryTasks(context.Background(), 3, make([]string, 30), func(i int, s string) (string, bool) {
		mu.Lock()
		called++
		mu.Unlock()
		if i == 0 {
			return "", false
		}
		time.Sleep(30 * time.Millisecond)
		return "ok", true
	})
	if ok {
		t.Fatal("must return false when a task fails")
	}
	mu.Lock()
	defer mu.Unlock()
	if called >= 30 {
		t.Fatalf("expected in-flight cancellation to stop remaining tasks early, ran %d/30", called)
	}
}

// 开关关闭：makeReplaySummarizer 走顺序滚动，同时在跑的摘要请求恒为 1；
// 开关开启：走 3 并发分段摘要 + 顺序合并，map 阶段并发峰值达到 3，最终摘要包含全部段落事实。
func TestReplaySummarizerSwitchParallelVsSerial(t *testing.T) {
	for _, tc := range []struct {
		name     string
		parallel bool
		wantMax  int
	}{
		{name: "serial default", parallel: false, wantMax: 1},
		{name: "parallel 3 workers", parallel: true, wantMax: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			inflight, maxInflight := 0, 0
			callCount := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != upstream.NativeCreatePath {
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"message":"ok"}`))
					return
				}
				body := decodeCapturedNativeBody(t, r)
				prompt := capturedUserText(body, "user_input", "messages")
				mu.Lock()
				inflight++
				if inflight > maxInflight {
					maxInflight = inflight
				}
				callCount++
				idx := callCount
				mu.Unlock()

				time.Sleep(70 * time.Millisecond)

				mu.Lock()
				inflight--
				mu.Unlock()

				var reply string
				if strings.Contains(prompt, "多份分段摘要") {
					reply = fmt.Sprintf("MERGED_RESULT_%d 合并了前序各段摘要，保留文件 /src/a.go、/src/b.go 与关键决策原因，所有段落事实完整无遗漏。", idx)
				} else {
					reply = fmt.Sprintf("SUM_OUTPUT_%d 本段关键结论是修改了模块，下一步继续联调验证，记录暗号 code-%d。", idx, idx)
				}
				w.Header().Set("Content-Type", "text/event-stream")
				v3rWriteNormalReply(w, fmt.Sprintf("task-s-%d", idx), reply, fmt.Sprintf("hs%d-a", idx), fmt.Sprintf("hs%d-b", idx))
			}))
			defer server.Close()

			p := newTestProvider(t, &config.Config{
				ModelGateway: server.URL, UsageAPIHost: server.URL, NativeTools: true, NativeV5: false,
				NativeContinuation: true, NativeSummaryParallel: tc.parallel,
				NativeRetries: 0, NativeHistoryTTL: config.SecondsPerDay,
			}, newTestDB(t))
			p.billing = nil
			rec := addTestAccount(t, p, "user-par-sum-"+t.Name(), time.Now().Unix()+3600)
			insertTestCatalog(t, p, "m1")
			acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}

			// context_window=48000 -> 串行滚动单段预算约 36KB；并行按 V3 目标单块 64KB 切少量块并 3 并发执行。
			resolved := &upstream.ResolvedModel{ModelName: "ide-m1", ConfigName: "m1", Channel: "ide", Entry: map[string]any{"context_window": 48000}}
			req := &model.ChatRequest{RequestID: "par-sum-switch", Model: "ide-m1"}
			fn := p.makeReplaySummarizer(context.Background(), req, resolved, acct)
			if fn == nil {
				t.Fatal("makeReplaySummarizer returned nil")
			}

			// V3 目标单块 64 KiB，32 段共 ~528KB -> nStart=ceil(528K/64K)=9 块（每块 JSON 远小于 212KiB），足够让 3 并发打满。
			var parts []string
			for s := 0; s < 32; s++ {
				parts = append(parts, fmt.Sprintf("PART_TAG_%d ", s)+strings.Repeat("段落内容abc", 1100))
			}
			text := strings.Join(parts, "\n\n")

			out, ok := fn(text)
			if !ok {
				t.Fatalf("summarizer returned ok=false")
			}
			if maxInflight != tc.wantMax {
				t.Fatalf("max concurrent summary requests = %d, want %d (parallel=%v, totalCalls=%d)", maxInflight, tc.wantMax, tc.parallel, callCount)
			}
			if tc.parallel {
				if !strings.Contains(out, "【历史片段 1/") || !strings.Contains(out, "SUM_OUTPUT_") {
					t.Fatalf("parallel summary should concatenate chunk summaries in order locally, got %q", out[:min(200, len(out))])
				}
			} else {
				wantLast := fmt.Sprintf("SUM_OUTPUT_%d", callCount)
				if !strings.Contains(out, wantLast) {
					t.Fatalf("serial summary should end on last chunk summary %s, got %q", wantLast, out[:min(120, len(out))])
				}
			}
		})
	}
}

// 合并 prompt 超长时按相邻分组拆分且保持原顺序。
func TestGroupSummaryItemsForMergeOrderAndBudget(t *testing.T) {
	items := []string{
		"ITEM_0 " + strings.Repeat("a", 90000),
		"ITEM_1 " + strings.Repeat("b", 90000),
		"ITEM_2 " + strings.Repeat("c", 90000),
	}
	prompts := groupSummaryItemsForMerge(items)
	if len(prompts) < 2 || len(prompts) > 3 {
		t.Fatalf("expected 2~3 packed groups for 3x90KB items, got %d", len(prompts))
	}
	joined := strings.Join(prompts, "\n")
	i0, i1, i2 := strings.Index(joined, "ITEM_0"), strings.Index(joined, "ITEM_1"), strings.Index(joined, "ITEM_2")
	if !(i0 >= 0 && i0 < i1 && i1 < i2) {
		t.Fatalf("item order broken: %d, %d, %d", i0, i1, i2)
	}
	for i, p := range prompts {
		if summaryPromptJSONBytes(p) > summaryMaxPromptJSONBytes {
			t.Fatalf("merge prompt %d exceeds budget", i)
		}
	}
}

// 内部一次性总结（顺序与并行、V3 与 V5）：不产生任何续聊书签、不写会话粘性绑定、不发历史同步/预查、不携带服务端续聊引用。
func TestInternalSummaryCreatesNoSessionsNoStickinessNoSync(t *testing.T) {
	for _, tc := range []struct {
		name     string
		v5       bool
		parallel bool
	}{
		{name: "v3 serial", v5: false, parallel: false},
		{name: "v3 parallel", v5: false, parallel: true},
		{name: "v5 serial", v5: true, parallel: false},
		{name: "v5 parallel", v5: true, parallel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			sumReqs := 0
			syncCalls := 0
			continuationRefs := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.Contains(r.URL.Path, "history_state") {
					mu.Lock()
					syncCalls++
					mu.Unlock()
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"missing":[],"message":"ok"}`))
					return
				}
				if tc.v5 {
					if r.URL.Path != "/api/agent/v5/generate" {
						w.WriteHeader(http.StatusNotFound)
						return
					}
					body := decodeCapturedNativeBody(t, r)
					prompt := v5rPromptText(body, "input", "user_message", "messages")
					mu.Lock()
					if strValue(body["context_id"]) != "" || len(capturedStringList(body["history_id_list"])) > 0 {
						continuationRefs++
					}
					sumReqs++
					idx := sumReqs
					mu.Unlock()
					reply := fmt.Sprintf("ONESHOT_V5_SUM_%d 一次性摘要输出，包含关键结论、文件路径与暗号 alpha-%d，篇幅充足用于测试。", idx, idx)
					if strings.Contains(prompt, "多份分段摘要") {
						reply = fmt.Sprintf("ONESHOT_V5_MERGED_%d 合并后的最终一次性摘要，包含关键结论与暗号 alpha，篇幅充足用于测试验证。", idx)
					}
					w.Header().Set("Content-Type", "text/event-stream")
					v5rWriteCompletedText(w, fmt.Sprintf("ctx-sum-%d", idx), reply, fmt.Sprintf("hv%d-1", idx), fmt.Sprintf("hv%d-2", idx))
					return
				}
				if r.URL.Path != upstream.NativeCreatePath {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				body := decodeCapturedNativeBody(t, r)
				prompt := capturedUserText(body, "user_input", "messages")
				mu.Lock()
				if len(capturedStringList(body["history_id_list"])) > 0 {
					continuationRefs++
				}
				sumReqs++
				idx := sumReqs
				mu.Unlock()
				reply := fmt.Sprintf("ONESHOT_V3_SUM_%d 一次性摘要输出，包含关键结论、文件路径与暗号 alpha-%d，篇幅充足用于测试。", idx, idx)
				if strings.Contains(prompt, "多份分段摘要") {
					reply = fmt.Sprintf("ONESHOT_V3_MERGED_%d 合并后的最终一次性摘要，包含关键结论与暗号 alpha，篇幅充足用于测试验证。", idx)
				}
				w.Header().Set("Content-Type", "text/event-stream")
				v3rWriteNormalReply(w, fmt.Sprintf("task-os-%d", idx), reply, fmt.Sprintf("hh%d-a", idx), fmt.Sprintf("hh%d-b", idx))
			}))
			defer server.Close()

			p := newTestProvider(t, &config.Config{
				ModelGateway: server.URL, UsageAPIHost: server.URL, NativeTools: true, NativeV5: tc.v5,
				NativeContinuation: true, NativeSummaryParallel: tc.parallel,
				NativeRetries: 0, NativeHistoryTTL: config.SecondsPerDay,
			}, newTestDB(t))
			p.billing = nil
			rec := addTestAccount(t, p, "user-os-sum-"+t.Name(), time.Now().Unix()+3600)
			insertTestCatalog(t, p, "m1")
			acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}

			resolved := &upstream.ResolvedModel{ModelName: "ide-m1", ConfigName: "m1", Channel: "ide", Entry: map[string]any{"context_window": 48000}}
			req := &model.ChatRequest{RequestID: "oneshot-sum", Model: "ide-m1"}
			fn := p.makeReplaySummarizer(context.Background(), req, resolved, acct)
			if fn == nil {
				t.Fatal("makeReplaySummarizer returned nil")
			}
			var parts []string
			for s := 0; s < 120; s++ {
				parts = append(parts, fmt.Sprintf("SEG_%d ", s)+strings.Repeat("one-shot-content-", 950))
			}
			out, ok := fn(strings.Join(parts, "\n\n"))
			if !ok || strings.TrimSpace(out) == "" {
				t.Fatalf("summary failed: ok=%v out=%q", ok, out)
			}

			ctx := context.Background()
			var sessionRows, stickyRows int
			if err := p.db.Read().QueryRowContext(ctx, "SELECT COUNT(*) FROM native_sessions").Scan(&sessionRows); err != nil {
				t.Fatal(err)
			}
			if err := p.db.Read().QueryRowContext(ctx, "SELECT COUNT(*) FROM conversation_accounts").Scan(&stickyRows); err != nil {
				t.Fatal(err)
			}
			mu.Lock()
			defer mu.Unlock()
			if sumReqs < 3 {
				t.Fatalf("expected multiple summary requests, got %d", sumReqs)
			}
			if sessionRows != 0 {
				t.Fatalf("native_sessions rows = %d, want 0 (internal summaries must not create continuation sessions)", sessionRows)
			}
			if stickyRows != 0 {
				t.Fatalf("conversation_accounts sticky rows = %d, want 0", stickyRows)
			}
			if syncCalls != 0 {
				t.Fatalf("query/sync_history_state calls = %d, want 0", syncCalls)
			}
			if continuationRefs != 0 {
				t.Fatalf("requests carrying server continuation refs = %d, want 0", continuationRefs)
			}
		})
	}
}
