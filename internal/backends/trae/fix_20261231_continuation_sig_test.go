package trae

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/model"
)

func TestContinuationTailStripsTrailingAlmaNotification(t *testing.T) {
	rawReply := "上云完成，服务正常。\r\n\n<alma_notification>已将修复部署到云端并验证正常。</alma_notification>"
	clientReply := "上云完成，服务正常。"

	contSig := assistantTextSig(rawReply)
	if contSig != assistantTextSig(clientReply) {
		t.Fatal("contSig must ignore trailing alma_notification block")
	}
	if contSig != assistantTextSig(rawReply[:strings.Index(rawReply, "<alma_notification>")]) {
		t.Fatal("contSig mismatch after stripping notification")
	}

	// 全链 chainSig 包含 system：两轮保持同一 system 前缀，单独验证末尾通知剥离不影响续聊。
	turn1 := []model.Message{
		sigTextMsg(model.RoleSystem, "新的情绪和时间上下文"),
		sigTextMsg(model.RoleUser, "上云了吗"),
	}
	chainSig := historyChainSigWithReply(turn1, rawReply)
	turn2 := []model.Message{
		sigTextMsg(model.RoleSystem, "新的情绪和时间上下文"),
		sigTextMsg(model.RoleUser, "上云了吗"),
		sigTextMsg(model.RoleAssistant, clientReply),
		sigTextMsg(model.RoleUser, "日志里上下文又掉了"),
	}
	tail, ok := continuationTail(turn2, contSig, chainSig)
	if !ok || len(tail) != 1 || upstreamTextOfMessage(tail[0]) != "日志里上下文又掉了" {
		t.Fatalf("continuationTail with stripped notification = (%v, %v), want tail [日志里上下文又掉了]", tail, ok)
	}
}

func TestNormalizeAssistantTextForSigOnlyStripsTrailingNotification(t *testing.T) {
	inline := "用法示例：`<alma_notification>摘要</alma_notification>` 放在末尾。"
	if got := normalizeAssistantTextForSig(inline); got != inline {
		t.Fatalf("inline tag example must not be stripped, got %q", got)
	}
	unclosed := "正文完成\n\n<alma_notification>写到一半"
	if got := normalizeAssistantTextForSig(unclosed); got != "正文完成" {
		t.Fatalf("unclosed trailing notification = %q, want 正文完成", got)
	}
}

func TestContinuationTailRejectsOlderToolHistoryCompaction(t *testing.T) {
	oldUser := sigTextMsg(model.RoleUser, "查一下云端日志")
	oldCall := model.Message{
		Role:      model.RoleAssistant,
		ToolCalls: []model.ToolCall{{ID: "call_1", Type: "function", Function: model.ToolFunction{Name: "Bash", Arguments: "{\"command\":\"journalctl\"}"}}},
	}
	oldTool := model.Message{Role: model.RoleTool, ToolCallID: "call_1", Content: []model.ContentPart{{Type: "text", Text: strings.Repeat("日志原文", 5000)}}}
	lastUser := sigTextMsg(model.RoleUser, "看到什么报错")
	rawReply := "看到 cut middle 报错。\n\n<alma_notification>排查完毕</alma_notification>"

	beforeReply := []model.Message{oldUser, oldCall, oldTool, lastUser}
	contSig := assistantTextSig(rawReply)
	chainSig := historyChainSigWithReply(beforeReply, rawReply)

	// 前缀历史原样未动时仍可续聊（assistant 末尾 alma_notification 仍由 contSig/chainSigMessageHash 规范化）。
	unchangedHistory := []model.Message{
		oldUser, oldCall, oldTool, lastUser,
		sigTextMsg(model.RoleAssistant, "看到 cut middle 报错。"),
		sigTextMsg(model.RoleUser, "那怎么修"),
	}
	if tail, ok := continuationTail(unchangedHistory, contSig, chainSig); !ok || len(tail) != 1 || upstreamTextOfMessage(tail[0]) != "那怎么修" {
		t.Fatalf("continuationTail with unchanged prefix = (%v, %v), want tail [那怎么修]", tail, ok)
	}

	// 全链签名下，客户端改写旧工具结果/参数或在中间插入折叠占位都属于历史分叉，必须拒绝续接。
	compactedCall := model.Message{
		Role:      model.RoleAssistant,
		ToolCalls: []model.ToolCall{{ID: "call_1", Type: "function", Function: model.ToolFunction{Name: "Bash", Arguments: "{ \"command\": \"journalctl\" }"}}},
	}
	compactedTool := model.Message{Role: model.RoleTool, ToolCallID: "call_1", Content: []model.ContentPart{{Type: "text", Text: "[alma compacted 20000 chars — saved to archive.log]"}}}
	compactedOnly := []model.Message{
		oldUser, compactedCall, compactedTool, lastUser,
		sigTextMsg(model.RoleAssistant, "看到 cut middle 报错。"),
		sigTextMsg(model.RoleUser, "那怎么修"),
	}
	if _, ok := continuationTail(compactedOnly, contSig, chainSig); ok {
		t.Fatal("continuationTail must reject compacted older tool history under full-chain signature")
	}
	withInsert := []model.Message{
		sigTextMsg(model.RoleUser, "[更早历史已折叠]"),
		oldUser, oldCall, oldTool, lastUser,
		sigTextMsg(model.RoleAssistant, "看到 cut middle 报错。"),
		sigTextMsg(model.RoleUser, "那怎么修"),
	}
	if _, ok := continuationTail(withInsert, contSig, chainSig); ok {
		t.Fatal("continuationTail must reject inserted older message under full-chain signature")
	}

	// 最近一轮 user 锚点被改掉时同样必须拒绝续聊。
	wrongAnchor := append([]model.Message(nil), unchangedHistory...)
	wrongAnchor[3] = sigTextMsg(model.RoleUser, "另一个对话的问题")
	if _, ok := continuationTail(wrongAnchor, contSig, chainSig); ok {
		t.Fatal("different recent user anchor must NOT continue")
	}
}

func TestV3ContinuationWithNotificationAndCompactedHistory(t *testing.T) {
	var mu sync.Mutex
	var bodies []map[string]any
	replies := []string{
		"第一轮答复\n\n<alma_notification>第一轮通知</alma_notification>",
		"第二轮答复",
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if replyNativeState(w, r) {
			return
		}
		body := decodeCapturedNativeBody(t, r)
		mu.Lock()
		idx := len(bodies)
		bodies = append(bodies, body)
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "event: task_created\ndata: {\"task_id\":\"task-%d\",\"agent_run_id\":\"run-1\"}\n\n", idx+1)
		fmt.Fprintf(w, "event: history\ndata: {\"agent_type\":\"solo_agent\",\"agent_run_id\":\"run-1\",\"history_data\":{\"history_id\":\"h%d-a\",\"source\":\"user_input\"}}\n\n", idx+1)
		fmt.Fprintf(w, "event: history\ndata: {\"agent_type\":\"solo_agent\",\"agent_run_id\":\"run-1\",\"history_data\":{\"history_id\":\"h%d-b\",\"source\":\"llm_default\"}}\n\n", idx+1)
		reply := replies[0]
		if idx < len(replies) {
			reply = replies[idx]
		}
		fmt.Fprintf(w, "event: text_delta\ndata: {\"delta\":%q}\n\n", reply)
		_, _ = io.WriteString(w, "event: done\ndata: {}\n\n")
	}))
	defer server.Close()

	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{
		ModelGateway: server.URL, UsageAPIHost: server.URL, NativeTools: true, NativeV5: false,
		NativeContinuation: true, NativeRetries: 0, NativeHistoryTTL: config.SecondsPerDay,
	}, db)
	p.billing = nil
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rec := addTestAccount(t, p, "user-notif-cont", time.Now().Unix()+3600)
	insertTestCatalog(t, p, "m1")
	acct := &model.AccountRef{ID: rec.ID, Provider: "trae", UserID: rec.UserID}
	convKey := "conv-notif-cont"

	req1 := &model.ChatRequest{RequestID: "req-notif-1", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: v5TestTool(),
		Messages: []model.Message{sigTextMsg(model.RoleUser, "第一个问题")}}
	s1, err := p.OpenChat(ctx, req1, acct)
	if err != nil {
		t.Fatalf("OpenChat turn1: %v", err)
	}
	_ = drainTestStream(t, ctx, s1)
	convID := bodies[0]["conversation_id"]

	req2 := &model.ChatRequest{RequestID: "req-notif-2", ConversationID: convKey, Model: "ide-m1", Stream: true, Tools: v5TestTool(),
		Messages: []model.Message{
			sigTextMsg(model.RoleUser, "第一个问题"),
			sigTextMsg(model.RoleAssistant, "第一轮答复"),
			sigTextMsg(model.RoleUser, "第二个问题"),
		}}
	s2, err := p.OpenChat(ctx, req2, acct)
	if err != nil {
		t.Fatalf("OpenChat turn2: %v", err)
	}
	_ = drainTestStream(t, ctx, s2)
	if len(bodies) < 2 {
		t.Fatalf("expected at least 2 upstream bodies, got %d", len(bodies))
	}
	if got := bodies[1]["conversation_id"]; got != convID {
		t.Fatalf("turn2 conversation_id = %v, want reused %v (resume must survive stripped notification)", got, convID)
	}
}
