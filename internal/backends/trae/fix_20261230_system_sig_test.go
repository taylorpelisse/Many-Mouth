package trae

import (
	"testing"

	"github.com/many-mouth/many-mouth/internal/core/model"
)

func sigTextMsg(role model.Role, text string) model.Message {
	return model.Message{Role: role, Content: []model.ContentPart{{Type: "text", Text: text}}}
}

// 链签名忽略 system/developer：客户端每轮注入变化的时间/记忆不导致续聊书签失配。
func TestHistoryChainSigIncludesSystemPrompt(t *testing.T) {
	a := []model.Message{
		sigTextMsg(model.RoleSystem, "sys A 22:00"),
		sigTextMsg(model.RoleUser, "hello"),
		sigTextMsg(model.RoleAssistant, "hi"),
	}
	b := []model.Message{
		sigTextMsg(model.RoleSystem, "sys B 22:05 with mood change"),
		sigTextMsg(model.RoleUser, "hello"),
		sigTextMsg(model.RoleAssistant, "hi"),
	}
	if historyChainSig(a) == "" {
		t.Fatal("signature must not be empty")
	}
	if historyChainSig(a) != historyChainSig(b) {
		t.Fatal("system prompt change must be ignored by chain signature")
	}
	dev := []model.Message{
		sigTextMsg(model.Role("developer"), "dev B"),
		sigTextMsg(model.RoleUser, "hello"),
		sigTextMsg(model.RoleAssistant, "hi"),
	}
	if historyChainSig(a) != historyChainSig(dev) {
		t.Fatal("developer prompt change must be ignored by chain signature")
	}
}

// 任意对话消息变化都必须改变签名；纯 system 或 nil 返回空串（不做无对话续聊）。
func TestHistoryChainSigStillDetectsRealChanges(t *testing.T) {
	base := []model.Message{
		sigTextMsg(model.RoleSystem, "sys"),
		sigTextMsg(model.RoleUser, "hello"),
		sigTextMsg(model.RoleAssistant, "hi"),
	}
	changed := []model.Message{
		sigTextMsg(model.RoleSystem, "sys"),
		sigTextMsg(model.RoleUser, "hello!"),
		sigTextMsg(model.RoleAssistant, "hi"),
	}
	if historyChainSig(base) == historyChainSig(changed) {
		t.Fatal("user message change must alter chain signature")
	}
	if got := historyChainSig([]model.Message{sigTextMsg(model.RoleSystem, "sys")}); got != "" {
		t.Fatalf("system-only chain signature = %q, want empty", got)
	}
	if got := historyChainSig(nil); got != "" {
		t.Fatalf("nil chain signature = %q, want empty", got)
	}
}

// 端到端：system 每轮变化不影响续聊匹配；对话历史改动仍拒绝续聊。
func TestContinuationTailRejectsChangedSystem(t *testing.T) {
	turn1 := []model.Message{
		sigTextMsg(model.RoleSystem, "sys 22:00"),
		sigTextMsg(model.RoleUser, "q1"),
	}
	contSig := assistantTextSig("a1")
	chainSig := historyChainSigWithReply(turn1, "a1")
	sameSystem := []model.Message{
		sigTextMsg(model.RoleSystem, "sys 22:00"),
		sigTextMsg(model.RoleUser, "q1"),
		sigTextMsg(model.RoleAssistant, "a1"),
		sigTextMsg(model.RoleUser, "q2"),
	}
	if tail, ok := continuationTail(sameSystem, contSig, chainSig); !ok || len(tail) != 1 || tail[0].Content[0].Text != "q2" {
		t.Fatalf("continuationTail with unchanged system = %v, %v; want tail [q2]", tail, ok)
	}
	changedSystem := append([]model.Message(nil), sameSystem...)
	changedSystem[0] = sigTextMsg(model.RoleSystem, "sys 22:05 changed")
	if tail, ok := continuationTail(changedSystem, contSig, chainSig); !ok || len(tail) != 1 {
		t.Fatalf("continuationTail must allow changed system prompt, got tail=%v ok=%v", tail, ok)
	}
	changedDialogue := append([]model.Message(nil), sameSystem...)
	changedDialogue[1] = sigTextMsg(model.RoleUser, "q1 edited")
	if _, ok := continuationTail(changedDialogue, contSig, chainSig); ok {
		t.Fatal("continuationTail must reject changed dialogue message")
	}
}
