package trae

import (
	"strings"

	"github.com/many-mouth/many-mouth/internal/backends/trae/upstream"
	"github.com/many-mouth/many-mouth/internal/core/model"
)

// multiModelContinuationEnabled 返回「多模型续聊」是否开启（设置项 native_multi_model_continuation，默认开）。
// 开启：切换模型不丢服务端上下文；关闭：切换模型丢弃服务端上下文走新会话全量重放。
func (p *Provider) multiModelContinuationEnabled() bool {
	return p != nil && p.cfg != nil && p.cfg.NativeMultiModelContinuation
}

// sessionModelChanged 判断候选书签记录的模型与本轮模型是否不同；书签 Model 为空时不视为换模型。
func sessionModelChanged(sess *upstream.NativeSession, modelKeyStr string) bool {
	return sess != nil && strings.TrimSpace(sess.Model) != "" && strings.TrimSpace(modelKeyStr) != "" && sess.Model != modelKeyStr
}

// followupPromptAfterPending 提取发起 pending 工具调用的 assistant 锚点之后、由用户（或 system 插话）
// 追加的非工具消息，渲染成只含插话内容的 prompt。已回灌的工具结果不重复放入，避免同会话两步第二步重复发送工具输出。
func followupPromptAfterPending(session *upstream.NativeSession, messages []model.Message) (string, bool) {
	if session == nil || len(session.Pending) == 0 {
		return "", false
	}
	pendingIDs := make(map[string]bool, len(session.Pending))
	for _, item := range session.Pending {
		if id := strValue(item["id"]); id != "" {
			pendingIDs[id] = true
		}
	}
	anchorEnd := -1
	for i := len(messages) - 1; i >= 0; i-- {
		if messages[i].Role != model.RoleAssistant {
			continue
		}
		found := false
		for _, call := range messages[i].ToolCalls {
			if pendingIDs[call.ID] {
				found = true
				break
			}
		}
		if found {
			anchorEnd = i + 1
			break
		}
	}
	if anchorEnd < 0 || anchorEnd >= len(messages) {
		return "", false
	}
	var followups []model.Message
	for _, msg := range messages[anchorEnd:] {
		switch msg.Role {
		case model.RoleUser, model.RoleSystem, model.RoleDeveloper:
			if strings.TrimSpace(upstreamTextOfMessage(msg)) != "" || messagesHaveImages([]model.Message{msg}) {
				followups = append(followups, msg)
			}
		}
	}
	if len(followups) == 0 {
		return "", false
	}
	blocks := upstream.RenderMessageBlocks(followups, nil, -1)
	prompt := upstream.JoinNativeBlocks(blocks, 0)
	return prompt, strings.TrimSpace(prompt) != ""
}

// hasClientDeclaredPending 判断回灌结束后剩余 Pending 中是否还有需要客户端执行的工具调用。
// 未声明/网关内部工具不计入（它们应由内部代答闭环）。
func hasClientDeclaredPending(pending []map[string]any, backMap map[string]string) bool {
	if len(pending) == 0 {
		return false
	}
	declared := make(map[string]bool, len(backMap))
	for _, v := range backMap {
		declared[v] = true
	}
	for _, item := range pending {
		name := strValue(item["name"])
		if v5Name := strValue(item["v5_name"]); v5Name != "" && name == "" {
			name = v5Name
		}
		args := strValue(item["arguments"])
		clientName, _ := upstream.NativeClientCall(name, args, backMap)
		if declared[clientName] {
			return true
		}
	}
	return false
}
