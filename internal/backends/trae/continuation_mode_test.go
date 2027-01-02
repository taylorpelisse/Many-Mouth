package trae

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/backends/trae/upstream"
	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/model"
)

// ApplyConfig 必须把「服务端续聊」开关和空闲换号阈值热更新到路由器：
// 续聊关闭时按 account_rotation_idle_seconds 空闲换号（旧规则），开启时忽略空闲阈值。
func TestApplyConfigUpdatesContinuationModeAndIdleRotation(t *testing.T) {
	db := newTestDB(t)
	cfg := &config.Config{
		NativeContinuation:         false,
		AccountRotationIdleSeconds: 1800,
		ConversationAffinityTTL:    int(config.SecondsPerDay),
	}
	p := newTestProvider(t, cfg, db)
	ctx := context.Background()
	addTestAccount(t, p, "user-mode-1", time.Now().Unix()+3600)
	rec2 := addTestAccount(t, p, "user-mode-2", time.Now().Unix()+3600)

	// 注入可控时钟：Configure 在 opts.Now 为空时沿用已有时钟，ApplyConfig 不会覆盖它。
	clock := time.Now().Unix()
	p.router.Configure(account.RouterOptions{
		AffinityTTL:         int64(config.SecondsPerDay),
		ContinuationMode:    cfg.NativeContinuation,
		RotationIdleSeconds: int64(cfg.AccountRotationIdleSeconds),
		Now:                 func() int64 { return clock },
	})

	// pickFor 通过 Pick 观察粘性：粘性生效时一定选回绑定账号。
	pickFor := func(key string) string {
		t.Helper()
		picked, err := p.router.Pick(ctx, model.PickPolicy{ConversationKey: key, Model: "ide-m"})
		if err != nil {
			t.Fatalf("pick: %v", err)
		}
		p.router.Release(ctx, picked.ID)
		return picked.ID
	}

	// 旧规则：空闲 35 分钟超过 30 分钟阈值，粘性断开并清理绑定。
	// 不断言 Pick 的落点：断开后重新选号仍可能碰巧选回同一账号。
	p.BindConversationAccount(ctx, "conv-mode", rec2.ID)
	clock += 1800 + 15*60
	pickFor("conv-mode")
	if _, _, ok := p.accounts.ConversationAffinity(ctx, "conv-mode"); ok {
		t.Fatal("legacy mode: idle rotation should unbind the conversation")
	}

	// 切到续聊开启：同样的空闲时长不再断开粘性。
	p.BindConversationAccount(ctx, "conv-mode", rec2.ID)
	p.ApplyConfig(&config.Config{
		NativeContinuation:         true,
		AccountRotationIdleSeconds: 1800,
		ConversationAffinityTTL:    int(config.SecondsPerDay),
	})
	clock += 1800 + 15*60
	if got := pickFor("conv-mode"); got != rec2.ID {
		t.Fatalf("continuation mode: idle should not break affinity, picked %q want %q", got, rec2.ID)
	}
	if bound, _, ok := p.accounts.ConversationAffinity(ctx, "conv-mode"); !ok || bound != rec2.ID {
		t.Fatalf("continuation mode: binding = %q ok=%v, want %q", bound, ok, rec2.ID)
	}

	// 再切回旧规则并改阈值：新阈值立即生效（600 秒空闲即换号）。
	p.ApplyConfig(&config.Config{
		NativeContinuation:         false,
		AccountRotationIdleSeconds: 600,
		ConversationAffinityTTL:    int(config.SecondsPerDay),
	})
	clock += 601
	pickFor("conv-mode")
	if _, _, ok := p.accounts.ConversationAffinity(ctx, "conv-mode"); ok {
		t.Fatal("legacy mode after ApplyConfig: idle rotation should unbind the conversation")
	}
}

// 路由器粘性 TTL 跟随「服务端续聊」开关：开启时取会话续聊时长（NativeHistoryTTL），
// 关闭时取会话粘性时长（ConversationAffinityTTL）；两者互不影响。
func TestRouterAffinityTTLFollowsContinuationToggle(t *testing.T) {
	db := newTestDB(t)
	const (
		affinityTTL = 3 * 3600
		historyTTL  = 6 * 3600
	)
	cfg := &config.Config{
		NativeContinuation:      true,
		NativeHistoryTTL:        historyTTL,
		ConversationAffinityTTL: affinityTTL,
	}
	p := newTestProvider(t, cfg, db)

	// NewProvider：续聊开启 → 粘性 TTL 等于续聊时长，而不是会话粘性时长。
	if got := p.router.AffinityTTL(); got != historyTTL {
		t.Fatalf("NewProvider continuation on: AffinityTTL = %d, want %d", got, int64(historyTTL))
	}

	// ApplyConfig 关闭续聊 → 回退为会话粘性时长。
	p.ApplyConfig(&config.Config{
		NativeContinuation:      false,
		NativeHistoryTTL:        historyTTL,
		ConversationAffinityTTL: affinityTTL,
	})
	if got := p.router.AffinityTTL(); got != affinityTTL {
		t.Fatalf("ApplyConfig continuation off: AffinityTTL = %d, want %d", got, int64(affinityTTL))
	}

	// 再次开启 → 跟随续聊时长，且忽略会话粘性时长的值。
	p.ApplyConfig(&config.Config{
		NativeContinuation:      true,
		NativeHistoryTTL:        historyTTL,
		ConversationAffinityTTL: 30 * 24 * 3600,
	})
	if got := p.router.AffinityTTL(); got != historyTTL {
		t.Fatalf("ApplyConfig continuation on: AffinityTTL = %d, want %d", got, int64(historyTTL))
	}

	// 续聊开启但续聊时长非法（0）→ 回退 1 天默认值，而不是误用会话粘性时长。
	p.ApplyConfig(&config.Config{
		NativeContinuation:      true,
		NativeHistoryTTL:        0,
		ConversationAffinityTTL: affinityTTL,
	})
	if got := p.router.AffinityTTL(); got != int64(config.SecondsPerDay) {
		t.Fatalf("ApplyConfig continuation on with zero history TTL: AffinityTTL = %d, want %d", got, int64(config.SecondsPerDay))
	}
}

// 服务端续聊关闭时不应落任何本地书签（包括 pending 工具轮）；开启时才落库。
func TestPersistNativeSessionSkippedWhenContinuationOff(t *testing.T) {
	ctx := context.Background()
	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{NativeContinuation: false}, db)
	saved := p.persistNativeSession(ctx, "conv-off", "cid-off", "task-off", "run-off", "acct-1", 1,
		[]map[string]any{{"id": "tc1", "name": "f"}}, "v3", "", "sess-off", []string{"h1"}, nil, nil, false, "", "ide-m", "", "", "")
	if saved {
		t.Fatal("persistNativeSession saved a session while continuation is disabled")
	}
	if list, err := p.nativeSessions.List(ctx, "conv-off"); err != nil || len(list) != 0 {
		t.Fatalf("session list = %d err=%v, want empty", len(list), err)
	}

	p2 := newTestProvider(t, &config.Config{NativeContinuation: true}, db)
	if !p2.persistNativeSession(ctx, "conv-on", "cid-on", "task-on", "run-on", "acct-1", 1,
		[]map[string]any{{"id": "tc1", "name": "f"}}, "v3", "", "sess-on", []string{"h1"}, nil, nil, false, "", "ide-m", "", "", "") {
		t.Fatal("persistNativeSession should save pending session when continuation is enabled")
	}
}

// 服务端续聊关闭：V3 不读取旧 pending 书签，不向旧会话 commit，而是走全新全量重放。
func TestV3ContinuationOffIgnoresPendingSession(t *testing.T) {
	var commitHits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if strings.Contains(r.URL.Path, "commit_toolcall_result") {
			commitHits.Add(1)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "event: text_delta\ndata: {\"delta\":\"fresh\"}\n\nevent: done\ndata: {}\n\n")
	}))
	defer server.Close()
	p := newTestProvider(t, &config.Config{ModelGateway: server.URL, NativeTools: true, NativeContinuation: false, NativeRetries: 0}, newTestDB(t))
	p.billing = nil
	ctx := context.Background()
	convKey := "conv-v3-off"
	if err := p.nativeSessions.Save(ctx, &upstream.NativeSession{
		ConversationKey: convKey, ConversationID: "old-conv", TaskID: "task-old", AgentRunID: "run-old",
		AccountID: "acct-1", RequestSeq: 1, Protocol: "v3",
		Pending: []map[string]any{{"id": "tc1", "name": "echo", "arguments": "{}"}},
		Model:   "ide-m",
	}); err != nil {
		t.Fatalf("save native session: %v", err)
	}
	tool := model.Tool{Type: "function", Function: model.ToolFunctionDefinition{
		Name: "echo", Parameters: []byte(`{"type":"object","properties":{}}`),
	}}
	req := &model.ChatRequest{
		RequestID: "req-off", ConversationID: convKey, Model: "ide-m",
		Tools: []model.Tool{tool},
		Messages: []model.Message{
			{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "hi"}}},
			{Role: model.RoleTool, ToolCallID: "tc1", Content: []model.ContentPart{{Type: "text", Text: "ok"}}},
		},
	}
	acct := &model.AccountRef{ID: "acct-1", UserID: "user-1"}
	stream, ok := p.openNativeV3Chat(ctx, req, acct, "tok", account.DeviceProfile{DeviceID: "dev"}, &upstream.ResolvedModel{ConfigName: "m"}, nil)
	if !ok || stream == nil {
		t.Fatalf("openNativeV3Chat ok=%v stream=%v", ok, stream)
	}
	text := drainTestStream(t, ctx, stream)
	_ = stream.Close()
	if !strings.Contains(text, "fresh") {
		t.Fatalf("replay text = %q, want fresh", text)
	}
	if commitHits.Load() != 0 {
		t.Fatalf("commit hits = %d, want 0 when continuation is off", commitHits.Load())
	}
}

// 多模型续聊关闭：V3 的 pending 书签不跨模型复用；开启后才允许 commit 到旧会话。
func TestV3PendingSessionModelFilterFollowsMultiModelSwitch(t *testing.T) {
	for _, tc := range []struct {
		name       string
		multiModel bool
		wantCommit int32
	}{
		{name: "multi off", multiModel: false, wantCommit: 0},
		{name: "multi on", multiModel: true, wantCommit: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var commitHits atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				if strings.Contains(r.URL.Path, "commit_toolcall_result") {
					commitHits.Add(1)
				}
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = fmt.Fprint(w, "event: text_delta\ndata: {\"delta\":\"ok\"}\n\nevent: done\ndata: {}\n\n")
			}))
			defer server.Close()
			p := newTestProvider(t, &config.Config{
				ModelGateway: server.URL, NativeTools: true, NativeContinuation: true,
				NativeMultiModelContinuation: tc.multiModel, NativeRetries: 0,
			}, newTestDB(t))
			p.billing = nil
			ctx := context.Background()
			convKey := "conv-v3-model-" + strings.ReplaceAll(tc.name, " ", "-")
			if err := p.nativeSessions.Save(ctx, &upstream.NativeSession{
				ConversationKey: convKey, ConversationID: "old-conv", TaskID: "task-old", AgentRunID: "run-old",
				AccountID: "acct-1", RequestSeq: 1, Protocol: "v3",
				Pending: []map[string]any{{"id": "tc1", "name": "echo", "arguments": "{}"}},
				Model:   "ide-m1",
			}); err != nil {
				t.Fatalf("save native session: %v", err)
			}
			tool := model.Tool{Type: "function", Function: model.ToolFunctionDefinition{
				Name: "echo", Parameters: []byte(`{"type":"object","properties":{}}`),
			}}
			req := &model.ChatRequest{
				RequestID: "req-model", ConversationID: convKey, Model: "ide-m2",
				Tools: []model.Tool{tool},
				Messages: []model.Message{
					{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "hi"}}},
					{Role: model.RoleTool, ToolCallID: "tc1", Content: []model.ContentPart{{Type: "text", Text: "ok"}}},
				},
			}
			acct := &model.AccountRef{ID: "acct-1", UserID: "user-1"}
			stream, ok := p.openNativeV3Chat(ctx, req, acct, "tok", account.DeviceProfile{DeviceID: "dev"}, &upstream.ResolvedModel{ConfigName: "m"}, nil)
			if !ok || stream == nil {
				t.Fatalf("openNativeV3Chat ok=%v stream=%v", ok, stream)
			}
			_ = drainTestStream(t, ctx, stream)
			_ = stream.Close()
			if commitHits.Load() != tc.wantCommit {
				t.Fatalf("commit hits = %d, want %d", commitHits.Load(), tc.wantCommit)
			}
		})
	}
}

// 服务端续聊关闭：V5 不读取旧 pending 书签（即使 rebuild=true），不走旧 context_id。
func TestV5ContinuationOffIgnoresPendingSession(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "event: request_completion\ndata: {\"status\":\"completed\",\"finish_reason\":\"stop\"}\n\n")
	}))
	defer server.Close()
	p := newTestProvider(t, &config.Config{
		ModelGateway: server.URL, NativeTools: true, NativeV5: true, NativeContinuation: false, NativeRetries: 0,
	}, newTestDB(t))
	p.billing = nil
	ctx := context.Background()
	convKey := "conv-v5-off"
	if err := p.nativeSessions.Save(ctx, &upstream.NativeSession{
		ConversationKey: convKey, ConversationID: "old-conv", AccountID: "acct-1",
		Protocol: "v5", ContextID: "ctx-old", UserMessageID: "m-old",
		HistoryIDs: []string{"h1"}, Histories: []map[string]any{{"history_id": "h1"}},
		Pending: []map[string]any{{"id": "tc1", "name": "f", "v5_name": upstream.V5DeferTool}},
		Model:   "ide-m",
	}); err != nil {
		t.Fatalf("save native session: %v", err)
	}
	tool := model.Tool{Type: "function", Function: model.ToolFunctionDefinition{
		Name: "f", Parameters: []byte(`{"type":"object","properties":{}}`),
	}}
	req := &model.ChatRequest{
		RequestID: "req-v5-off", ConversationID: convKey, Model: "ide-m",
		Tools: []model.Tool{tool},
		Messages: []model.Message{
			{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "hi"}}},
			{Role: model.RoleTool, ToolCallID: "tc1", Content: []model.ContentPart{{Type: "text", Text: "ok"}}},
		},
	}
	acct := &model.AccountRef{ID: "acct-1", UserID: "user-1"}
	for _, rebuild := range []bool{false, true} {
		var outTurn *upstream.NativeTurn
		stream, ok := p.openNativeV5ChatWith(ctx, req, acct, "tok", account.DeviceProfile{DeviceID: "dev"}, &upstream.ResolvedModel{ConfigName: "m1"}, nil, rebuild, "", 0, &outTurn, nil, nil)
		if !ok || stream == nil || outTurn == nil {
			t.Fatalf("rebuild=%v openNativeV5ChatWith ok=%v stream=%v turn=%v", rebuild, ok, stream, outTurn)
		}
		_ = stream.Close()
		if outTurn.ContextID != "" || outTurn.ConversationID == "old-conv" {
			t.Fatalf("rebuild=%v turn context = %q conv = %q, want fresh v5 context", rebuild, outTurn.ContextID, outTurn.ConversationID)
		}
	}
}

// 服务端续聊关闭：V5 遇到上游超长错误不再缩小额度重试（裁剪只在续聊开启时允许）。
func TestV5TooLongRetryDisabledWhenContinuationOff(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "event: request_completion\ndata: {\"status\":\"completed\",\"finish_reason\":\"stop\"}\n\n")
	}))
	defer server.Close()
	ctx := context.Background()
	for _, tc := range []struct {
		on   bool
		want int
	}{{on: false, want: 0}, {on: true, want: 3}} {
		p := newTestProvider(t, &config.Config{
			ModelGateway: server.URL, NativeTools: true, NativeV5: true, NativeContinuation: tc.on, NativeRetries: 0,
		}, newTestDB(t))
		p.billing = nil
		req := &model.ChatRequest{
			RequestID: "req-v5-toolong", ConversationID: "conv-v5-toolong", Model: "ide-m1", Stream: true,
			Tools:    v5TestTool(),
			Messages: []model.Message{{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "hi"}}}},
		}
		acct := &model.AccountRef{ID: "acct-1", UserID: "user-1"}
		stream, ok := p.openNativeV5Chat(ctx, req, acct, "tok", account.DeviceProfile{DeviceID: "dev"}, &upstream.ResolvedModel{ConfigName: "m1"}, nil)
		if !ok || stream == nil {
			t.Fatalf("on=%v openNativeV5Chat ok=%v stream=%v", tc.on, ok, stream)
		}
		tl, isTL := stream.(*v5TooLongRetryStream)
		if !isTL {
			t.Fatalf("on=%v stream = %T, want *v5TooLongRetryStream", tc.on, stream)
		}
		_ = stream.Close()
		if tl.maxAttempts != tc.want {
			t.Fatalf("on=%v maxAttempts = %d, want %d", tc.on, tl.maxAttempts, tc.want)
		}
	}
}
