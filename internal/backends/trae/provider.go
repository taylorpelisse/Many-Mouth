// Package trae 实现 Trae 后端：账号池选号、凭据解密与上游多通道对话。
package trae

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/backends/trae/maintenance"
	"github.com/many-mouth/many-mouth/internal/backends/trae/media"
	"github.com/many-mouth/many-mouth/internal/backends/trae/upstream"
	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/credit"
	"github.com/many-mouth/many-mouth/internal/core/egress"
	"github.com/many-mouth/many-mouth/internal/core/model"
	"github.com/many-mouth/many-mouth/internal/core/provider"
	"github.com/many-mouth/many-mouth/internal/core/security"
	"github.com/many-mouth/many-mouth/internal/core/store"
)

const (
	providerID  = "trae"
	displayName = "Trae"
)

// Provider 是 Trae 后端的 provider.Provider 实现。
type Provider struct {
	cfg             *config.Config
	db              *store.DB
	accounts        *account.Store
	router          *account.Router
	endpoints       upstream.Endpoints
	client          *http.Client
	clientTransport *upstream.DynamicTransport

	refresher      *account.Refresher
	fingerprint    *upstream.FingerprintStore
	catalogCache   *upstream.CatalogCache
	nativeSessions *upstream.NativeSessionStore
	toolResults    *upstream.ToolResultStore
	imageHistory   *upstream.ImageHistoryStore
	billing        *upstream.NativeBillingTracker
	gate           *upstream.NativeGate
	maintenance    *maintenance.AccountMaintenance
	checkin        *maintenance.CheckinService
	autoCheckin    *maintenance.AutoCheckin
	media          *media.MediaService

	mu sync.Mutex

	// sessionLeases 防止同一进程内两个请求同时续接/提交同一个上游 conversation_id（防服务端历史分叉）。
	sessionLeaseMu sync.Mutex
	sessionLeases  map[string]bool

	// 账单回灌重试：usage_events 尚未落库或 SQLite 瞬时错误时按 requestID 去重重试，
	// 避免 floor 已推进却永久丢失真实账单。
	billingAttachMu      sync.Mutex
	billingRetryMu       sync.Mutex
	billingRetryPending  map[string]*billingRetryEntry
	billingRetryGen      uint64
	billingRetryStop     chan struct{}
	billingRetryOnce     sync.Once
	billingRetryClosed   bool
	billingRetryInterval time.Duration
	billingRetryWindow   time.Duration
	billingRetryWG       sync.WaitGroup

	// catalogMergeMu 保护进程内合并后的目录快照；签名来自 DB 快照元数据，
	// 目录刷新、管理员删除或测试直接写表后会自动失效重读。
	catalogMergeMu  sync.Mutex
	catalogMergeSig string
	catalogMerge    map[string]any
}

// New 构造 Trae Provider。主密钥不可用时不在此处失败，而是在 OpenChat 解密令牌时报错。
func New(cfg *config.Config, db *store.DB) provider.Provider {
	return NewProvider(cfg, db)
}

// routerAffinityTTL 返回路由器应使用的会话粘性 TTL（秒）。
//
// 「服务端续聊」开启时，粘性必须覆盖服务端历史保留期（NativeHistoryTTL），否则历史仍在
// 但会话已被重新分配到别的账号，续聊只能回退全量重放；关闭时沿用会话粘性时长。
// 非正值回退为 1 天，与 Router 的默认值保持一致。
func routerAffinityTTL(cfg *config.Config) int64 {
	if cfg == nil {
		return config.SecondsPerDay
	}
	ttl := cfg.ConversationAffinityTTL
	if cfg.NativeContinuation {
		ttl = cfg.NativeHistoryTTL
	}
	if ttl <= 0 {
		return config.SecondsPerDay
	}
	return int64(ttl)
}

// NewProvider 构造 *Provider，供管理端/网关直接调用扩展方法。
func NewProvider(cfg *config.Config, db *store.DB) *Provider {
	if cfg == nil {
		cfg = &config.Config{}
	}
	var codec account.Codec
	if box, err := security.NewSecretBox(cfg.MasterKey); err == nil && box != nil {
		codec = box
	}
	st := account.NewStore(db, codec, cfg.DefaultConcurrency)
	affinity := routerAffinityTTL(cfg)
	if cfg.Workers > 1 {
		log.Printf("[trae] single-process gateway with %d workers: router inflight leases stay in memory (DB lease disabled)", cfg.Workers)
	}
	router := account.NewRouter(st, account.RouterOptions{
		AffinityTTL:            affinity,
		CooldownSeconds:        int64(cfg.AccountCooldown),
		CreditsCooldownSeconds: int64(cfg.CreditExhaustedCooldownFor(providerID)),
		DefaultConcurrency:     cfg.DefaultConcurrency,
		MinCredits:             cfg.MinAccountCredits,
		PreferExpiring:         cfg.PreferExpiringCredits,
		ExpiringWindow:         7 * config.SecondsPerDay,
		// ContinuationMode 由「服务端续聊」开关选择粘性规则集；关闭时才按空闲 / 消耗占比换号。
		ContinuationMode:    cfg.NativeContinuation,
		RotationIdleSeconds: int64(cfg.AccountRotationIdleSeconds),
		RotationCreditShare: cfg.AccountRotationCreditShare,
		// 单进程多核共享内存 Router 即可，不再每次 Acquire/Release 写 SQLite 租约；
		// Shared=true 仅用于多进程部署共享数据库租约。
		Shared: false,
	})
	clientTransport := upstream.NewDynamicTransport(upstream.ResponseHeaderTimeoutForFirstToken(cfg.FirstTokenTimeout))
	clientTransport.SetEgress(egress.NewRouter(clientTransport, providerID, egress.CachedPoolResolver(traePoolResolver(db))))
	client := &http.Client{Transport: clientTransport}
	ep := upstream.EndpointsFromConfig(cfg)
	profile := cfg.TraeProfile()
	refresher := account.NewRefresherWithOptions(st, account.RefresherOptions{
		RefreshWindow: int64(cfg.RefreshWindow),
		Interval:      int64(cfg.RefreshInterval),
		ClientID:      profile.ClientID,
		AppVersion:    profile.LoginAppVersion,
		IDVersion:     profile.IDEVersion,
		IDVersionCode: profile.IDEVersionCode,
		UseDeviceInfo: true,
		Enabled:       cfg.TokenRefreshEnabled,
		Shared:        cfg.Workers > 1,
		HTTPClient:    client,
	})
	p := &Provider{
		cfg: cfg, db: db, accounts: st, router: router, endpoints: ep, client: client,
		clientTransport:      clientTransport,
		refresher:            refresher,
		billingRetryPending:  map[string]*billingRetryEntry{},
		billingRetryStop:     make(chan struct{}),
		billingRetryInterval: defaultBillingRetryInterval,
		billingRetryWindow:   defaultBillingRetryWindow,
	}
	if db != nil {
		p.fingerprint = upstream.NewFingerprintStore(db)
		p.catalogCache = upstream.NewCatalogCache(&catalogDBStore{db: db, onChange: p.invalidateCatalogMerge}, int64(cfg.ModelCatalogTTL))
		p.nativeSessions = upstream.NewNativeSessionStore(db)
		p.imageHistory = upstream.NewImageHistoryStore(db)
		p.media = media.NewMediaService(cfg, db, st, client)
		p.checkin = &maintenance.CheckinService{Config: cfg, DB: db, Accounts: st, HTTPClient: client}
		p.autoCheckin = maintenance.NewAutoCheckin(p.checkin)
		p.autoCheckin.Shared = cfg.Workers > 1
		p.checkin.AfterPass = func(ctx context.Context, accountIDs []string) {
			if p.maintenance == nil {
				return
			}
			var only map[string]bool
			if len(accountIDs) > 0 {
				only = make(map[string]bool, len(accountIDs))
				for _, id := range accountIDs {
					only[id] = true
				}
			}
			p.maintenance.StartManual(ctx, "credits", false, only)
		}
		p.maintenance = maintenance.NewAccountMaintenance(cfg, db, st, refresher, client)
		p.maintenance.CatalogRefresh = func(ctx context.Context, rec *account.AccountRecord, force bool) (map[string]any, error) {
			return p.RefreshCatalogForAccount(ctx, rec.ID, force)
		}
		p.billing = upstream.NewNativeBillingTracker(
			func(ctx context.Context, token, sessionID string) (map[string]float64, bool) {
				res := upstream.SessionUsage(ctx, client, p.activityOptions(), token, sessionID)
				if !res.OK || res.Data == nil {
					return nil, false
				}
				credits := float64FromAny(res.Data["credits"])
				creditsHigh := 0.0
				if exact, ok := res.Data["credits_exact"].(float64); ok && exact > 0 {
					creditsHigh = exact
					if p.cachedInferPrecision() == cachedInferPrecisionHigh {
						credits = exact
					}
				}
				return map[string]float64{
					"input_tokens":  float64(intValue(res.Data["input_tokens"])),
					"cached_tokens": float64(intValue(res.Data["cached_tokens"])),
					"credits":       credits,
					"credits_exact": creditsHigh,
				}, true
			},
			func(requestID string, cachedTokens int, credits float64, estimated bool, cachedInferred int) {
				p.attachBillingWithRetry(requestID, cachedTokens, credits, estimated, cachedInferred)
			},
			func(accountID string, promptTokens int, model string, completionTokens, cachedTokens int) (int, float64) {
				return estimateCreditsFor(p.db, accountID, promptTokens, model, completionTokens, cachedTokens)
			},
		)
		p.billing.SetCachedInfer(p.inferCachedTokens)
		p.billing.SetIdleTTL(nativeBillingIdleTTL(cfg))
		if cfg.BillingScanSeconds > 0 || cfg.BillingWindowSeconds > 0 {
			p.billing.SetIntervals(time.Duration(cfg.BillingScanSeconds)*time.Second, time.Duration(cfg.BillingWindowSeconds)*time.Second)
		}
	}
	p.toolResults = upstream.NewToolResultStore(64, 32*1024*1024, config.SecondsPerDay)
	return p
}

// traePoolResolver 查询账号所属账号池，供网络出口路由使用。
func traePoolResolver(db *store.DB) func(string) string {
	if db == nil || db.Read() == nil {
		return nil
	}
	return func(accountID string) string {
		var pool string
		if err := db.Read().QueryRowContext(context.Background(), "SELECT COALESCE(pool_id, '') FROM accounts WHERE id = ?", accountID).Scan(&pool); err != nil {
			return ""
		}
		return pool
	}
}

// ApplyConfig 热更新运行参数，保证 admin PATCH 后无需重启生效。
func (p *Provider) ApplyConfig(cfg *config.Config) {
	if p == nil {
		return
	}
	if cfg == nil {
		cfg = &config.Config{}
	}
	next := *cfg
	p.mu.Lock()
	p.cfg = &next
	p.mu.Unlock()

	p.endpoints = upstream.EndpointsFromConfig(&next)
	if p.clientTransport != nil {
		p.clientTransport.SetResponseHeaderTimeout(upstream.ResponseHeaderTimeoutForFirstToken(next.FirstTokenTimeout))
	}
	if p.accounts != nil {
		p.accounts.SetDefaultConcurrency(next.DefaultConcurrency)
	}
	if p.router != nil {
		affinity := routerAffinityTTL(&next)
		// 单进程不再使用 SQLite 在途租约，多核并发由内存计数与 Router 锁保证。
		p.router.Configure(account.RouterOptions{
			AffinityTTL:            affinity,
			CooldownSeconds:        int64(next.AccountCooldown),
			CreditsCooldownSeconds: int64(next.CreditExhaustedCooldownFor(providerID)),
			DefaultConcurrency:     next.DefaultConcurrency,
			MinCredits:             next.MinAccountCredits,
			PreferExpiring:         next.PreferExpiringCredits,
			ExpiringWindow:         7 * config.SecondsPerDay,
			ContinuationMode:       next.NativeContinuation,
			RotationIdleSeconds:    int64(next.AccountRotationIdleSeconds),
			RotationCreditShare:    next.AccountRotationCreditShare,
			Shared:                 false,
		})
	}
	if p.refresher != nil {
		nextProfile := next.TraeProfile()
		p.refresher.Configure(account.RefresherOptions{
			RefreshWindow: int64(next.RefreshWindow),
			Interval:      int64(next.RefreshInterval),
			ClientID:      nextProfile.ClientID,
			AppVersion:    nextProfile.LoginAppVersion,
			IDVersion:     nextProfile.IDEVersion,
			IDVersionCode: nextProfile.IDEVersionCode,
			UseDeviceInfo: true,
			Enabled:       next.TokenRefreshEnabled,
			Shared:        next.Workers > 1,
		})
	}
	if p.catalogCache != nil {
		p.catalogCache.SetTTL(int64(next.ModelCatalogTTL))
	}
	if p.billing != nil {
		p.billing.SetIdleTTL(nativeBillingIdleTTL(&next))
		if next.BillingScanSeconds > 0 || next.BillingWindowSeconds > 0 {
			p.billing.SetIntervals(time.Duration(next.BillingScanSeconds)*time.Second, time.Duration(next.BillingWindowSeconds)*time.Second)
		}
	}
	if p.maintenance != nil {
		p.maintenance.Config = &next
		p.maintenance.Shared = next.Workers > 1
	}
	if p.autoCheckin != nil {
		p.autoCheckin.Shared = next.Workers > 1
	}
	if p.checkin != nil {
		p.checkin.Config = &next
	}
	if p.media != nil {
		p.media.UpdateConfig(&next)
	}
}

// Close 停止 Provider 持有的后台资源（共享模式下的在途租约续租 goroutine 等）。
func (p *Provider) Close() {
	if p == nil {
		return
	}
	if p.router != nil {
		p.router.Close()
	}
	if p.billing != nil {
		p.billing.Close()
	}
	p.stopBillingRetries()
}

// Inflight 返回账号当前在途请求数，供管理端 concurrency 展示。
func (p *Provider) Inflight(accountID string) int {
	if p == nil || p.router == nil || accountID == "" {
		return 0
	}
	return p.router.Inflight(context.Background(), accountID)
}

func (p *Provider) ID() string          { return providerID }
func (p *Provider) DisplayName() string { return displayName }

func (p *Provider) Capabilities() model.ProviderCapabilities {
	return model.ProviderCapabilities{
		Tools:       true,
		Multimodal:  true,
		NativeTools: true,
		Media:       true,
		AccountPool: true,
		Catalog:     true,
		Maintenance: true,
	}
}

// Models 从 model_catalog_snapshot 快照表读取模型目录。
func (p *Provider) Models(ctx context.Context) ([]model.Model, error) {
	catalog, err := p.loadCatalog(ctx)
	if err != nil {
		return nil, err
	}
	groups, _ := catalog["groups"].(map[string]any)
	if len(groups) == 0 {
		return []model.Model{}, nil
	}
	out := make([]model.Model, 0)
	seen := map[string]bool{}
	for groupKey, rawGroup := range groups {
		group, ok := rawGroup.(map[string]any)
		if !ok {
			continue
		}
		label, _ := group["label"].(string)
		models, _ := group["models"].([]any)
		for _, rawEntry := range models {
			entry, ok := rawEntry.(map[string]any)
			if !ok {
				continue
			}
			configName := strings.TrimSpace(stringValue(entry["config_name"]))
			if configName == "" {
				continue
			}
			id := groupKey + "-" + configName
			if seen[id] {
				continue
			}
			seen[id] = true
			name := stringValue(entry["display_name"])
			if name == "" {
				name = configName
			}
			series := label
			if series == "" {
				series = groupKey
			}
			m := model.Model{
				ID: id, Name: name, Provider: providerID, Series: series,
				ContextWindow: intValue(entry["context_window"]), MaxContext: intValue(entry["max_context"]),
				MaxOutput: intValue(entry["max_output"]), PromptMaxTokens: intValue(entry["prompt_max_tokens"]),
				Multimodal: boolValue(entry["multimodal"]), MaxMode: boolValue(entry["max_mode"]),
				ToolsSupported: true,
			}
			if reasoning, ok := entry["reasoning"].(map[string]any); ok {
				m.ReasoningLevels = stringValues(reasoning["levels"])
				m.DefaultReasoningLevel = stringValue(reasoning["default"])
			}
			if cost, ok := floatValue(entry["usage_cost"]); ok {
				c := cost
				m.UsageCost = &c
			}
			out = append(out, m)
		}
	}
	return out, nil
}

// PickAccount 选择可用账号并占用一个并发名额；调用方结束后需调用 ReleaseAccount。
func (p *Provider) PickAccount(ctx context.Context, req *model.ChatRequest, policy model.PickPolicy) (*model.AccountRef, error) {
	if p == nil || p.router == nil {
		return nil, model.NewAPIError(http.StatusServiceUnavailable, "no_available_account", "account router unavailable")
	}
	if req != nil {
		if policy.ConversationKey == "" {
			policy.ConversationKey = req.ConversationID
		}
		if policy.Model == "" {
			policy.Model = req.Model
		}
	}
	// 选号与在途占用原子完成，避免突发并发把同一账号打到超过并发上限。
	rec, err := p.router.PickAndAcquire(ctx, policy)
	if err != nil {
		if errors.Is(err, account.ErrNoAccount) {
			return nil, model.NewAPIError(http.StatusServiceUnavailable, "no_available_account", "no available trae account")
		}
		apiErr := model.NewAPIError(http.StatusInternalServerError, "account_pick_failed", err.Error())
		apiErr.Cause = err
		return nil, apiErr
	}
	return &model.AccountRef{
		ID: rec.ID, Provider: providerID, UserID: rec.UserID, Label: rec.Label,
		Status: rec.Status, ModelRequestsEnabled: rec.ModelRequestsEnabled,
	}, nil
}

// OpenChat 解密账号令牌并打开上游对话流。
func (p *Provider) OpenChat(ctx context.Context, req *model.ChatRequest, acct *model.AccountRef) (model.ChatStream, error) {
	if req == nil || acct == nil {
		return nil, model.NewAPIError(http.StatusBadRequest, "invalid_request", "missing request or account")
	}
	if p.accounts == nil {
		return nil, model.NewAPIError(http.StatusInternalServerError, "account_store_unavailable", "account store unavailable")
	}
	tokens, err := p.accounts.Secrets(ctx, acct.ID)
	if err != nil {
		apiErr := model.NewAPIError(http.StatusInternalServerError, "account_secrets_failed", err.Error())
		apiErr.Cause = err
		return nil, apiErr
	}
	if tokens.TokenExpiresAt > 0 && tokens.TokenExpiresAt <= time.Now().Unix()+60 && tokens.RefreshToken != "" && p.refresher != nil {
		if tokens.TokenExpiresAt <= time.Now().Unix() {
			// 已过期：请求路径同步刷新后使用新令牌。
			_, _ = p.refresher.Refresh(ctx, acct.ID, false)
			if latest, lerr := p.accounts.Secrets(ctx, acct.ID); lerr == nil {
				tokens = latest
			}
		} else {
			// 临期但未过期：保留当前令牌，后台异步刷新，不阻塞请求。
			accountID := acct.ID
			refresher := p.refresher
			go func() {
				bg, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				_, _ = refresher.Refresh(bg, accountID, false)
			}()
		}
	}
	if tokens.Token == "" {
		return nil, model.NewAPIError(http.StatusUnauthorized, "account_token_missing", "account has no usable access token")
	}
	device, err := p.ensureLocalDevice(ctx, acct.ID)
	if err != nil {
		apiErr := model.NewAPIError(http.StatusInternalServerError, "account_device_failed", err.Error())
		apiErr.Cause = err
		return nil, apiErr
	}
	catalog, err := p.loadCatalog(ctx)
	if err != nil {
		apiErr := model.NewAPIError(http.StatusInternalServerError, "catalog_load_failed", err.Error())
		apiErr.Cause = err
		return nil, apiErr
	}
	resolved := upstream.ResolveModel(catalog, req.Model, false, "")
	if resolved == nil {
		return nil, model.NewAPIError(http.StatusNotFound, "model_not_found", fmt.Sprintf("model %q not found in trae catalog", req.Model))
	}
	openGated := func(open func() (model.ChatStream, bool)) (model.ChatStream, bool) {
		entered := false
		if p.cfg != nil && p.cfg.NativeInterval > 0 {
			if !p.NativeGateWait(ctx, acct.ID) {
				return nil, false
			}
			entered = true
		}
		release := func() {
			if entered {
				entered = false
				if p.gate != nil {
					p.gate.Release(acct.ID)
				}
			}
		}
		stream, ok := open()
		if !ok || stream == nil {
			release()
			return nil, false
		}
		return &gateReleasingStream{inner: stream, release: release}, true
	}
	openV3 := func() (model.ChatStream, error) {
		stream, ok := openGated(func() (model.ChatStream, bool) {
			return p.openNativeV3Chat(ctx, req, acct, tokens.Token, *device, resolved, nil)
		})
		if ok && stream != nil {
			return stream, nil
		}
		if ctx.Err() != nil {
			return nil, model.NewAPIError(model.StatusClientClosedRequest, "request_cancelled", "native request cancelled")
		}
		return nil, nativeAccountFault(model.NewAPIError(http.StatusBadGateway, "native_unavailable", "native v3 upstream channel unavailable"), false)
	}
	if p.cfg != nil && p.cfg.NativeV5 && resolved.Channel != "agent" {
		if stream, ok := openGated(func() (model.ChatStream, bool) {
			return p.openNativeV5Chat(ctx, req, acct, tokens.Token, *device, resolved, openV3)
		}); ok {
			if inReplaySummaryInternal(ctx) {
				return stream, nil
			}
			return p.bindAfterSuccess(stream, req.ConversationID, acct.ID), nil
		}
	}
	stream, err := openV3()
	if err != nil {
		return nil, err
	}
	if inReplaySummaryInternal(ctx) {
		return stream, nil
	}
	return p.bindAfterSuccess(stream, req.ConversationID, acct.ID), nil
}

// defaultNativeBillingIdleTTL 是原生会话 TTL 未配置时的安全空闲回收窗口。
const defaultNativeBillingIdleTTL = 7 * config.Day

// nativeBillingIdleTTL 让账单会话 floor 保留时间不短于原生会话 TTL，
// 否则会话空闲超过 TTL 后状态被回收会从 floor=0 重复计整段。
func nativeBillingIdleTTL(cfg *config.Config) time.Duration {
	if cfg != nil && cfg.NativeHistoryTTL > 0 {
		return time.Duration(cfg.NativeHistoryTTL) * time.Second
	}
	return defaultNativeBillingIdleTTL
}

func promptTokenLimit(entry map[string]any) int {
	if entry == nil {
		return 1_000_000
	}
	if v := intValue(entry["prompt_max_tokens"]); v > 0 {
		return v
	}
	context := intValue(entry["max_context"])
	if context <= 0 {
		context = intValue(entry["context_window"])
	}
	if context <= 0 {
		context = 1_000_000
	}
	if output := intValue(entry["max_output"]); output > 0 && output < context {
		return context - output
	}
	return context
}

// BindConversationAccount 供网关在请求成功后显式绑定会话账号（对齐 Python account_router.bind）。
func (p *Provider) BindConversationAccount(ctx context.Context, conversationKey, accountID string) {
	if p == nil || p.router == nil {
		return
	}
	p.router.BindConversation(ctx, conversationKey, accountID)
}

type bindOnFirstStream struct {
	inner model.ChatStream
	bind  func()
	bound bool
}

func isBindPayloadEvent(ev model.ChatEvent) bool {
	switch ev.Type {
	case model.EventTextDelta:
		return ev.Text != ""
	case model.EventReasoningDelta:
		return ev.Reasoning != ""
	case model.EventToolCallDelta, model.EventToolCallDone:
		return ev.ToolCall != nil && (ev.ToolCall.ID != "" || ev.ToolCall.Name != "" || ev.ToolCall.Arguments != "")
	default:
		return false
	}
}

func (s *bindOnFirstStream) Next(ctx context.Context) (model.ChatEvent, error) {
	ev, err := s.inner.Next(ctx)
	if !s.bound && err == nil && isBindPayloadEvent(ev) {
		s.bound = true
		if s.bind != nil {
			s.bind()
		}
	}
	return ev, err
}

func (s *bindOnFirstStream) Close() error { return s.inner.Close() }

func (s *bindOnFirstStream) UsageSessionID() string {
	if p, ok := s.inner.(interface{ UsageSessionID() string }); ok {
		return p.UsageSessionID()
	}
	return ""
}

func (s *bindOnFirstStream) AfterCompaction() bool {
	if p, ok := s.inner.(interface{ AfterCompaction() bool }); ok {
		return p.AfterCompaction()
	}
	return false
}

func (s *bindOnFirstStream) ChannelHint() string {
	if p, ok := s.inner.(interface{ ChannelHint() string }); ok {
		return p.ChannelHint()
	}
	return ""
}

func (p *Provider) bindAfterSuccess(stream model.ChatStream, conversationKey, accountID string) model.ChatStream {
	if stream == nil || conversationKey == "" || accountID == "" {
		return stream
	}
	return &bindOnFirstStream{inner: stream, bind: func() {
		p.router.BindConversation(context.Background(), conversationKey, accountID)
	}}
}

func isDigits(s string, minLen, maxLen int) bool {
	if len(s) < minLen || len(s) > maxLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func isHexString(s string, n int) bool {
	if len(s) != n {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

func isSimulatedDevice(d *account.DeviceProfile) bool {
	if d == nil {
		return false
	}
	if !isDigits(d.DeviceID, 10, 16) || !isHexString(d.MachineID, 64) {
		return false
	}
	return d.DeviceName != "" && d.DeviceModel != "" && d.DeviceManufacturer != "" && d.CPUBrand != ""
}

func simulatedDevice(cfg *config.Config, existing *account.DeviceProfile, privateKey string) account.DeviceProfile {
	profile := cfg.TraeProfile()
	device := account.BuildDevice(profile.NativeAppVersion, profile.IDEVersion, profile.IDEVersionCode, "", "")
	if existing != nil {
		if existing.WebID != "" {
			device.WebID = existing.WebID
		}
		if existing.PublicKey != "" && privateKey != "" {
			device.PublicKey = existing.PublicKey
			device.PrivateKeyPEM = privateKey
		}
	}
	return device
}

// ensureLocalDevice 只维护本地模拟设备档案，不发上游请求（对齐 main.py _ensure_local_device）。
func (p *Provider) ensureLocalDevice(ctx context.Context, accountID string) (*account.DeviceProfile, error) {
	if p == nil || p.accounts == nil {
		return nil, errors.New("account store unavailable")
	}
	device, err := p.accounts.Device(ctx, accountID)
	if err != nil {
		return nil, err
	}
	privateKey, _ := p.accounts.DevicePrivateKey(ctx, accountID)
	marker := p.accounts.GetSetting(ctx, "device:mode:"+accountID)
	if marker == "imported" && device != nil {
		device.PrivateKeyPEM = privateKey
		// 导入账号的 device_id 可能是合法已注册号，直接沿用，不派生替换（避免未注册设备号触发 4011）。
		return device, nil
	}
	if marker != "simulate" || !isSimulatedDevice(device) {
		var existing *account.DeviceProfile
		if device != nil {
			copyDevice := *device
			existing = &copyDevice
		}
		keepKey := ""
		if existing != nil && existing.PublicKey != "" && privateKey != "" {
			keepKey = privateKey
		}
		dev := simulatedDevice(p.cfg, existing, keepKey)
		if err := p.accounts.SetDevice(ctx, accountID, dev); err != nil {
			return nil, err
		}
		p.setDeviceMarkers(ctx, accountID, "simulate", "0")
		return &dev, nil
	}
	changed := false
	profile := p.cfg.TraeProfile()
	if device.IDEVersion != profile.IDEVersion || device.IDEVersionCode != profile.IDEVersionCode {
		device.IDEVersion = profile.IDEVersion
		device.IDEVersionCode = profile.IDEVersionCode
		changed = true
	}
	if device.PublicKey == "" || privateKey == "" {
		device.PublicKey, device.PrivateKeyPEM = account.GenerateKeypair()
		changed = true
	}
	if changed {
		if err := p.accounts.SetDevice(ctx, accountID, *device); err != nil {
			return nil, err
		}
		privateKey, _ = p.accounts.DevicePrivateKey(ctx, accountID)
	}
	device.PrivateKeyPEM = privateKey
	return device, nil
}

func float64FromAny(v any) float64 {
	switch n := v.(type) {
	case float64:
		return n
	case int:
		return float64(n)
	case int64:
		return float64(n)
	case json.Number:
		f, _ := n.Float64()
		return f
	}
	return 0
}

func boolPtr(v bool) *bool { return &v }

func (p *Provider) ReleaseAccount(accountID string) {
	if p == nil || p.router == nil {
		return
	}
	p.router.Release(context.Background(), accountID)
}

func (p *Provider) ReportFailure(accountID string, err error) {
	if p == nil || p.router == nil {
		return
	}
	var apiErr *model.APIError
	if errors.As(err, &apiErr) && apiErr != nil && apiErr.AccountFault != nil && !*apiErr.AccountFault {
		// 非账号错误（模型/请求侧）不冷却账号；积分耗尽仍需归零余额并冷却。
		if !apiCreditsExhausted(apiErr) {
			return
		}
	}
	p.router.MarkFailure(context.Background(), accountID, err)
}

func apiCreditsExhausted(err *model.APIError) bool {
	if err == nil {
		return false
	}
	if err.Code == "4008" || err.Code == "1008" {
		return true
	}
	text := strings.ToLower(err.Message)
	for _, marker := range []string{
		"exceeded the quota", "quota exceeded", "insufficient credit",
		"no credit", "积分不足", "额度不足", "code=4008", "code=1008",
		"code: 4008", "code: 1008",
	} {
		if strings.Contains(text, marker) {
			return true
		}
	}
	return false
}

func normalizeCatalogErrors(v any) map[string]any {
	out := map[string]any{}
	switch m := v.(type) {
	case map[string]any:
		for key, value := range m {
			out[key] = value
		}
	case map[string]string:
		for key, value := range m {
			out[key] = value
		}
	}
	return out
}

func catalogTimestamp(v any) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case int:
		return int64(n)
	case float64:
		return int64(n)
	case json.Number:
		if f, err := n.Int64(); err == nil {
			return f
		}
	}
	return 0
}

func emptyCatalogSnapshot() map[string]any {
	return map[string]any{
		"groups": map[string]any{}, "errors": map[string]any{},
		"fetched_at": int64(0), "model_count": 0,
	}
}

func cloneCatalogTop(cached map[string]any) map[string]any {
	out := make(map[string]any, len(cached)+2)
	for key, value := range cached {
		out[key] = value
	}
	return out
}

// cloneCatalogMapDeep 深拷贝目录快照，供管理端等非聊天热路径隔离缓存使用。
func cloneCatalogMapDeep(src map[string]any) map[string]any {
	if src == nil {
		return nil
	}
	out := make(map[string]any, len(src))
	for key, value := range src {
		out[key] = cloneCatalogValueDeep(value)
	}
	return out
}

func cloneCatalogValueDeep(value any) any {
	switch v := value.(type) {
	case map[string]any:
		return cloneCatalogMapDeep(v)
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = cloneCatalogValueDeep(item)
		}
		return out
	case []map[string]any:
		out := make([]map[string]any, len(v))
		for i, item := range v {
			out[i] = cloneCatalogMapDeep(item)
		}
		return out
	default:
		return value
	}
}

// invalidateCatalogMerge 立即丢弃进程内合并目录缓存（写入目录快照后调用）。
func (p *Provider) invalidateCatalogMerge() {
	if p == nil {
		return
	}
	p.catalogMergeMu.Lock()
	p.catalogMerge = nil
	p.catalogMergeSig = ""
	p.catalogMergeMu.Unlock()
}

// catalogSnapshotSignature 读取快照表的轻量元数据（不读 125KB payload），
// 用来判断进程内合并缓存是否仍然有效；直接写表、刷新或删除都会改变签名。
func (p *Provider) catalogSnapshotSignature(ctx context.Context) (string, error) {
	rows, err := p.db.Read().QueryContext(ctx,
		"SELECT scope, fetched_at, account_id FROM model_catalog_snapshot "+
			"WHERE scope = 'ide' "+
			"ORDER BY scope")
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) || strings.Contains(strings.ToLower(err.Error()), "no such table") {
			return "", nil
		}
		return "", err
	}
	defer rows.Close()
	var b strings.Builder
	for rows.Next() {
		var scope, accountID string
		var fetchedAt int64
		if err := rows.Scan(&scope, &fetchedAt, &accountID); err != nil {
			return "", err
		}
		fmt.Fprintf(&b, "%s|%d|%s;", scope, fetchedAt, accountID)
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	return b.String(), nil
}

func (p *Provider) readMergedCatalog(ctx context.Context) (map[string]any, error) {
	result := emptyCatalogSnapshot()
	rows, err := p.db.Read().QueryContext(ctx,
		"SELECT scope, payload, fetched_at FROM model_catalog_snapshot "+
			"WHERE scope = 'ide' "+
			"ORDER BY scope")
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) || strings.Contains(strings.ToLower(err.Error()), "no such table") {
			return result, nil
		}
		return nil, err
	}
	defer rows.Close()
	groups := result["groups"].(map[string]any)
	errsMap := result["errors"].(map[string]any)
	var fetchedAt int64
	for rows.Next() {
		var scope, payload string
		var rowFetched int64
		if err := rows.Scan(&scope, &payload, &rowFetched); err != nil {
			return nil, err
		}
		var parsed map[string]any
		if err := json.Unmarshal([]byte(payload), &parsed); err != nil {
			continue
		}
		incoming, _ := parsed["groups"].(map[string]any)
		for key, group := range incoming {
			groups[key] = group
		}
		for key, value := range normalizeCatalogErrors(parsed["errors"]) {
			errsMap[key] = value
		}
		if ts := catalogTimestamp(parsed["fetched_at"]); ts > fetchedAt {
			fetchedAt = ts
		}
		if rowFetched > fetchedAt {
			fetchedAt = rowFetched
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	modelCount := 0
	for _, raw := range groups {
		if group, ok := raw.(map[string]any); ok {
			modelCount += intValue(group["model_count"])
		}
	}
	result["fetched_at"] = fetchedAt
	result["model_count"] = modelCount
	return result, nil
}

// loadCatalog 返回 ide/web 合并后的目录快照，并复用进程内合并缓存；
// 每次只校验 DB 快照元数据签名，命中缓存时不再读取/解析 payload。
func (p *Provider) loadCatalog(ctx context.Context) (map[string]any, error) {
	if p == nil || p.db == nil || p.db.Read() == nil {
		return emptyCatalogSnapshot(), nil
	}
	sig, err := p.catalogSnapshotSignature(ctx)
	if err != nil {
		return nil, err
	}
	p.catalogMergeMu.Lock()
	if p.catalogMerge != nil && p.catalogMergeSig == sig {
		cached := cloneCatalogTop(p.catalogMerge)
		p.catalogMergeMu.Unlock()
		return cached, nil
	}
	p.catalogMergeMu.Unlock()
	result, err := p.readMergedCatalog(ctx)
	if err != nil {
		return nil, err
	}
	p.catalogMergeMu.Lock()
	p.catalogMergeSig = sig
	p.catalogMerge = result
	p.catalogMergeMu.Unlock()
	return cloneCatalogTop(result), nil
}

// catalogDBStore 把 store.DB 适配成 upstream catalogStore。
type catalogDBStore struct {
	db       *store.DB
	onChange func()
}

func (c *catalogDBStore) LoadCatalog(ctx context.Context) (map[string]upstream.CatalogSnapshot, error) {
	out := map[string]upstream.CatalogSnapshot{}
	if c == nil || c.db == nil {
		return out, nil
	}
	rows, err := c.db.Read().QueryContext(ctx, "SELECT scope, payload, fetched_at, account_id FROM model_catalog_snapshot")
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "no such table") {
			return out, nil
		}
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var scope, payload, accountID string
		var fetchedAt int64
		if rows.Scan(&scope, &payload, &fetchedAt, &accountID) != nil {
			continue
		}
		var parsed map[string]any
		if json.Unmarshal([]byte(payload), &parsed) == nil && parsed != nil {
			out[scope] = upstream.CatalogSnapshot{FetchedAt: fetchedAt, Payload: parsed, AccountID: accountID}
		}
	}
	return out, nil
}

func (c *catalogDBStore) SaveCatalog(ctx context.Context, scope string, payload map[string]any, fetchedAt int64, accountID string) error {
	if c == nil || c.db == nil {
		return nil
	}
	raw, _ := json.Marshal(payload)
	_, err := c.db.Write().ExecContext(ctx, `
INSERT INTO model_catalog_snapshot(scope, payload, fetched_at, account_id) VALUES(?,?,?,?)
ON CONFLICT(scope) DO UPDATE SET payload=excluded.payload, fetched_at=excluded.fetched_at, account_id=excluded.account_id`,
		scope, string(raw), fetchedAt, accountID)
	if err == nil && c.onChange != nil {
		c.onChange()
	}
	return err
}

func (c *catalogDBStore) ClearCatalog(ctx context.Context) error {
	if c == nil || c.db == nil {
		return nil
	}
	_, err := c.db.Write().ExecContext(ctx, "DELETE FROM model_catalog_snapshot")
	if err == nil && c.onChange != nil {
		c.onChange()
	}
	return err
}

func stringValue(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

func stringValues(v any) []string {
	list, ok := v.([]any)
	if !ok {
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

func intValue(v any) int {
	switch n := v.(type) {
	case float64:
		return int(n)
	case int:
		return n
	case int64:
		return int(n)
	}
	return 0
}

func boolValue(v any) bool {
	b, _ := v.(bool)
	return b
}

func floatValue(v any) (float64, bool) {
	f, ok := v.(float64)
	return f, ok
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func (p *Provider) activityOptions() upstream.ActivityOptions {
	opts := upstream.ActivityOptions{}
	var cfg *config.Config
	if p != nil {
		cfg = p.cfg
	}
	profile := cfg.TraeProfile()
	opts.AuthHost = profile.AuthHost
	opts.UsageAPIHost = profile.UsageAPIHost
	opts.IDEVersion = profile.IDEVersion
	opts.IDEVersionCode = profile.IDEVersionCode
	opts.AppID = profile.AppID
	return opts
}

func attachBillingWithHook(db *store.DB, onExhausted func(ctx context.Context, accountID string), requestID string, cachedTokens int, credits float64, estimated bool, cachedInferred ...int) error {
	if db == nil || requestID == "" {
		return nil
	}
	inferredFlag := 0
	if len(cachedInferred) > 0 {
		inferredFlag = cachedInferred[0]
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	exhausted := false
	exhaustedAccountID := ""
	err := db.Tx(ctx, func(tx *sql.Tx) error {
		var day, accountID string
		var prompt, oldCached, oldBillingOK int
		var oldCredits float64
		err := tx.QueryRowContext(ctx,
			"SELECT date(created_at, 'unixepoch', 'localtime'), account_id, prompt_tokens, cached_tokens, credits, billing_ok "+
				"FROM usage_events WHERE request_id = ? ORDER BY id DESC LIMIT 1", requestID,
		).Scan(&day, &accountID, &prompt, &oldCached, &oldCredits, &oldBillingOK)
		if errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if err != nil {
			return err
		}
		newCached := cachedTokens
		if newCached < 0 {
			newCached = 0
		}
		if prompt > 0 && newCached > prompt {
			newCached = prompt
		}
		newCredits := credits
		if newCredits < 0 {
			newCredits = 0
		}
		deltaCached := newCached - oldCached
		deltaCredits := newCredits - oldCredits
		wasBilled := oldBillingOK != 0
		billingOK, billingType := 1, "bill"
		if estimated {
			billingOK, billingType = 0, "estimated"
			inferredFlag = 0
		}
		if _, err := tx.ExecContext(ctx,
			"UPDATE usage_events SET cached_tokens = ?, credits = ?, billing_ok = ?, billing_type = ?, cached_inferred = ? WHERE request_id = ?",
			newCached, newCredits, billingOK, billingType, inferredFlag, requestID); err != nil {
			return err
		}
		billedCached, billedPrompt, billedCount := 0, 0, 0
		if prompt > 0 && !estimated {
			if wasBilled {
				billedCached = deltaCached
			} else {
				billedCached = newCached
				billedPrompt = prompt
				billedCount = 1
			}
		}
		now := time.Now().Unix()
		if _, err := tx.ExecContext(ctx, "INSERT OR IGNORE INTO usage_daily(day, provider, updated_at) VALUES(?, ?, ?)", day, credit.ProviderTrae, now); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx,
			"UPDATE usage_daily SET cached_tokens = cached_tokens + ?, credits = credits + ?, "+
				"billed_cached = billed_cached + ?, billed_prompt = billed_prompt + ?, "+
				"billed_count = billed_count + ?, updated_at = ? WHERE day = ? AND provider = ?",
			deltaCached, deltaCredits, billedCached, billedPrompt, billedCount, now, day, credit.ProviderTrae); err != nil {
			return err
		}
		if deltaCredits > 0 && accountID != "" {
			if err := credit.DebitTx(ctx, tx, credit.ProviderTrae, accountID, deltaCredits, requestID); err != nil {
				return err
			}
			if avail, calibrated, err := credit.SnapshotAvailableTx(ctx, tx, credit.ProviderTrae, accountID); err == nil && calibrated && avail <= 0 {
				exhausted = true
				exhaustedAccountID = accountID
			}
		}
		return nil
	})
	if err == nil && exhausted && onExhausted != nil {
		onExhausted(ctx, exhaustedAccountID)
	}
	return err
}

const (
	defaultBillingRetryInterval = 100 * time.Millisecond
	defaultBillingRetryWindow   = 4 * time.Second
)

type billingRetryEntry struct {
	cachedTokens   int
	credits        float64
	estimated      bool
	cachedInferred int
	gen            uint64
	deadline       time.Time
}

// attachBillingWithRetry 先同步回灌；失败时按 requestID 去重进入后台重试，保留最后一次注入值。
func (p *Provider) attachBillingWithRetry(requestID string, cachedTokens int, credits float64, estimated bool, cachedInferred ...int) {
	inferredFlag := 0
	if len(cachedInferred) > 0 {
		inferredFlag = cachedInferred[0]
	}
	if p == nil || p.db == nil || requestID == "" {
		return
	}
	p.billingAttachMu.Lock()
	defer p.billingAttachMu.Unlock()
	if err := attachBillingWithHook(p.db, p.MarkSnapshotCreditExhausted, requestID, cachedTokens, credits, estimated, inferredFlag); err == nil {
		p.billingRetryMu.Lock()
		delete(p.billingRetryPending, requestID)
		p.billingRetryMu.Unlock()
		return
	}
	p.enqueueBillingRetry(requestID, cachedTokens, credits, estimated, inferredFlag)
}

func (p *Provider) enqueueBillingRetry(requestID string, cachedTokens int, credits float64, estimated bool, cachedInferred ...int) {
	inferredFlag := 0
	if len(cachedInferred) > 0 {
		inferredFlag = cachedInferred[0]
	}
	interval := p.billingRetryInterval
	if interval <= 0 {
		interval = defaultBillingRetryInterval
	}
	window := p.billingRetryWindow
	if window <= 0 {
		window = defaultBillingRetryWindow
	}
	p.billingRetryMu.Lock()
	defer p.billingRetryMu.Unlock()
	if p.billingRetryClosed {
		return
	}
	if p.billingRetryPending == nil {
		p.billingRetryPending = map[string]*billingRetryEntry{}
	}
	p.billingRetryGen++
	gen := p.billingRetryGen
	entry := p.billingRetryPending[requestID]
	if entry == nil {
		entry = &billingRetryEntry{}
		p.billingRetryPending[requestID] = entry
	}
	entry.cachedTokens = cachedTokens
	entry.credits = credits
	entry.estimated = estimated
	entry.cachedInferred = inferredFlag
	entry.gen = gen
	entry.deadline = time.Now().Add(window)
	p.billingRetryOnce.Do(func() {
		if p.billingRetryStop == nil {
			p.billingRetryStop = make(chan struct{})
		}
		stop := p.billingRetryStop
		p.billingRetryWG.Add(1)
		go p.runBillingRetryWorker(stop, interval)
	})
}

func (p *Provider) runBillingRetryWorker(stop <-chan struct{}, interval time.Duration) {
	defer p.billingRetryWG.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			p.retryPendingBilling()
		}
	}
}

func (p *Provider) retryPendingBilling() {
	p.billingRetryMu.Lock()
	if len(p.billingRetryPending) == 0 {
		p.billingRetryMu.Unlock()
		return
	}
	ids := make([]string, 0, len(p.billingRetryPending))
	for requestID := range p.billingRetryPending {
		ids = append(ids, requestID)
	}
	p.billingRetryMu.Unlock()
	for _, requestID := range ids {
		p.billingAttachMu.Lock()
		p.billingRetryMu.Lock()
		entry := p.billingRetryPending[requestID]
		if entry == nil {
			p.billingRetryMu.Unlock()
			p.billingAttachMu.Unlock()
			continue
		}
		if !time.Now().Before(entry.deadline) {
			delete(p.billingRetryPending, requestID)
			p.billingRetryMu.Unlock()
			p.billingAttachMu.Unlock()
			continue
		}
		snapshot := *entry
		p.billingRetryMu.Unlock()
		if err := attachBillingWithHook(p.db, p.MarkSnapshotCreditExhausted, requestID, snapshot.cachedTokens, snapshot.credits, snapshot.estimated, snapshot.cachedInferred); err == nil {
			p.billingRetryMu.Lock()
			if current := p.billingRetryPending[requestID]; current != nil && current.gen == snapshot.gen {
				delete(p.billingRetryPending, requestID)
			}
			p.billingRetryMu.Unlock()
		}
		p.billingAttachMu.Unlock()
	}
}

func (p *Provider) stopBillingRetries() {
	if p == nil {
		return
	}
	p.billingRetryMu.Lock()
	if p.billingRetryClosed {
		p.billingRetryMu.Unlock()
		p.billingRetryWG.Wait()
		return
	}
	p.billingRetryClosed = true
	stop := p.billingRetryStop
	p.billingRetryPending = nil
	p.billingRetryMu.Unlock()
	if stop != nil {
		close(stop)
	}
	p.billingRetryWG.Wait()
}

const (
	estimateDefaultA = 570.0
	estimateDefaultB = 14.0
	estimateDefaultC = 1600.0
)

func roundCredits(v float64) float64 {
	return math.Round(v*10000) / 10000
}

// estimateCreditsFor 估算积分与缓存 token，对齐 api_keys.py estimate_credits_for。
const (
	cachedInferPrecisionOff      = "off"
	cachedInferPrecisionStandard = "standard"
	cachedInferPrecisionHigh     = "high"
)

// currentConfig 返回最新配置快照；ApplyConfig 会整体替换 cfg 指针。
func (p *Provider) currentConfig() config.Config {
	if p == nil {
		return config.Config{}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cfg == nil {
		return config.Config{}
	}
	return *p.cfg
}

// cachedInferPrecision 归一化反推精度：off / standard / high，空值按 high。
func (p *Provider) cachedInferPrecision() string {
	switch strings.ToLower(strings.TrimSpace(p.currentConfig().CachedInferPrecision)) {
	case cachedInferPrecisionOff, "false", "0":
		return cachedInferPrecisionOff
	case cachedInferPrecisionStandard:
		return cachedInferPrecisionStandard
	default:
		return cachedInferPrecisionHigh
	}
}

// inferCachedTokens 在上游不报缓存命中时，按模型目录价与真实积分反推缓存 token。
// clean=true 仅当使用 high 精度积分且聚合缓存占比落在 (0,1) 内未触发截断，可作缓存率先验样本。
func (p *Provider) inferCachedTokens(accountID, model string, prompts, completions []int, credits float64) ([]int, bool, bool) {
	_ = accountID
	cfg := p.currentConfig()
	if p.cachedInferPrecision() == cachedInferPrecisionOff {
		return nil, false, false
	}
	if cfg.CachedInferMinCredits > 0 && credits < cfg.CachedInferMinCredits {
		return nil, false, false
	}
	cost := modelCatalogCost(p.db, model)
	if cost <= 0 {
		return nil, false, false
	}
	a, b, c := estimateCoefficients(p.db)
	return inferCachedFromCredits(cost, a, b, c, prompts, completions, credits)
}

// inferCachedFromCredits 把「全未命中价 - 真实积分」换算成缓存命中量：
// 全未命中价 = cost×(a×prompt + c×completion)×1e-6，每命中 1 个 token 省下 cost×(a-b)×1e-6 积分。
func inferCachedFromCredits(cost, a, b, c float64, prompts, completions []int, credits float64) (out []int, clean bool, ok bool) {
	if cost <= 0 || a <= b {
		return nil, false, false
	}
	full, spread := 0.0, 0.0
	for i, prompt := range prompts {
		if prompt <= 0 {
			continue
		}
		completion := 0
		if i < len(completions) && completions[i] > 0 {
			completion = completions[i]
		}
		full += cost * (a*float64(prompt) + c*float64(completion)) * 1e-6
		spread += cost * (a - b) * float64(prompt) * 1e-6
	}
	if spread <= 0 {
		return nil, false, false
	}
	ratio := (full - credits) / spread
	clean = ratio > credit.CachedInferDefaultMinRatio && ratio < credit.CachedInferDefaultMaxRatio
	out = make([]int, len(prompts))
	for i, prompt := range prompts {
		if prompt <= 0 {
			continue
		}
		cached := int(math.Round(float64(prompt) * ratio))
		if cached < 0 {
			cached = 0
		}
		if cached > prompt {
			cached = prompt
		}
		out[i] = cached
	}
	return out, clean, true
}

// estimateCreditsFor 无上游订单时估算：积分走账号同模型经验实付单价（不依赖缓存率公式，避免循环自反馈），
// 缓存 token 优先用上游显式上报值，否则参考干净缓存率先验；先验只用于展示缓存数，不参与积分单价计算。
func estimateCreditsFor(db *store.DB, accountID string, promptTokens int, model string, completionTokens, cachedTokens int) (int, float64) {
	if db == nil || db.Read() == nil || promptTokens <= 0 {
		return 0, 0
	}
	cached := cachedTokens
	if cached <= 0 {
		cached = int(math.Round(float64(promptTokens) * credit.EmpiricalCacheRatio(context.Background(), db.Read(), accountID)))
	}
	if cached < 0 {
		cached = 0
	}
	if cached > promptTokens {
		cached = promptTokens
	}
	if unitPrice := credit.EmpiricalModelUnitPrice(context.Background(), db.Read(), accountID, model); unitPrice > 0 {
		return cached, roundCredits(float64(promptTokens) * unitPrice)
	}
	// 无历史实付账单时退回目录公式（cachedTokens 仅由上游显式上报时非零）。
	if cost := modelCatalogCost(db, model); cost > 0 {
		a, b, c := estimateCoefficients(db)
		uncached := promptTokens - cached
		completion := max(0, completionTokens)
		credits := cost * (a*float64(uncached) + b*float64(cached) + c*float64(completion)) * 1e-6
		if credits > 0 {
			return cached, roundCredits(credits)
		}
	}
	return cached, 0
}

// modelCostCandidates 归一化模型名并生成候选 config_name，兼容 ide-/solo- 前缀与档位后缀。
func modelCostCandidates(model string) []string {
	return credit.ModelKeyCandidates(model)
}

func modelCatalogCost(db *store.DB, model string) float64 {
	candidates := modelCostCandidates(model)
	if len(candidates) == 0 || db == nil || db.Read() == nil {
		return 0
	}
	var payload string
	if err := db.Read().QueryRowContext(context.Background(),
		"SELECT payload FROM model_catalog_snapshot WHERE scope = 'ide'").Scan(&payload); err != nil {
		return 0
	}
	var parsed map[string]any
	if json.Unmarshal([]byte(payload), &parsed) != nil {
		return 0
	}
	groups, _ := parsed["groups"].(map[string]any)
	costs := map[string]float64{}
	for _, rawGroup := range groups {
		group, ok := rawGroup.(map[string]any)
		if !ok {
			continue
		}
		for _, entry := range mapSliceAny(group["models"]) {
			name := strings.ToLower(strings.TrimSpace(stringValue(entry["config_name"])))
			if name == "" {
				continue
			}
			if v, ok := floatValue(entry["usage_cost"]); ok && v > costs[name] {
				costs[name] = v
			}
		}
	}
	for _, candidate := range candidates {
		if cost := costs[candidate]; cost > 0 {
			return cost
		}
	}
	return 0
}

func estimateCoefficients(db *store.DB) (float64, float64, float64) {
	a, b, c := estimateDefaultA, estimateDefaultB, estimateDefaultC
	if db == nil {
		return a, b, c
	}
	raw, ok, _ := db.GetSetting(context.Background(), "billing:estimate_coef")
	if !ok || strings.TrimSpace(raw) == "" {
		return a, b, c
	}
	var data map[string]any
	if json.Unmarshal([]byte(raw), &data) != nil {
		return a, b, c
	}
	if v, ok := floatValue(data["a"]); ok && v >= 0 {
		a = v
	}
	if v, ok := floatValue(data["b"]); ok && v >= 0 {
		b = v
	}
	if v, ok := floatValue(data["c"]); ok && v >= 0 {
		c = v
	}
	return a, b, c
}

// nativeBillingWeight 对齐 Python api_keys.cost_weight：按可校准系数折算
// 未缓存输入、缓存输入、输出三轮累计 token 的积分分摊权重。
func nativeBillingWeight(db *store.DB, promptTokens, cachedTokens, completionTokens int) float64 {
	prompt := promptTokens
	if prompt < 0 {
		prompt = 0
	}
	if prompt <= 0 {
		return 0
	}
	cached := cachedTokens
	if cached < 0 {
		cached = 0
	}
	if cached > prompt {
		cached = prompt
	}
	completion := completionTokens
	if completion < 0 {
		completion = 0
	}
	a, b, c := estimateCoefficients(db)
	return a*float64(prompt-cached) + b*float64(cached) + c*float64(completion)
}
