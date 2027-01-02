// Package xhx 实现小浣熊（Xhx）原生账号池后端。
package xhx

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/many-mouth/many-mouth/internal/core/checkinslot"
	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/credit"
	"github.com/many-mouth/many-mouth/internal/core/egress"
	"github.com/many-mouth/many-mouth/internal/core/model"
	"github.com/many-mouth/many-mouth/internal/core/provider"
	reasoningmap "github.com/many-mouth/many-mouth/internal/core/reasoning"
	"github.com/many-mouth/many-mouth/internal/core/security"
	"github.com/many-mouth/many-mouth/internal/core/store"
)

const (
	providerID  = "xhx"
	displayName = "Xhx"
)

// Provider 是小浣熊账号池后端。
type Provider struct {
	mu          sync.RWMutex
	appCfg      *config.Config
	db          *store.DB
	box         *security.SecretBox
	store       *accountStore
	api         *apiClient
	conf        Config
	id          string
	displayName string

	statsMu    sync.Mutex
	stats      map[string]*accountStat
	renewLocks map[string]*sync.Mutex

	refreshAllMu      sync.Mutex
	refreshAllRunning bool

	pointsRefreshing atomic.Bool

	schedDone   map[string]string
	schedLoaded bool

	checkinMu      sync.Mutex
	checkinRunning bool

	catalogMu      sync.RWMutex
	catalog        []catalogModel
	catalogFetched int64
	catalogLoading bool

	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
	closed   bool

	billMu   sync.Mutex
	billJobs map[string]*billJob

	acctCatalogMu sync.Mutex
	acctCatalogs  map[string]acctCatalogCacheEntry
}

// New 根据全局配置与数据库构造 xhx Provider。
func New(cfg *config.Config, db *store.DB) provider.Provider {
	var box *security.SecretBox
	if cfg != nil && len(cfg.MasterKey) == 32 {
		if b, err := security.NewSecretBox(cfg.MasterKey); err == nil {
			box = b
		}
	}
	conf := loadConfig(context.Background(), db)
	p := &Provider{
		appCfg: cfg, db: db, box: box,
		store: newAccountStore(db, box),
		conf:  conf, id: providerID, displayName: displayName,
		stats: map[string]*accountStat{}, renewLocks: map[string]*sync.Mutex{},
		stopCh: make(chan struct{}), billJobs: map[string]*billJob{}, schedDone: map[string]string{},
		acctCatalogs: map[string]acctCatalogCacheEntry{},
	}
	// New 与 updateConfig 共用统一构造，确保重建 client 时始终重新包装 egress transport。
	p.api = p.buildAPIClient(conf)
	p.loadPersistedCooldowns()
	p.loadCatalogCache()
	if db != nil {
		p.seedBalances()
		p.triggerCatalogRefresh(false)
		p.startBackground()
	}
	return p
}

// buildAPIClient 构造带网络出口路由绑定的上游客户端。
func (p *Provider) buildAPIClient(cfg Config) *apiClient {
	api := newAPIClient(cfg.Origin, time.Duration(cfg.RequestTimeout*float64(time.Second)))
	api.http.Transport = egress.WrapTransport(api.http.Transport, providerID, egress.CachedPoolResolver(xhxPoolResolver(p.db)))
	api.applyConfig(cfg)
	return api
}

// xhxPoolResolver 查询账号所属账号池，供网络出口路由使用。
func xhxPoolResolver(db *store.DB) func(string) string {
	if db == nil || db.Read() == nil {
		return nil
	}
	return func(accountID string) string {
		var pool string
		if err := db.Read().QueryRowContext(context.Background(), "SELECT COALESCE(pool_id, '') FROM xhx_accounts WHERE uid = ?", accountID).Scan(&pool); err != nil {
			return ""
		}
		return pool
	}
}

func (p *Provider) ID() string          { return p.id }
func (p *Provider) DisplayName() string { return p.displayName }

// ModelIDSeparator 声明管理接口里的模型 ID 使用 xhx- 前缀（与 /v1/models 一致），不使用 xhx/。
func (p *Provider) ModelIDSeparator() string { return "-" }

func (p *Provider) Capabilities() model.ProviderCapabilities {
	return model.ProviderCapabilities{
		Tools: true, Multimodal: true, NativeTools: true,
		AccountPool: true, Catalog: true,
	}
}

// ApplyConfig 响应全局设置热更新。
func (p *Provider) ApplyConfig(cfg *config.Config) {
	p.mu.Lock()
	p.appCfg = cfg
	p.mu.Unlock()
}

func (p *Provider) configSnapshot() Config {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.conf
}

func (p *Provider) currentConfig() Config { return p.configSnapshot() }

func (p *Provider) updateConfig(ctx context.Context, patch map[string]any) (Config, []string, error) {
	p.mu.Lock()
	cfg := p.conf
	p.mu.Unlock()
	for key, raw := range patch {
		switch key {
		case "origin":
			v := strings.TrimRight(strings.TrimSpace(asStringValue(raw)), "/")
			if v != "" && !strings.HasPrefix(v, "http://") && !strings.HasPrefix(v, "https://") {
				return cfg, nil, errors.New("origin 必须以 http:// 或 https:// 开头")
			}
			if v != "" {
				cfg.Origin = v
			}
		case "points_refresh_time":
			v := strings.TrimSpace(asStringValue(raw))
			if _, err := time.Parse("15:04", v); err != nil {
				return cfg, nil, errors.New("points_refresh_time 格式应为 HH:MM（例如 10:00）")
			}
			cfg.CreditRefreshTimes = v
		case "credit_refresh_times", "points_refresh_times", "token_refresh_times", "auto_renew_times":
			v := strings.TrimSpace(asStringValue(raw))
			name := "credit_refresh_times"
			if key == "token_refresh_times" || key == "auto_renew_times" {
				name = "token_refresh_times"
			}
			if v != "" && checkinslot.NormalizeScheduleTimes(v) == "" {
				return cfg, nil, errors.New(name + " 需写成 HH:MM，多个用逗号隔开；留空表示关闭")
			}
			if name == "credit_refresh_times" {
				cfg.CreditRefreshTimes = checkinslot.NormalizeScheduleTimes(v)
			} else {
				cfg.TokenRefreshTimes = checkinslot.NormalizeScheduleTimes(v)
			}
		case "account_stagger_seconds":
			cfg.AccountStaggerSeconds = int(floatValue(raw))
		case "account_jitter_seconds":
			cfg.AccountJitterSeconds = int(floatValue(raw))
		case "schedule_jitter_minutes":
			cfg.ScheduleJitterMinutes = int(floatValue(raw))
		case "refresh_days":
			cfg.RefreshDays = floatValue(raw)
		case "cooldown":
			cfg.Cooldown = floatValue(raw)
		case "request_timeout":
			cfg.RequestTimeout = floatValue(raw)
		case "request_retries":
			cfg.RequestRetries = int(floatValue(raw))
		case "heartbeat_interval":
			cfg.HeartbeatInterval = floatValue(raw)
		case "catalog_refresh_hours":
			cfg.CatalogRefreshHours = floatValue(raw)
		case "catalog_refresh_time":
			v := strings.TrimSpace(asStringValue(raw))
			if v != "" {
				if _, err := time.Parse("15:04", v); err != nil {
					return cfg, nil, errors.New("catalog_refresh_time 格式应为 HH:MM（例如 10:00），留空表示关闭")
				}
			}
			cfg.CatalogRefreshTime = v
		case "max_inflight":
			cfg.MaxInflight = int(floatValue(raw))
		case "auto_renew", "token_refresh_enabled":
			cfg.AutoRenew = raw == true || strings.EqualFold(asStringValue(raw), "true")
		case "prefer_expiring":
			cfg.PreferExpiring = raw == true || strings.EqualFold(asStringValue(raw), "true")
		case "min_account_credits":
			cfg.MinCredits = floatValue(raw)
		case "session_credit_share":
			cfg.CreditShare = floatValue(raw)
		case "device_heartbeat":
			cfg.DeviceHeartbeat = raw == true || strings.EqualFold(asStringValue(raw), "true")
		case "runtime_heartbeat":
			cfg.RuntimeHeartbeat = raw == true || strings.EqualFold(asStringValue(raw), "true")
		case "forward_sampling_params":
			cfg.ForwardSamplingParams = raw == true || strings.EqualFold(asStringValue(raw), "true")
		case "v1_fallback_on_200114":
			cfg.V1FallbackOn200114 = raw == true || strings.EqualFold(asStringValue(raw), "true")
		case "renderer_platform":
			cfg.RendererPlatform = strings.TrimSpace(asStringValue(raw))
		case "renderer_client_version":
			cfg.RendererClientVersion = strings.TrimSpace(asStringValue(raw))
		case "renderer_language":
			cfg.RendererLanguage = strings.TrimSpace(asStringValue(raw))
		case "account_requests_per_hour":
			cfg.AccountRequestsPerHour = int(floatValue(raw))
		default:
			return cfg, nil, errors.New("settings_not_writable: " + key)
		}
	}
	if cfg.RefreshDays < 0 || cfg.RefreshDays > 365 {
		return cfg, nil, errors.New("refresh_days 超出范围 [0, 365]")
	}
	if cfg.Cooldown < 30 || cfg.Cooldown > 3600 {
		return cfg, nil, errors.New("冷却时长需在 30 到 3600 秒之间")
	}
	if cfg.RequestTimeout < 10 || cfg.RequestTimeout > 3600 {
		return cfg, nil, errors.New("request_timeout 超出范围 [10, 3600]")
	}
	if cfg.RequestRetries < 0 || cfg.RequestRetries > 5 {
		return cfg, nil, errors.New("request_retries 超出范围 [0, 5]")
	}
	if cfg.HeartbeatInterval < 30 || cfg.HeartbeatInterval > 300 {
		return cfg, nil, errors.New("heartbeat_interval 超出范围 [30, 300]")
	}
	if cfg.CatalogRefreshHours < 1 || cfg.CatalogRefreshHours > 168 {
		return cfg, nil, errors.New("catalog_refresh_hours 超出范围 [1, 168]")
	}
	if cfg.MaxInflight < 0 || cfg.MaxInflight > 20 {
		return cfg, nil, errors.New("max_inflight 超出范围 [0, 20]")
	}
	if cfg.MinCredits < 0 || cfg.MinCredits > 1e9 {
		return cfg, nil, errors.New("min_account_credits 超出范围 [0, 1000000000]")
	}
	if cfg.CreditShare < 0 || cfg.CreditShare > 100 {
		return cfg, nil, errors.New("session_credit_share 超出范围 [0, 100]")
	}
	if cfg.AccountStaggerSeconds < 0 || cfg.AccountStaggerSeconds > 600 {
		return cfg, nil, errors.New("account_stagger_seconds 超出范围 [0, 600]")
	}
	if cfg.AccountJitterSeconds < 0 || cfg.AccountJitterSeconds > 3600 {
		return cfg, nil, errors.New("account_jitter_seconds 超出范围 [0, 3600]")
	}
	if cfg.ScheduleJitterMinutes < 0 || cfg.ScheduleJitterMinutes > 180 {
		return cfg, nil, errors.New("schedule_jitter_minutes 超出范围 [0, 180]")
	}
	if cfg.AccountRequestsPerHour < 0 || cfg.AccountRequestsPerHour > 50 {
		return cfg, nil, errors.New("account_requests_per_hour 超出范围 [0, 50]")
	}
	cfg = normalizeConfig(cfg)
	if err := saveConfig(ctx, p.db, cfg); err != nil {
		return cfg, nil, err
	}
	p.mu.Lock()
	p.conf = cfg
	p.api = p.buildAPIClient(cfg)
	p.mu.Unlock()
	p.acctCatalogMu.Lock()
	p.acctCatalogs = map[string]acctCatalogCacheEntry{}
	p.acctCatalogMu.Unlock()
	return cfg, []string{}, nil
}

// ---- 会话 / 目录 ----

func (p *Provider) Models(ctx context.Context) ([]model.Model, error) {
	catalog, err := p.ensureCatalog(ctx, false)
	if err != nil && len(catalog) == 0 {
		return nil, err
	}
	out := make([]model.Model, 0, len(catalog))
	for _, item := range catalog {
		if strings.TrimSpace(item.Name) == "" {
			continue
		}
		if !item.Visible {
			continue
		}
		displayName := firstNonEmptyString(strings.TrimSpace(item.DisplayName), item.Name)
		m := model.Model{
			ID: item.Name, Name: displayName, Provider: providerID,
			ContextWindow: item.ContextWindow, MaxContext: item.ContextWindow,
			MaxOutput: item.MaxTokens, PromptMaxTokens: xhxPromptMaxTokens(item.ContextWindow, item.MaxTokens),
			Multimodal: item.Vision, ToolsSupported: true, MaxMode: xhxMaxMode(item.ContextWindow),
		}
		if cost := item.UsageCost(); cost != nil {
			m.UsageCost = cost
		}
		if item.Thinking != nil {
			m.ReasoningLevels = append([]string(nil), item.Thinking.Levels...)
			m.DefaultReasoningLevel = strings.TrimSpace(item.Thinking.DefaultLevel)
		}
		out = append(out, m)
	}
	return out, nil
}

// InflightStats 返回当前在途请求、在途账号数与总并发上限。
func (p *Provider) InflightStats() (active, accounts, limit int) {
	active = p.totalInflight()
	accounts = p.inflightAccounts()
	cfg := p.configSnapshot()
	if cfg.MaxInflight > 0 && p.store != nil {
		if list, err := p.store.listAccounts(context.Background()); err == nil {
			n := 0
			for _, acc := range list {
				if !acc.Disabled {
					n++
				}
			}
			limit = n * cfg.MaxInflight
		}
	}
	return
}

func xhxPromptMaxTokens(contextWindow, maxTokens int) int {
	if contextWindow <= 0 {
		return 0
	}
	if maxTokens > 0 && maxTokens < contextWindow {
		return contextWindow - maxTokens
	}
	return contextWindow
}

func xhxMaxMode(contextWindow int) bool {
	return contextWindow >= 950_000
}

func xhxUsageCost(item catalogModel) any {
	if cost := item.UsageCost(); cost != nil {
		return *cost
	}
	return nil
}

func (p *Provider) seedBalances() {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	accounts, err := p.store.listAccounts(ctx)
	if err != nil {
		return
	}
	for _, acc := range accounts {
		snap, err := p.store.loadPoints(ctx, acc.AccountID)
		if err != nil || snap == nil {
			continue
		}
		balance, _ := snap["balance"].(map[string]any)
		if balance == nil {
			continue
		}
		available := int64(intFromAny(balance["available_points"]))
		if balance["available_points"] == nil {
			available = int64(intFromAny(balance["available"]))
		}
		var expiring *int64
		var expireAt *float64
		switch list := snap["bills"].(type) {
		case []map[string]any:
			e, ea := expiringSummary(list)
			expiring, expireAt = &e, &ea
		case []any:
			bills := make([]map[string]any, 0, len(list))
			for _, item := range list {
				if m, ok := item.(map[string]any); ok {
					bills = append(bills, m)
				}
			}
			e, ea := expiringSummary(bills)
			expiring, expireAt = &e, &ea
		}
		p.updateBalance(acc.AccountID, available, expiring, expireAt)
	}
}

func (p *Provider) loadCatalogCache() {
	if p.store == nil {
		return
	}
	raw, fetched := p.store.loadCatalog(context.Background())
	if len(raw) == 0 {
		return
	}
	var items []catalogModel
	if json.Unmarshal(raw, &items) != nil {
		return
	}
	// 旧缓存的 display_name 与模型 ID 相同（或为空）：视为过期，触发一次重新拉取。
	staleDisplay := false
	for _, item := range items {
		if want, ok := xhxModelDisplayNames[item.Name]; ok && item.DisplayName != want {
			staleDisplay = true
			break
		}
		if strings.TrimSpace(item.DisplayName) == "" {
			staleDisplay = true
			break
		}
	}
	if staleDisplay {
		fetched = 0
	}
	p.catalogMu.Lock()
	p.catalog = items
	p.catalogFetched = fetched
	p.catalogMu.Unlock()
}

type acctCatalogCacheEntry struct {
	models  []catalogModel
	at      time.Time
	retryAt time.Time
}

const (
	accountCatalogTTL           = 10 * time.Minute
	accountCatalogRetryInterval = time.Minute
)

// accountCatalogForChat 读取服务账号自己的模型目录（10 分钟缓存，失败 60 秒内不重试）。
// 拉取失败或空目录时返回 nil（或该账号上次成功的目录），不拿其他账号的目录顶替。
func (p *Provider) accountCatalogForChat(ctx context.Context, acc *Account) []catalogModel {
	if p == nil || p.api == nil || acc == nil || strings.TrimSpace(acc.AccountID) == "" || !isOfficialHost(p.api.origin) {
		return nil
	}
	key := acc.AccountID
	now := time.Now()
	p.acctCatalogMu.Lock()
	if p.acctCatalogs == nil {
		p.acctCatalogs = map[string]acctCatalogCacheEntry{}
	}
	ent := p.acctCatalogs[key]
	if len(ent.models) > 0 && now.Sub(ent.at) < accountCatalogTTL {
		models := append([]catalogModel(nil), ent.models...)
		p.acctCatalogMu.Unlock()
		return models
	}
	if now.Before(ent.retryAt) {
		models := append([]catalogModel(nil), ent.models...)
		p.acctCatalogMu.Unlock()
		return models
	}
	p.acctCatalogMu.Unlock()

	fctx := ctx
	if fctx == nil {
		fctx = context.Background()
	}
	fctx, cancel := context.WithTimeout(egress.WithAccount(fctx, providerID, acc.AccountID), 4*time.Second)
	items, err := p.api.modelCatalog(fctx, acc.AccessToken, orgCodeHeaderValue(acc.OfficeIdentity))
	cancel()

	p.acctCatalogMu.Lock()
	defer p.acctCatalogMu.Unlock()
	if err != nil || len(items) == 0 {
		ent.retryAt = now.Add(accountCatalogRetryInterval)
		p.acctCatalogs[key] = ent
		return append([]catalogModel(nil), ent.models...)
	}
	ent.models = append([]catalogModel(nil), items...)
	ent.at = time.Now()
	ent.retryAt = time.Time{}
	if len(p.acctCatalogs) > 256 {
		for k, v := range p.acctCatalogs {
			if k != key && now.Sub(v.at) >= accountCatalogTTL {
				delete(p.acctCatalogs, k)
			}
		}
	}
	return append([]catalogModel(nil), ent.models...)
}

// modelForAccountCatalog 按当前服务账号目录的拼写返回模型：付费号 <id>-p 与免费号 <id> 自动互换。
func modelForAccountCatalog(requested string, models []catalogModel) (catalogModel, bool) {
	bare := strings.TrimSpace(requested)
	if idx := strings.LastIndex(bare, "/"); idx >= 0 {
		bare = bare[idx+1:]
	}
	other := bare + "-p"
	if strings.HasSuffix(bare, "-p") {
		other = strings.TrimSuffix(bare, "-p")
	}
	for _, m := range models {
		if m.Name == bare {
			return m, true
		}
	}
	for _, m := range models {
		if m.Name == other {
			return m, true
		}
	}
	return catalogModel{}, false
}

func (p *Provider) cachedCatalog() ([]catalogModel, int64) {
	p.catalogMu.RLock()
	defer p.catalogMu.RUnlock()
	return append([]catalogModel(nil), p.catalog...), p.catalogFetched
}

func (p *Provider) catalogIsLoading() bool {
	p.catalogMu.RLock()
	defer p.catalogMu.RUnlock()
	return p.catalogLoading
}

const catalogRotateSettingKey = "backend:xhx:catalog_rotate"

// catalogOrder 读取模型目录刷新账号的轮转顺序与游标。
func (p *Provider) catalogOrder(ctx context.Context) ([]string, int) {
	if p.db == nil || p.db.Read() == nil {
		return nil, 0
	}
	raw, _, err := p.db.GetSetting(ctx, catalogRotateSettingKey)
	if err != nil || strings.TrimSpace(raw) == "" {
		return nil, 0
	}
	var state struct {
		Order  []string `json:"order"`
		Cursor int      `json:"cursor"`
	}
	if json.Unmarshal([]byte(raw), &state) != nil {
		return nil, 0
	}
	if state.Cursor < 0 {
		state.Cursor = 0
	}
	return state.Order, state.Cursor
}

func (p *Provider) saveCatalogOrder(ctx context.Context, order []string, cursor int) {
	if p.db == nil || p.db.Write() == nil {
		return
	}
	raw, _ := json.Marshal(map[string]any{"order": order, "cursor": cursor})
	_ = p.db.SetSetting(ctx, catalogRotateSettingKey, string(raw))
}

// catalogAccount 返回本轮拉取目录轮到的账号：首次把可用账号随机排序一次并落库，
// 之后按顺序轮转，每成功刷新一次游标前进一位；冷却中的账号不参与，全部冷却时再退回。
func (p *Provider) catalogAccount(ctx context.Context) *Account {
	if p.store == nil {
		return nil
	}
	accounts, err := p.store.listAccounts(ctx)
	if err != nil {
		return nil
	}
	now := float64(time.Now().UnixNano()) / 1e9
	byID := map[string]Account{}
	usable := make([]Account, 0, len(accounts))
	collect := func(skipCooling bool) {
		for _, acc := range accounts {
			if (acc.Disabled && !p.quotaDisabled(acc.AccountID)) || strings.TrimSpace(acc.AccessToken) == "" {
				continue
			}
			if _, ok := byID[acc.AccountID]; ok {
				continue
			}
			if skipCooling {
				p.statsMu.Lock()
				st := p.stats[acc.AccountID]
				cooling := st != nil && st.cooling(now)
				p.statsMu.Unlock()
				if cooling {
					continue
				}
			}
			byID[acc.AccountID] = acc
			usable = append(usable, acc)
		}
	}
	collect(true)
	if len(usable) == 0 {
		collect(false)
	}
	if len(usable) == 0 {
		return nil
	}
	order, cursor := p.catalogOrder(ctx)
	kept := make([]string, 0, len(usable))
	for _, id := range order {
		if _, ok := byID[id]; ok && !slices.Contains(kept, id) {
			kept = append(kept, id)
		}
	}
	for _, acc := range usable {
		if !slices.Contains(kept, acc.AccountID) {
			kept = append(kept, acc.AccountID)
		}
	}
	if len(order) == 0 {
		rand.Shuffle(len(kept), func(i, j int) { kept[i], kept[j] = kept[j], kept[i] })
	}
	if len(kept) == 0 {
		return nil
	}
	cursor = cursor % len(kept)
	p.saveCatalogOrder(ctx, kept, cursor)
	acc := byID[kept[cursor]]
	return &acc
}

// advanceCatalog 游标前进一位，下一次刷新换下一个账号。
func (p *Provider) advanceCatalog(ctx context.Context) {
	order, cursor := p.catalogOrder(ctx)
	if len(order) == 0 {
		return
	}
	p.saveCatalogOrder(ctx, order, (cursor+1)%len(order))
}

func (p *Provider) catalogMaxAgeSeconds() int64 {
	hours := p.configSnapshot().CatalogRefreshHours
	if hours < 1 {
		hours = 24
	}
	return int64(hours * 3600)
}

// triggerCatalogRefresh 异步刷新模型目录，不阻塞管理页或网关请求。
func (p *Provider) triggerCatalogRefresh(force bool) {
	p.catalogMu.Lock()
	if p.catalogLoading {
		p.catalogMu.Unlock()
		return
	}
	if !force && len(p.catalog) > 0 && time.Now().Unix()-p.catalogFetched < p.catalogMaxAgeSeconds() {
		p.catalogMu.Unlock()
		return
	}
	p.catalogLoading = true
	p.catalogMu.Unlock()
	go func() {
		defer func() {
			p.catalogMu.Lock()
			p.catalogLoading = false
			p.catalogMu.Unlock()
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		acc := p.catalogAccount(ctx)
		if acc == nil {
			return
		}
		ctx = egress.WithAccount(ctx, providerID, acc.AccountID)
		items, err := p.api.modelCatalog(ctx, acc.AccessToken, orgCodeHeaderValue(acc.OfficeIdentity))
		if err != nil || len(items) == 0 {
			return
		}
		nowUnix := time.Now().Unix()
		p.catalogMu.Lock()
		p.catalog = items
		p.catalogFetched = nowUnix
		p.catalogMu.Unlock()
		if raw, err := json.Marshal(items); err == nil {
			_ = p.store.saveCatalog(ctx, raw, nowUnix)
		}
		p.advanceCatalog(ctx)
	}()
}

func (p *Provider) ensureCatalog(ctx context.Context, force bool) ([]catalogModel, error) {
	cached, fetched := p.cachedCatalog()
	if !force && len(cached) > 0 && time.Now().Unix()-fetched < p.catalogMaxAgeSeconds() {
		return cached, nil
	}
	acc := p.catalogAccount(ctx)
	if acc == nil {
		if len(cached) > 0 {
			return cached, nil
		}
		return nil, errors.New("没有可用账号，无法拉取模型目录")
	}
	ctx = egress.WithAccount(ctx, providerID, acc.AccountID)
	items, err := p.api.modelCatalog(ctx, acc.AccessToken, orgCodeHeaderValue(acc.OfficeIdentity))
	if err != nil {
		if len(cached) > 0 {
			return cached, nil
		}
		return nil, err
	}
	nowUnix := time.Now().Unix()
	p.catalogMu.Lock()
	p.catalog = items
	p.catalogFetched = nowUnix
	p.catalogMu.Unlock()
	if raw, err := json.Marshal(items); err == nil {
		_ = p.store.saveCatalog(ctx, raw, nowUnix)
	}
	p.advanceCatalog(ctx)
	return items, nil
}

func xhxNativeThinking(level string) string {
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "level_1", "level_2", "level_3", "level_4", "level_5", "off":
		return strings.ToLower(strings.TrimSpace(level))
	case "none", "disabled", "false":
		return "off"
	case "minimal", "low", "light":
		return "level_1"
	case "medium":
		return "level_3"
	case "high":
		return "level_4"
	case "xhigh", "max", "extra_high", "ultra":
		return "level_5"
	}
	return ""
}

func effectiveThinkingInCatalog(catalog []catalogModel, modelName, level string) string {
	if level == "" {
		return ""
	}
	if len(catalog) == 0 {
		return level
	}
	bare := strings.TrimSuffix(modelName, "-p")
	for _, item := range catalog {
		if item.Name != modelName && strings.TrimSuffix(item.Name, "-p") != bare {
			continue
		}
		if item.Thinking == nil {
			return ""
		}
		if !(item.Thinking.Supported && item.Thinking.Managed) {
			return ""
		}
		if level == "off" && !item.Thinking.CanDisable {
			return "level_1"
		}
		return level
	}
	return ""
}

func (p *Provider) effectiveThinking(modelName, level string) string {
	if level == "" {
		return ""
	}
	p.catalogMu.RLock()
	catalog := append([]catalogModel(nil), p.catalog...)
	p.catalogMu.RUnlock()
	return effectiveThinkingInCatalog(catalog, modelName, level)
}

// ---- 选号 / 释放 / 失败上报 ----

func (p *Provider) PickAccount(ctx context.Context, req *model.ChatRequest, policy model.PickPolicy) (*model.AccountRef, error) {
	_, ref, err := p.pickAccount(ctx, policy)
	return ref, err
}

func (p *Provider) ReleaseAccount(accountID string) {
	if accountID != "" {
		p.releaseAccount(accountID)
	}
}

func (p *Provider) ReportFailure(accountID string, err error) {
	if accountID == "" || err == nil {
		return
	}
	rule := classifyError(err)
	if !rule.Penalize {
		return
	}
	code := errorCodeOf(err)
	// 只保存上游原文（状态码、业务码与说明），不做中文归因改写，避免排障时看不到原始错误码。
	message := err.Error()
	exhausted := isXhxCreditsExhausted(code, err.Error())
	if exhausted {
		// 积分耗尽：余额快照压到 0、写 credit_exhausted 事件，按停用保存并记录冷却到期时间，与 Trae 一致。
		if p.db != nil {
			_ = credit.SetZero(context.Background(), p.db, credit.ProviderXhx, accountID)
		}
		p.updateBalance(accountID, 0, nil, nil)
		rule.Kind, rule.Seconds, rule.Penalize = "积分不足", p.creditExhaustedCooldownSeconds(), true
		if p.store != nil {
			p.store.addEvent(context.Background(), "credit", accountID, "exhausted", message)
		}
	}
	p.markFailure(accountID, rule.Kind, rule.Seconds, rule.Penalize, message)
	if p.store != nil {
		p.store.addEvent(context.Background(), "risk", accountID, code, message)
		if exhausted {
			// 积分耗尽按停用保存（带冷却到期时间）：到期自动恢复启用，也可在面板手动启用。
			_ = p.store.setDisabled(context.Background(), accountID, true)
			p.store.addEvent(context.Background(), "status", accountID, "disable", message)
		}
		if isXhxDisableKind(err, code) {
			// 禁用 / 过期类码不是冷却可恢复的：标记账号停用，避免反复选中。
			_ = p.store.setDisabled(context.Background(), accountID, true)
			p.clearPenalty(accountID)
			p.store.addEvent(context.Background(), "status", accountID, "disable", message)
		}
	}
}

// MarkSnapshotCreditExhausted 在积分快照可用余额归零或上游刷新余额为 0 时直接进入「积分不足」用尽停用，
// 与命中上游 1000007 的状态形态一致（停用 + 硬冷却 + 持久化冷却记录，照常签到/刷积分，到期自动恢复）。
func (p *Provider) MarkSnapshotCreditExhausted(ctx context.Context, accountID string) {
	if p == nil || p.store == nil || accountID == "" {
		return
	}
	cctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if p.quotaDisabled(accountID) {
		return
	}
	acc, err := p.store.getAccount(cctx, accountID)
	if err != nil || acc == nil || acc.Disabled {
		// 手动停用或未找到记录不覆盖。
		return
	}
	p.statsMu.Lock()
	authFailed := false
	if st := p.stats[accountID]; st != nil {
		authFailed = st.authFailed
	}
	p.statsMu.Unlock()
	if authFailed {
		return
	}
	if p.db != nil {
		_ = credit.SetZero(cctx, p.db, credit.ProviderXhx, accountID)
	}
	p.updateBalance(accountID, 0, nil, nil)
	seconds := p.creditExhaustedCooldownSeconds()
	reason := "积分快照余额归零"
	p.markFailure(accountID, "积分不足", seconds, true, reason)
	p.store.addEvent(cctx, "credit", accountID, "exhausted", reason)
	_ = p.store.setDisabled(cctx, accountID, true)
	p.store.addEvent(cctx, "status", accountID, "disable", reason)
}

// creditExhaustedCooldownSeconds 返回积分耗尽后的冷却秒数，取通用设置里的 Xhx 配置，未配置回退默认值。
func (p *Provider) creditExhaustedCooldownSeconds() int64 {
	p.mu.RLock()
	cfg := p.appCfg
	p.mu.RUnlock()
	return int64(cfg.CreditExhaustedCooldownFor(providerID))
}

// isXhxCreditsExhausted 判断错误是否表示账号积分耗尽：业务码 1000007 或文本命中积分不足/余额不足。
func isXhxCreditsExhausted(code, message string) bool {
	if strings.TrimSpace(code) == "1000007" {
		return true
	}
	text := strings.ToLower(message)
	for _, marker := range []string{
		"积分不足", "insufficient_points", "insufficient quota", "余额不足", "欠费", "quota exceeded", "insufficient credit",
	} {
		if strings.Contains(text, marker) {
			return true
		}
	}
	return false
}

// isXhxDisableKind 判断失败是否属于账号被禁用 / 锁定 / 套餐过期，需要直接停用而非冷却。
func isXhxDisableKind(err error, code string) bool {
	switch strings.TrimSpace(code) {
	case "200009", "200101", "200044", "200045", "200023":
		return true
	}
	return false
}

func errorCodeOf(err error) string {
	var ae *apiError
	if errors.As(err, &ae) && ae != nil && strings.TrimSpace(ae.Code) != "" {
		return ae.Code
	}
	// 网关传回的是 *model.APIError：同样取出业务码，避免事件与测试台里丢失归因。
	var mae *model.APIError
	if errors.As(err, &mae) && mae != nil && strings.TrimSpace(mae.Code) != "" {
		return mae.Code
	}
	return "-"
}

func humanSeconds(seconds int64) string {
	if seconds >= 3600 {
		return fmt.Sprintf("%.1f 小时", float64(seconds)/3600)
	}
	if seconds >= 60 {
		return fmt.Sprintf("%d 分钟", seconds/60)
	}
	return fmt.Sprintf("%d 秒", seconds)
}

// ---- OpenChat 由 relay.go 提供 ----

// ---- 账号生命周期 ----

func (p *Provider) buildAccountFromTokens(ctx context.Context, tokens tokenInfo, meta map[string]string, clientDeviceID string) (*Account, error) {
	profile, err := p.api.userInfo(ctx, tokens.AccessToken)
	if err != nil {
		return nil, err
	}
	acc := &Account{
		AccessToken: tokens.AccessToken, RefreshToken: tokens.RefreshToken,
		ExpiresAt: tokens.ExpiresAt, ImportedAt: time.Now().Format(time.RFC3339),
	}
	if tokenIsIAM(tokens.AccessToken) {
		acc.RefreshToken = ""
	}
	for k, v := range meta {
		switch k {
		case "office_identity":
			acc.OfficeIdentity = v
		case "office_org_name":
			acc.OfficeOrgName = v
		case "office_org_role":
			acc.OfficeOrgRole = v
		}
	}
	applyProfile(acc, profile)
	if acc.AccountID == "" {
		return nil, errors.New("user_info 没有返回 id")
	}
	if strings.HasPrefix(acc.AccountID, "pu-") {
		return nil, errors.New("uid 仍是 IAM 主体，user_info 未真正通过")
	}
	var dev *DeviceProfile
	if strings.TrimSpace(clientDeviceID) != "" {
		dev, _ = p.ensureAccountDeviceWithID(ctx, acc.AccountID, clientDeviceID)
	}
	if acc.DeviceNeedsBind {
		if dev == nil {
			dev, _ = p.ensureAccountDevice(ctx, acc.AccountID)
		}
		if dev != nil && p.waitDeviceBind(ctx) {
			if deviceID, err := p.api.bindDevice(ctx, acc.AccessToken, dev); err == nil {
				acc.ClientDeviceID = dev.ClientDeviceID
				acc.DeviceID = deviceID
				acc.DeviceBound = "bound"
				acc.DeviceBoundAt = time.Now().Format(time.RFC3339)
				acc.DeviceCheckedAt = acc.DeviceBoundAt
				acc.DeviceNeedsBind = false
			}
		}
	} else if dev != nil {
		acc.ClientDeviceID = dev.ClientDeviceID
	}
	return acc, nil
}

func applyProfile(acc *Account, profile map[string]any) {
	if acc == nil || profile == nil {
		return
	}
	if accountID := strings.TrimSpace(strValue(profile["id"])); accountID != "" {
		acc.AccountID = accountID
	}
	if name, ok := profile["name"].(string); ok {
		acc.Nickname = strings.TrimSpace(name)
	}
	if v := firstNonEmptyString(strValue(profile["office_identity"]), strValue(profile["officeIdentity"])); v != "" {
		acc.OfficeIdentity = v
	}
	if v := strValue(profile["phone"]); v != "" {
		acc.Phone = v
	}
	if v := firstNonEmptyString(strValue(profile["nation_code"]), strValue(profile["nationCode"])); v != "" {
		acc.NationCode = v
	}
	if v := firstNonEmptyString(strValue(profile["created_at"]), strValue(profile["createdAt"])); v != "" {
		acc.RegisterAt = v
	}
	if v := strings.TrimSpace(strValue(profile["uuid"])); v != "" {
		acc.RuntimeUUID = v
	}
	if dev, ok := profile["trusted_device"].(map[string]any); !ok {
		dev, _ = profile["trustedDevice"].(map[string]any)
		applyTrustedDevice(acc, dev)
		return
	} else {
		applyTrustedDevice(acc, dev)
	}
}

func applyTrustedDevice(acc *Account, dev map[string]any) {
	if acc == nil || dev == nil {
		return
	}
	if trusted, ok := dev["trusted"].(bool); ok {
		if trusted {
			acc.DeviceBound = "bound"
		} else {
			acc.DeviceBound = "unbound"
		}
		acc.DeviceCheckedAt = time.Now().Format(time.RFC3339)
	}
	for _, key := range []string{"needs_bind", "needsBind"} {
		if v, ok := dev[key].(bool); ok {
			acc.DeviceNeedsBind = v
			break
		}
	}
	if v := firstNonEmptyString(strValue(dev["session_id"]), strValue(dev["sessionId"])); v != "" {
		acc.DeviceSessionID = v
	}
	if v := strValue(dev["device_id"]); v != "" {
		acc.DeviceID = v
	}
}

func (p *Provider) commitAccount(ctx context.Context, acc *Account, method string) (*Account, error) {
	if acc == nil || acc.AccountID == "" {
		return nil, errors.New("account uid is required")
	}
	old, _ := p.store.getAccount(ctx, acc.AccountID)
	if old != nil {
		if acc.ImportedAt == "" {
			acc.ImportedAt = old.ImportedAt
		}
		if acc.ClientDeviceID == "" {
			acc.ClientDeviceID = old.ClientDeviceID
		}
		if acc.DeviceID == "" {
			acc.DeviceID = old.DeviceID
		}
		if acc.DeviceBound == "" {
			acc.DeviceBound = old.DeviceBound
		}
		if acc.DeviceBoundAt == "" {
			acc.DeviceBoundAt = old.DeviceBoundAt
		}
		if acc.DeviceCheckedAt == "" {
			acc.DeviceCheckedAt = old.DeviceCheckedAt
		}
		if acc.DeviceSessionID == "" {
			acc.DeviceSessionID = old.DeviceSessionID
		}
		acc.Disabled = acc.Disabled || old.Disabled
		acc.ModelDisabled = acc.ModelDisabled || old.ModelDisabled
		if acc.Phone == "" {
			acc.Phone = old.Phone
		}
		// 密码登录与带密码的导入都保留密码；重新导入没带密码时沿用旧密码。
		if method == "password" || method == "import" {
			if acc.Password == "" && old.Password != "" {
				acc.Password = old.Password
			}
		} else {
			acc.Password = ""
		}
		if acc.CreatedAt == 0 {
			acc.CreatedAt = old.CreatedAt
		}
		if acc.RuntimeUUID == "" {
			acc.RuntimeUUID = old.RuntimeUUID
		}
	}
	if acc.ClientDeviceID == "" {
		if dev, _ := p.ensureAccountDevice(ctx, acc.AccountID); dev != nil {
			acc.ClientDeviceID = dev.ClientDeviceID
		}
	}
	acc.LoginMethod = method
	if err := p.store.saveAccount(ctx, acc); err != nil {
		return nil, err
	}
	if old == nil {
		_ = credit.SetPendingReason(ctx, p.db, credit.ProviderXhx, acc.AccountID, "account_add")
		p.scheduleNewAccount(acc.AccountID)
	}
	return acc, nil
}

func xhxLoginMethodLabel(method string) string {
	switch method {
	case "password":
		return "密码登录"
	case "sms":
		return "短信登录"
	case "wechat":
		return "微信扫码"
	case "import":
		return "导入账号"
	}
	return firstNonEmptyString(method, "未知")
}

// recordAccountEvent 在登录/导入成功后写一条账号事件（新号记导入，已有号记重新导入）。
func (p *Provider) recordAccountEvent(ctx context.Context, accountID, method string) {
	code, action := "import", "导入账号成功"
	if old, _ := p.store.getAccount(ctx, accountID); old != nil {
		code, action = "reimport", "重新导入账号"
	}
	p.store.addEvent(ctx, "account", accountID, code, action+"（"+xhxLoginMethodLabel(method)+"）")
}

// loginDeviceID 为登录请求选择 client_device_id：已有账号复用其设备档案，新账号随机生成。
func (p *Provider) loginDeviceID(ctx context.Context, phone, accountID string) string {
	if strings.TrimSpace(accountID) == "" && strings.TrimSpace(phone) != "" {
		if accounts, err := p.store.listAccounts(ctx); err == nil {
			for _, acc := range accounts {
				if strings.TrimSpace(acc.Phone) == strings.TrimSpace(phone) {
					accountID = acc.AccountID
					break
				}
			}
		}
	}
	if strings.TrimSpace(accountID) != "" {
		if dev, err := p.ensureAccountDevice(ctx, accountID); err == nil && dev != nil && strings.TrimSpace(dev.ClientDeviceID) != "" {
			return dev.ClientDeviceID
		}
	}
	return newUUID()
}

func (p *Provider) loginPassword(ctx context.Context, phone, password, nation string, remember bool) (*Account, error) {
	deviceID := p.loginDeviceID(ctx, phone, "")
	tokens, err := p.api.loginPassword(ctx, nation, phone, password)
	if err != nil {
		return nil, err
	}
	acc, err := p.buildAccountFromTokens(ctx, tokens, nil, deviceID)
	if err != nil {
		return nil, err
	}
	acc.Phone = strings.TrimSpace(phone)
	acc.NationCode = normalizeNation(nation)
	if remember {
		acc.Password = password
	}
	saved, err := p.commitAccount(ctx, acc, "password")
	if err != nil {
		return nil, err
	}
	p.recordAccountEvent(ctx, saved.AccountID, "password")
	return saved, nil
}

func (p *Provider) sendSMS(ctx context.Context, phone, captcha, nation string) (map[string]any, error) {
	result, err := p.api.sendSMS(ctx, nation, phone, captcha)
	if err != nil {
		return nil, err
	}
	ok := result["captcha_result"] == true && result["sms_result"] == true
	return map[string]any{"ok": ok, "result": result}, nil
}

func (p *Provider) loginSMS(ctx context.Context, phone, code, nation, inviter, utm string, attribution map[string]any) (*Account, error) {
	deviceID := p.loginDeviceID(ctx, phone, "")
	tokens, err := p.api.loginSMS(ctx, nation, phone, code, inviter, utm, attribution)
	if err != nil {
		return nil, err
	}
	acc, err := p.buildAccountFromTokens(ctx, tokens, nil, deviceID)
	if err != nil {
		return nil, err
	}
	acc.Phone = strings.TrimSpace(phone)
	acc.NationCode = normalizeNation(nation)
	saved, err := p.commitAccount(ctx, acc, "sms")
	if err != nil {
		return nil, err
	}
	p.recordAccountEvent(ctx, saved.AccountID, "sms")
	return saved, nil
}

func (p *Provider) createLoginQR(ctx context.Context) (map[string]any, error) {
	data, err := p.api.createLoginQR(ctx)
	if err != nil {
		return nil, err
	}
	code := firstNonEmptyString(strValue(data["qrcode_code"]), strValue(data["code"]))
	return map[string]any{
		"status": "pending", "code": code, "url": strValue(data["url"]),
		"scan_path":     strValue(data["scan_path"]),
		"expires_in":    int64FromAnyDefault(data["expires_in"], 300),
		"poll_interval": floatFromAnyDefault(data["poll_interval"], 2),
	}, nil
}

func int64FromAnyDefault(v any, def int64) int64 {
	if n := intFromAny(v); n > 0 {
		return n
	}
	return def
}

func floatFromAnyDefault(v any, def float64) float64 {
	if n := floatFromAny(v); n > 0 {
		return n
	}
	return def
}

func (p *Provider) pollLoginQR(ctx context.Context, code, poolID string) (map[string]any, error) {
	deviceID := newUUID()
	data, err := p.api.pollLoginQR(ctx, code)
	if err != nil {
		var ae *apiError
		if errors.As(err, &ae) && strings.TrimSpace(ae.Code) == "AUTH_QRCODE_EXPIRED" {
			return map[string]any{"status": "expired"}, nil
		}
		return nil, err
	}
	status := firstNonEmptyString(strValue(data["status"]), "")
	if status == "" && strValue(data["access_token"]) != "" {
		status = "success"
	}
	if status == "" {
		status = "pending"
	}
	if status != "success" {
		out := map[string]any{"status": status}
		for _, key := range []string{"expires_in", "poll_interval", "expired_at"} {
			if data[key] != nil {
				out[key] = data[key]
			}
		}
		return out, nil
	}
	token := strings.TrimSpace(strValue(data["access_token"]))
	if token == "" {
		return nil, errors.New("扫码成功但上游没有返回票据")
	}
	acc, err := p.buildAccountFromTokens(ctx, tokenInfo{AccessToken: token, RefreshToken: strValue(data["refresh_token"]), ExpiresAt: expiresAtMillis(token)}, nil, deviceID)
	if err != nil {
		return nil, err
	}
	acc, err = p.commitAccount(ctx, acc, "wechat")
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(poolID) != "" {
		if err := p.store.setPoolID(ctx, acc.AccountID, strings.TrimSpace(poolID)); err != nil {
			return nil, err
		}
		acc.PoolID = strings.TrimSpace(poolID)
	}
	p.recordAccountEvent(ctx, acc.AccountID, "wechat")
	return map[string]any{"status": "success", "account": p.accountView(acc)}, nil
}

func (p *Provider) cancelLoginQR(ctx context.Context, code string) error {
	return p.api.cancelLoginQR(ctx, code)
}

func (p *Provider) importAccount(ctx context.Context, payload string) (*Account, error) {
	text := strings.TrimSpace(payload)
	if text == "" {
		return nil, errors.New("payload 不能为空")
	}
	var tokens tokenInfo
	deviceID := ""
	meta := map[string]string{}
	hints := map[string]string{}
	if strings.HasPrefix(text, "{") {
		var data map[string]any
		if err := json.Unmarshal([]byte(text), &data); err != nil || data == nil {
			return nil, errors.New("payload 不是合法 JSON")
		}
		nested, _ := data["account"].(map[string]any)
		pick := func(keys ...string) string {
			for _, key := range keys {
				if v := strings.TrimSpace(strValue(data[key])); v != "" {
					return v
				}
				if nested != nil {
					if v := strings.TrimSpace(strValue(nested[key])); v != "" {
						return v
					}
				}
			}
			return ""
		}
		access := pick("access_token", "token", "auth_token", "at", "xhx_token")
		if access == "" {
			return nil, errors.New("没有识别出 access_token")
		}
		tokens = tokenInfo{AccessToken: access, RefreshToken: pick("refresh_token", "rt"), ExpiresAt: expiresAtMillis(access)}
		for _, k := range []string{"office_identity", "office_org_name", "office_org_role"} {
			meta[k] = pick(k)
		}
		hints["phone"] = pick("phone", "login_account")
		hints["password"] = pick("password")
		hints["nickname"] = pick("nickname")
		hints["device_id"] = pick("device_id")
		hints["session_id"] = pick("session_id")
		hints["uuid"] = pick("uuid")
	} else if strings.Contains(text, "code=") && (strings.HasPrefix(text, "http") || strings.HasPrefix(text, "office-raccoon://")) {
		code, err := extractCodeFromCallback(text)
		if err != nil {
			return nil, err
		}
		var loginErr error
		deviceID = newUUID()
		tokens, meta, loginErr = p.api.loginWithAuthorizationCode(ctx, code)
		if loginErr != nil {
			return nil, loginErr
		}
	} else {
		tokens = tokenInfo{AccessToken: text, ExpiresAt: expiresAtMillis(text)}
	}
	acc, err := p.buildAccountFromTokens(ctx, tokens, meta, deviceID)
	if err != nil {
		return nil, err
	}
	// 上游 user_info 可能返回脱敏手机号，导入 JSON 的明文手机号优先用于密码重登。
	if phone := hints["phone"]; phone != "" && (acc.Phone == "" || strings.Contains(acc.Phone, "*")) {
		acc.Phone = phone
	}
	if acc.Password == "" {
		acc.Password = hints["password"]
	}
	if acc.Nickname == "" {
		acc.Nickname = hints["nickname"]
	}
	if acc.DeviceID == "" {
		acc.DeviceID = hints["device_id"]
	}
	if acc.DeviceSessionID == "" {
		acc.DeviceSessionID = hints["session_id"]
	}
	if acc.RuntimeUUID == "" {
		acc.RuntimeUUID = hints["uuid"]
	}
	saved, err := p.commitAccount(ctx, acc, "import")
	if err != nil {
		return nil, err
	}
	p.recordAccountEvent(ctx, saved.AccountID, "import")
	return saved, nil
}

func extractCodeFromCallback(raw string) (string, error) {
	query := ""
	if idx := strings.Index(raw, "?"); idx >= 0 {
		query = raw[idx+1:]
	}
	if query == "" {
		return "", errors.New("回调链接里没有 code")
	}
	values, err := url.ParseQuery(query)
	if err != nil {
		return "", errors.New("回调链接参数格式错误")
	}
	codes, ok := values["code"]
	if !ok || len(codes) == 0 {
		return "", errors.New("回调链接里没有 code")
	}
	if len(codes) > 1 {
		return "", errors.New("回调链接里 code 重复")
	}
	code := strings.TrimSpace(codes[0])
	if code == "" {
		return "", errors.New("回调链接里 code 为空")
	}
	if len(code) > 8192 {
		return "", errors.New("回调链接里 code 过长")
	}
	return code, nil
}

// ---- 续期 / 设备 / 奖励 / 积分 ----

func (p *Provider) renewAccount(ctx context.Context, accountID string, allowRelogin bool) (*Account, error) {
	acc, err := p.renewAccountInner(ctx, accountID, allowRelogin)
	if err == nil {
		p.store.addEvent(ctx, "token", accountID, "ok", "令牌续期成功")
	}
	return acc, err
}

func xhxConversationKey(key string) string {
	return "xhx:" + strings.TrimSpace(key)
}

func (p *Provider) conversationAffinityTTL() int64 {
	p.mu.RLock()
	cfg := p.appCfg
	p.mu.RUnlock()
	if cfg != nil && cfg.ConversationAffinityTTL > 0 {
		return int64(cfg.ConversationAffinityTTL)
	}
	return config.SecondsPerDay
}

func (p *Provider) bindConversationAccount(ctx context.Context, conversationKey, accountID string) {
	if p == nil || p.store == nil {
		return
	}
	conversationKey = strings.TrimSpace(conversationKey)
	if conversationKey == "" || accountID == "" {
		return
	}
	ttl := p.conversationAffinityTTL()
	purgeBefore := int64(0)
	if ttl > 0 {
		purgeBefore = time.Now().Unix() - ttl
	}
	_ = p.store.bindConversation(ctx, xhxConversationKey(conversationKey), accountID, purgeBefore)
}

func tokenExpired(acc *Account) bool {
	return acc != nil && acc.ExpiresAt > 0 && float64(acc.ExpiresAt)/1000 <= float64(time.Now().Unix())
}

// disableUnrenewableAccount 停用过期且无法续期的账号（不删除账号记录）。
func (p *Provider) disableUnrenewableAccount(ctx context.Context, accountID, reason string) bool {
	if p == nil || p.store == nil || accountID == "" {
		return false
	}
	if acc, _ := p.store.getAccount(ctx, accountID); acc != nil && acc.Disabled {
		return true
	}
	if err := p.store.setDisabled(ctx, accountID, true); err != nil {
		return false
	}
	p.clearPenalty(accountID)
	p.store.addEvent(ctx, "status", accountID, "disable", reason)
	return true
}

func (p *Provider) renewAccountInner(ctx context.Context, accountID string, allowRelogin bool) (*Account, error) {
	ctx = egress.WithAccount(ctx, providerID, accountID)
	acc, err := p.store.getAccount(ctx, accountID)
	if err != nil || acc == nil {
		return nil, errors.New("没有账号 " + accountID)
	}
	lock := p.renewLock(accountID)
	lock.Lock()
	defer lock.Unlock()
	fresh, err := p.store.getAccount(ctx, accountID)
	if err != nil || fresh == nil {
		return nil, errors.New("没有账号 " + accountID)
	}
	if fresh.CanRefresh() {
		tokens, err := p.api.refreshAccount(ctx, fresh.AccessToken, fresh.RefreshToken)
		if err != nil {
			// 单次 refresh 401/鉴权拒绝不直接永停账号：交给上层做短时冷却/换号，续期成功或重登后自动恢复。
			return nil, err
		}
		fresh.AccessToken = tokens.AccessToken
		if tokenIsIAM(tokens.AccessToken) {
			fresh.RefreshToken = ""
		} else if tokens.RefreshToken != "" {
			fresh.RefreshToken = tokens.RefreshToken
		}
		fresh.ExpiresAt = tokens.ExpiresAt
		if err := p.store.saveAccount(ctx, fresh); err != nil {
			return nil, err
		}
		// 积分耗尽停用的账号续期成功后保留停用冷却记录，等手动启用或到期自动恢复。
		if !fresh.Disabled || !p.quotaDisabled(accountID) {
			p.clearPenalty(accountID)
		}
		return fresh, nil
	}
	// IAM 票没有 refresh 通道，手动/批量续期（allowRelogin）时允许用保存的密码重登。
	if allowRelogin && fresh.CanRelogin() {
		deviceID := p.loginDeviceID(ctx, fresh.Phone, fresh.AccountID)
		tokens, err := p.api.loginPassword(ctx, fresh.NationCode, fresh.Phone, fresh.Password)
		if err != nil {
			return nil, err
		}
		reborn, err := p.buildAccountFromTokens(ctx, tokens, map[string]string{
			"office_identity": fresh.OfficeIdentity, "office_org_name": fresh.OfficeOrgName, "office_org_role": fresh.OfficeOrgRole,
		}, deviceID)
		if err != nil {
			return nil, err
		}
		if reborn.AccountID != fresh.AccountID {
			return nil, fmt.Errorf("重登返回账号 %s，与本地 %s 不一致", reborn.AccountID, fresh.AccountID)
		}
		reborn.ImportedAt = fresh.ImportedAt
		reborn.ClientDeviceID = fresh.ClientDeviceID
		reborn.DeviceBound = fresh.DeviceBound
		reborn.DeviceBoundAt = fresh.DeviceBoundAt
		reborn.Phone = fresh.Phone
		reborn.NationCode = fresh.NationCode
		reborn.Password = fresh.Password
		reborn.Disabled = fresh.Disabled
		reborn.ModelDisabled = fresh.ModelDisabled
		reborn.ReloginAt = time.Now().Format(time.RFC3339)
		method := "password"
		if fresh.LoginMethod == "import" {
			method = "import"
		}
		saved, err := p.commitAccount(ctx, reborn, method)
		if err != nil {
			return nil, err
		}
		if !fresh.Disabled || !p.quotaDisabled(accountID) {
			p.clearPenalty(accountID)
		}
		return saved, nil
	}
	if fresh.IsIAM() {
		if tokenExpired(fresh) {
			p.disableUnrenewableAccount(ctx, accountID, "IAM 票已过期且无法续期，已自动停用")
			return nil, errors.New("IAM 票已过期且无法续期，账号已停用")
		}
		if fresh.CanRelogin() {
			return nil, errors.New("IAM 票没有 refresh 通道；自动续期不会拿密码重登，请手动重新登录")
		}
		return nil, errors.New("IAM 票没有续期通道，且本地没有保存密码")
	}
	if tokenExpired(fresh) {
		p.disableUnrenewableAccount(ctx, accountID, "登录票据已过期且无法续期，已自动停用")
		return nil, errors.New("没有 refresh_token，票据已过期，账号已停用")
	}
	return nil, errors.New("没有 refresh_token，只能重新登录")
}

// recheckIAMAccount 对 IAM 账号用 user_info 探针确认登录态；探针失败只表示本次不可用，不直接永停账号。
func (p *Provider) recheckIAMAccount(ctx context.Context, acc *Account) bool {
	if acc == nil || !acc.IsIAM() || strings.TrimSpace(acc.AccessToken) == "" {
		return false
	}
	if _, err := p.api.userInfo(ctx, acc.AccessToken); err != nil {
		return false
	}
	return true
}

func (p *Provider) renewIfDue(ctx context.Context, accountID string, force bool) *Account {
	acc, err := p.store.getAccount(ctx, accountID)
	if err != nil || acc == nil {
		return nil
	}
	if !force && (acc.ExpiresAt == 0 || !expiresWithin(acc.ExpiresAt, p.configSnapshot().RefreshDays)) {
		return nil
	}
	if !acc.CanRefresh() {
		if tokenExpired(acc) {
			p.disableUnrenewableAccount(ctx, accountID, "登录票据已过期且无法续期，已自动停用")
		}
		return nil
	}
	fresh, err := p.renewAccount(ctx, accountID, false)
	if err != nil {
		return nil
	}
	return fresh
}

func expiresWithin(expiresAtMs int64, days float64) bool {
	if expiresAtMs == 0 {
		return false
	}
	return float64(expiresAtMs) <= float64(time.Now().Unix())*1000+days*config.SecondsPerDay*1000
}

func (p *Provider) ensureTokenBeforeUse(ctx context.Context, acc *Account) *Account {
	if acc == nil || acc.ExpiresAt == 0 || !p.configSnapshot().AutoRenew {
		return acc
	}
	if float64(acc.ExpiresAt)/1000-float64(time.Now().Unix()) > 300 {
		return acc
	}
	if fresh := p.renewIfDue(ctx, acc.AccountID, true); fresh != nil {
		return fresh
	}
	if !acc.CanRefresh() && tokenExpired(acc) {
		acc.Disabled = true
	}
	return acc
}

// waitDeviceBind 按设置的账号间隔与随机抖动等待后再绑定设备。
func (p *Provider) waitDeviceBind(ctx context.Context) bool {
	cfg := p.configSnapshot()
	return checkinslot.WaitStagger(ctx, xhxNonNeg(cfg.AccountStaggerSeconds), xhxNonNeg(cfg.AccountJitterSeconds))
}

func (p *Provider) bindAccount(ctx context.Context, accountID, deviceName string) (map[string]any, error) {
	ctx = egress.WithAccount(ctx, providerID, accountID)
	acc, err := p.store.getAccount(ctx, accountID)
	if err != nil || acc == nil {
		return nil, errors.New("没有账号 " + accountID)
	}
	dev, err := p.store.ensureDevice(ctx, accountID)
	if err != nil || dev == nil {
		return nil, errors.New("设备档案不可用")
	}
	if strings.TrimSpace(deviceName) != "" {
		dev.DeviceName = strings.TrimSpace(deviceName)
	}
	if !p.waitDeviceBind(ctx) {
		return nil, ctx.Err()
	}
	deviceID, err := p.api.bindDevice(ctx, acc.AccessToken, dev)
	if err != nil {
		// 旧登录会话未携带客户端设备头时会与设备绑定不匹配：密码账号可自动重登修复。
		var ae *apiError
		if errors.As(err, &ae) && strings.Contains(ae.Details, "device_session_mismatch") && acc.CanRelogin() {
			if tokens, lerr := p.api.loginPassword(ctx, acc.NationCode, acc.Phone, acc.Password); lerr == nil {
				acc.AccessToken = tokens.AccessToken
				acc.RefreshToken = tokens.RefreshToken
				if tokenIsIAM(acc.AccessToken) {
					acc.RefreshToken = ""
				}
				acc.ExpiresAt = tokens.ExpiresAt
				deviceID, err = p.api.bindDevice(ctx, acc.AccessToken, dev)
			}
		}
	}
	if err != nil {
		var ae *apiError
		if errors.As(err, &ae) && strings.Contains(ae.Details, "device_session_mismatch") {
			return nil, errors.New("设备会话与登录会话不一致，请重新登录该账号后再绑定设备")
		}
		return nil, err
	}
	acc.ClientDeviceID = dev.ClientDeviceID
	acc.DeviceID = deviceID
	acc.DeviceBound = "bound"
	acc.DeviceBoundAt = time.Now().Format(time.RFC3339)
	acc.DeviceCheckedAt = acc.DeviceBoundAt
	acc.DeviceNeedsBind = false
	if profile, perr := p.api.userInfo(ctx, acc.AccessToken); perr == nil {
		applyTrustedDevice(acc, trustedDeviceMap(profile))
	}
	if err := p.store.saveAccount(ctx, acc); err != nil {
		return nil, err
	}
	p.store.addEvent(ctx, "device", accountID, "", "设备绑定成功")
	return map[string]any{
		"ok": true, "uid": accountID, "device_id": deviceID, "device_bound": acc.DeviceBound,
		"trusted": map[string]any{"state": acc.DeviceBound, "device_id": acc.DeviceID, "session_id": acc.DeviceSessionID},
		"account": p.accountView(acc),
	}, nil
}

func trustedDeviceMap(profile map[string]any) map[string]any {
	if dev, ok := profile["trusted_device"].(map[string]any); ok {
		return dev
	}
	if dev, ok := profile["trustedDevice"].(map[string]any); ok {
		return dev
	}
	return nil
}

func (p *Provider) claimGrants(ctx context.Context, accountID string, mobile bool) (map[string]any, error) {
	ctx = egress.WithAccount(ctx, providerID, accountID)
	acc, err := p.store.getAccount(ctx, accountID)
	if err != nil || acc == nil {
		return nil, errors.New("没有账号 " + accountID)
	}
	grants, err := p.api.claimGrants(ctx, acc.AccessToken, mobile, orgCodeForAccount(acc))
	if err != nil {
		return nil, err
	}
	if len(grants) > 0 {
		_, _ = p.refreshPointsFor(ctx, acc)
	}
	return grants, nil
}

func (p *Provider) rewardStates(ctx context.Context, accountID string) (map[string]string, bool, error) {
	ctx = egress.WithAccount(ctx, providerID, accountID)
	acc, err := p.store.getAccount(ctx, accountID)
	if err != nil || acc == nil {
		return nil, false, errors.New("没有账号 " + accountID)
	}
	tasks, err := p.api.taskStates(ctx, acc.AccessToken, orgCodeForAccount(acc))
	if err != nil {
		return nil, false, err
	}
	return tasks, true, nil
}

func (p *Provider) claimMissingRewards(ctx context.Context, accountID string, mobile bool) (map[string]any, error) {
	ctx = egress.WithAccount(ctx, providerID, accountID)
	acc, err := p.store.getAccount(ctx, accountID)
	if err != nil || acc == nil {
		return nil, errors.New("没有账号 " + accountID)
	}
	out := map[string]any{"tasks": map[string]string{}, "missing": []string{}, "skipped": []string{}, "grants": map[string]any{}}
	org := orgCodeForAccount(acc)
	tasks, taskErr := p.api.taskStates(ctx, acc.AccessToken, org)
	if tasks != nil {
		out["tasks"] = tasks
	}
	if taskErr != nil {
		out["task_error"] = taskErr.Error()
	}
	missing := []string{}
	skipped := []string{}
	grants := map[string]any{}
	desktopTasks := []string{"register_pack", "desktop_login"}
	needDesktop := taskErr != nil
	if !needDesktop {
		for _, key := range desktopTasks {
			if tasks[key] != "completed" {
				needDesktop = true
			}
		}
	}
	if needDesktop {
		if taskErr != nil {
			missing = append(missing, desktopTasks...)
		} else {
			for _, key := range desktopTasks {
				if tasks[key] != "completed" {
					missing = append(missing, key)
				}
			}
		}
		if g, gerr := p.api.claimGrants(ctx, acc.AccessToken, false, org); gerr != nil {
			out["error"] = gerr.Error()
		} else {
			for k, v := range g {
				grants[k] = v
			}
		}
	} else {
		skipped = append(skipped, desktopTasks...)
	}
	if mobile {
		if taskErr != nil || tasks["mobile_login"] != "completed" {
			missing = append(missing, "mobile_login")
			if g, gerr := p.api.claimGrants(ctx, acc.AccessToken, true, org); gerr != nil {
				out["error"] = gerr.Error()
			} else {
				for k, v := range g {
					grants[k] = v
				}
			}
		} else {
			skipped = append(skipped, "mobile_login")
		}
	}
	out["missing"] = missing
	out["skipped"] = skipped
	out["grants"] = grants
	if taskErr == nil {
		grantedAny := false
		for _, key := range []string{"desktop", "mobile"} {
			if m, ok := grants[key].(map[string]any); ok {
				if v, _ := m["granted"].(bool); v {
					grantedAny = true
				}
			}
		}
		mobileDone := !mobile || tasks["mobile_login"] == "completed"
		if !grantedAny && mobileDone && tasks["register_pack"] != "completed" && tasks["desktop_login"] == "completed" {
			out["note"] = "新人注册礼包由上游注册时自动发放，无法手动补领；当前账号未到账或不符合发放条件"
		}
	}
	if len(grants) > 0 {
		_, _ = p.refreshPointsFor(ctx, acc)
	}
	return out, nil
}

func (p *Provider) claimDaily(ctx context.Context, accountID, captcha string) (map[string]any, error) {
	ctx = egress.WithAccount(ctx, providerID, accountID)
	acc, err := p.store.getAccount(ctx, accountID)
	if err != nil || acc == nil {
		return nil, errors.New("没有账号 " + accountID)
	}
	result, err := p.api.claimDaily(ctx, acc.AccessToken, captcha, orgCodeForAccount(acc))
	if err != nil {
		text := err.Error()
		switch {
		case strings.Contains(text, "已经领取") || strings.Contains(text, "已领取"):
			p.markCheckinDone(ctx, accountID)
			p.store.addEvent(ctx, "checkin", accountID, "already", "今日积分已领取")
		case strings.Contains(text, "限流") || strings.Contains(text, "速率超限") || strings.Contains(text, "too many"):
			p.store.addEvent(ctx, "checkin", accountID, "rate_limited", text)
		default:
			p.store.addEvent(ctx, "checkin", accountID, "failed", text)
		}
		return nil, err
	}
	message := "领取今日积分成功"
	for _, key := range []string{"granted_points", "points"} {
		if n := intFromAny(result[key]); n > 0 {
			message = fmt.Sprintf("领取今日积分成功，到账 %d 积分", n)
			break
		}
	}
	p.markCheckinDone(ctx, accountID)
	p.store.addEvent(ctx, "checkin", accountID, "ok", message)
	_ = credit.SetPendingReason(ctx, p.db, credit.ProviderXhx, accountID, "checkin")
	_, _ = p.refreshPointsFor(ctx, acc)
	return result, nil
}

func (p *Provider) refreshPointsFor(ctx context.Context, acc *Account) (map[string]any, error) {
	if acc != nil {
		ctx = egress.WithAccount(ctx, providerID, acc.AccountID)
	}
	prev, _ := p.store.loadPoints(ctx, acc.AccountID)
	if prev == nil {
		prev = map[string]any{}
	}
	snap := map[string]any{"uid": acc.AccountID, "last_attempt_at": float64(time.Now().Unix())}
	for k, v := range prev {
		if strings.HasPrefix(k, "balance") || k == "grant" || k == "bills" || k == "bills_fetched_at" || k == "source" || k == "updated_at" {
			snap[k] = v
		}
	}
	org := orgCodeForAccount(acc)
	balance, err := p.api.balance(ctx, acc.AccessToken, org)
	if err != nil {
		snap["last_error"] = err.Error()
		if snap["updated_at"] == nil {
			snap["updated_at"] = time.Now().Format(time.RFC3339)
		}
		_ = p.store.savePoints(ctx, acc.AccountID, snap)
		return snap, err
	}
	snap["balance"] = balance
	now := float64(time.Now().Unix())
	snap["balance_fetched_at"] = now
	snap["balance_fetched_date"] = time.Now().Format("2006-01-02")
	snap["balance_fetched_at_unix"] = int64(now)
	snap["last_error"] = ""
	income, ierr := p.api.bills(ctx, acc.AccessToken, "income", 100, org)
	all, aerr := p.api.bills(ctx, acc.AccessToken, "all", 100, org)
	if ierr != nil || aerr != nil {
		snap["source"] = "estimate"
		if ierr != nil {
			snap["last_error"] = ierr.Error()
		} else {
			snap["last_error"] = aerr.Error()
		}
	} else {
		snap["grant"] = grantReportFromBills(income)
		snap["bills"] = mergeBills(prev["bills"], all, 1000)
		snap["bills_fetched_at"] = now
		snap["source"] = "upstream"
		snap["last_error"] = ""
	}
	snap["updated_at"] = time.Now().Format(time.RFC3339)
	snap["updated_at_unix"] = time.Now().Unix()
	if err := p.store.savePoints(ctx, acc.AccountID, snap); err != nil {
		return snap, err
	}
	if bills := xhxSnapshotBills(snap["bills"]); len(bills) > 0 {
		p.reconcileUsageBills(ctx, acc.AccountID, bills)
	}
	available := int64(intFromAny(balance["available_points"]))
	balancePresent := balance["available_points"] != nil
	if !balancePresent {
		available = int64(intFromAny(balance["available"]))
		balancePresent = balance["available"] != nil
	}
	var expiring *int64
	var expireAt *float64
	if bills, ok := snap["bills"].([]map[string]any); ok {
		e, ea := expiringSummary(bills)
		expiring, expireAt = &e, &ea
	} else if rawBills, ok := snap["bills"].([]any); ok {
		bills2 := make([]map[string]any, 0, len(rawBills))
		for _, b := range rawBills {
			if m, ok := b.(map[string]any); ok {
				bills2 = append(bills2, m)
			}
		}
		e, ea := expiringSummary(bills2)
		expiring, expireAt = &e, &ea
	}
	p.updateBalance(acc.AccountID, available, expiring, expireAt)
	if balancePresent {
		_, _ = credit.Sync(ctx, p.db, credit.ProviderXhx, acc.AccountID, float64(available), "")
		if available <= 0 {
			p.MarkSnapshotCreditExhausted(ctx, acc.AccountID)
		}
	}
	return snap, nil
}

func mergeBills(existing any, fetched []map[string]any, limit int) []map[string]any {
	merged := map[string]map[string]any{}
	order := []string{}
	insert := func(item map[string]any, overwrite bool) {
		if item == nil {
			return
		}
		id := strValue(item["bill_id"])
		if id == "" {
			id = "~" + strValue(item["created_at"]) + "|" + fmt.Sprint(item["points"]) + "|" + strValue(item["biz_type"])
		}
		if _, ok := merged[id]; ok {
			if overwrite {
				merged[id] = item
			}
			return
		}
		order = append(order, id)
		merged[id] = item
	}
	toMaps := func(raw any) []map[string]any {
		out := []map[string]any{}
		switch list := raw.(type) {
		case []map[string]any:
			out = append(out, list...)
		case []any:
			for _, item := range list {
				if m, ok := item.(map[string]any); ok {
					out = append(out, m)
				}
			}
		}
		return out
	}
	for _, item := range fetched {
		insert(item, true)
	}
	for _, item := range toMaps(existing) {
		insert(item, false)
	}
	out := make([]map[string]any, 0, len(order))
	for _, id := range order {
		out = append(out, merged[id])
	}
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}

func grantReportFromBills(items []map[string]any) map[string]any {
	today := time.Now().In(time.FixedZone("CST", 8*3600)).Format("2006-01-02")
	todayPoints := 0
	lastDay := ""
	rewardPoints := 0
	desktopRewardPoints := 0
	dailyEntries := 0
	for _, item := range items {
		bizType := strValue(item["biz_type"])
		day := dayOf(item["created_at"])
		if bizType == "daily_grant" {
			dailyEntries++
			if day > lastDay {
				lastDay = day
			}
			if day == today {
				todayPoints += int(intFromAny(item["points"]))
			}
		}
		if bizType == "reward_grant" {
			rewardPoints += int(intFromAny(item["points"]))
			if strings.Contains(strValue(item["event_name"]), "桌面端登录奖励") {
				desktopRewardPoints += int(intFromAny(item["points"]))
			}
		}
	}
	return map[string]any{
		"today_granted": todayPoints, "today_points": todayPoints,
		"last_daily_grant": lastDay, "daily_entries": dailyEntries,
		"reward_points": rewardPoints, "income_items": len(items), "desktop_login_reward": desktopRewardPoints,
	}
}

func dayOf(value any) string {
	s := strValue(value)
	if len(s) < 10 {
		return ""
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t.In(time.FixedZone("CST", 8*3600)).Format("2006-01-02")
	}
	return s[:10]
}

type pointLot struct {
	name      string
	expireAt  float64
	remaining float64
}

// expiringPacks 按 FIFO 从账单还原每个积分包的剩余额度和过期时间。
// 上游积分发放带 expire_at，消费按先到期先扣，因此可按时间顺序逐笔冲减。
func expiringPacks(bills []map[string]any, now time.Time, windowDays int) []map[string]any {
	sorted := append([]map[string]any(nil), bills...)
	sort.SliceStable(sorted, func(i, j int) bool {
		return billTimestamp(sorted[i]) < billTimestamp(sorted[j])
	})
	lots := make([]*pointLot, 0, 16)
	for _, item := range sorted {
		points := intFromAny(item["points"])
		if points > 0 {
			lots = append(lots, &pointLot{
				name:      firstNonEmptyString(strValue(item["event_name"]), strValue(item["biz_type"]), "积分"),
				expireAt:  timestampFromAny(item["expire_at"]),
				remaining: float64(points),
			})
			continue
		}
		if points >= 0 {
			continue
		}
		need := float64(-points)
		for need > 0 {
			var target *pointLot
			for _, lot := range lots {
				if lot.remaining <= 0 {
					continue
				}
				if target == nil || lotExpireRank(lot) < lotExpireRank(target) {
					target = lot
				}
			}
			if target == nil {
				break
			}
			use := need
			if target.remaining < use {
				use = target.remaining
			}
			target.remaining -= use
			need -= use
		}
	}
	nowUnix := now.Unix()
	windowEnd := float64(nowUnix) + float64(windowDays*config.SecondsPerDay)
	packs := make([]*pointLot, 0)
	for _, lot := range lots {
		if lot.remaining <= 0 || lot.expireAt <= float64(nowUnix) || lot.expireAt > windowEnd {
			continue
		}
		packs = append(packs, lot)
	}
	sort.SliceStable(packs, func(i, j int) bool { return packs[i].expireAt < packs[j].expireAt })
	out := make([]map[string]any, 0, len(packs))
	for _, pack := range packs {
		out = append(out, map[string]any{
			"name":      pack.name,
			"remaining": int64(pack.remaining + 0.5),
			"expire_at": int64(pack.expireAt),
		})
	}
	return out
}

func billTimestamp(item map[string]any) float64 {
	for _, key := range []string{"created_at", "grant_at", "created_at_ms"} {
		if ts := timestampFromAny(item[key]); ts > 0 {
			return ts
		}
	}
	return 0
}

func lotExpireRank(lot *pointLot) float64 {
	if lot == nil || lot.expireAt <= 0 {
		return 1 << 60
	}
	return lot.expireAt
}

func expiringSummary(bills []map[string]any) (int64, float64) {
	packs := expiringPacks(bills, time.Now(), 7)
	sum := int64(0)
	soonest := 0.0
	for _, pack := range packs {
		sum += asInt64Value(pack["remaining"])
		if exp := timestampFromAny(pack["expire_at"]); exp > 0 && (soonest == 0 || exp < soonest) {
			soonest = exp
		}
	}
	return sum, soonest
}

func timestampFromAny(v any) float64 {
	switch n := v.(type) {
	case float64:
		if n > 1e12 {
			return n / 1000
		}
		return n
	case int64:
		if n > 1e12 {
			return float64(n) / 1000
		}
		return float64(n)
	case string:
		if t, err := time.Parse(time.RFC3339, n); err == nil {
			return float64(t.Unix())
		}
		if n != "" {
			var f float64
			fmt.Sscanf(n, "%f", &f)
			if f > 1e12 {
				return f / 1000
			}
			return f
		}
	}
	return 0
}

func (p *Provider) refreshPoints(ctx context.Context, accountID string) ([]map[string]any, error) {
	return p.refreshPointsScope(ctx, accountID, "")
}

func (p *Provider) testAccount(ctx context.Context, accountID, modelName string) map[string]any {
	ctx = egress.WithAccount(ctx, providerID, accountID)
	acc, err := p.store.getAccount(ctx, accountID)
	if err != nil || acc == nil {
		return map[string]any{"ok": false, "uid": accountID, "error": "没有账号 " + accountID}
	}
	if strings.TrimSpace(modelName) == "" {
		catalog, _ := p.cachedCatalog()
		for _, item := range catalog {
			if item.Visible && strings.TrimSpace(item.Name) != "" {
				modelName = item.Name
				break
			}
		}
	}
	modelName = strings.TrimSpace(modelName)
	// 管理接口的模型 ID 带 xhx- 前缀，发给上游前去掉，兼容裸 ID。
	modelName = strings.TrimPrefix(modelName, providerID+"/")
	modelName = strings.TrimPrefix(modelName, providerID+"-")
	if modelName == "" {
		return map[string]any{"ok": false, "uid": accountID, "error": "请先选择模型"}
	}
	started := time.Now()
	body := map[string]any{
		"model":      modelName,
		"messages":   []map[string]any{{"role": "user", "content": "ping"}},
		"max_tokens": 8,
	}
	sessionID, turnID, title := sessionMeta([]map[string]any{{"role": "user", "content": "ping"}})
	// 测试请求同样按账号派生稳定 session、每请求派生 turn，与正式对话保持一致。
	sessionID = xhxSessionIDFor(acc.AccountID, "xhx-test:"+acc.AccountID)
	turnID = xhxTurnIDFor(acc.AccountID, "xhx-test:"+newUUID())
	payload, err := p.api.chat(ctx, acc.AccessToken, body, sessionID, turnID, title, orgCodeForAccount(acc), firstNonEmptyString(systemOSVersion(), virtualDeviceOSVersion(acc.AccountID)))
	if err != nil {
		rule := classifyError(err)
		if rule.Penalize && rule.Kind == "受限" {
			p.markFailure(accountID, rule.Kind, rule.Seconds, true, err.Error())
		}
		return map[string]any{"ok": false, "uid": accountID, "model": modelName, "status": errorStatusOf(err), "code": errorCodeOf(err), "error": err.Error(), "latency_ms": time.Since(started).Milliseconds()}
	}
	reply := ""
	if choices, ok := payload["choices"].([]any); ok && len(choices) > 0 {
		if choice, ok := choices[0].(map[string]any); ok {
			if msg, ok := choice["message"].(map[string]any); ok {
				reply = truncateString(strValue(msg["content"]), 120)
			}
		}
	}
	return map[string]any{"ok": true, "uid": accountID, "model": modelName, "reply": reply, "latency_ms": time.Since(started).Milliseconds(), "usage": payload["usage"]}
}

func errorStatusOf(err error) int {
	var ae *apiError
	if errors.As(err, &ae) {
		return ae.Status
	}
	return 0
}

// ---- 管理视图 / 事件 ----

func (p *Provider) overviewData(r *http.Request) map[string]any {
	ctx := r.Context()
	cfg := p.configSnapshot()
	accounts, counts := p.snapshotAccounts(ctx)
	snapshots, _ := credit.Snapshots(ctx, p.db, credit.ProviderXhx)
	totalPoints := int64(0)
	for _, item := range accounts {
		accountID := asStringValue(item["uid"])
		if snap, ok := snapshots[accountID]; ok {
			v := int64(snap.Available)
			if v > 0 {
				totalPoints += v
			}
			continue
		}
		totalPoints += asInt64Value(item["points"])
	}
	p.catalogMu.RLock()
	modelCount := len(p.catalog)
	modelNames := make([]string, 0, len(p.catalog))
	for _, item := range p.catalog {
		if item.Name != "" {
			modelNames = append(modelNames, item.Name)
		}
	}
	p.catalogMu.RUnlock()
	return map[string]any{
		"ok": true, "provider": p.id, "display_name": p.displayName, "configured": strings.TrimSpace(cfg.Origin) != "",
		"origin":        cfg.Origin,
		"account_count": counts["total"], "ready_accounts": counts["ready"],
		"cooling_accounts": counts["cooling"], "disabled_accounts": counts["disabled"],
		"total_points": totalPoints, "model_count": modelCount, "inflight": p.totalInflight(),
		"settings": cfg, "capabilities": p.Capabilities(),
		"config": map[string]any{
			"base_url": cfg.Origin, "api_key": "", "api_key_set": false,
			"model_prefix": "", "models": modelNames,
		},
	}
}

func (p *Provider) reasoningMappingEnabled() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.appCfg != nil && p.appCfg.ReasoningMapping
}

func (p *Provider) modelsData(r *http.Request, refresh bool) map[string]any {
	catalog, fetched := p.cachedCatalog()
	if refresh || len(catalog) == 0 || time.Now().Unix()-fetched >= p.catalogMaxAgeSeconds() {
		p.triggerCatalogRefresh(refresh)
	}
	models := make([]map[string]any, 0, len(catalog))
	for _, item := range catalog {
		if !item.Visible {
			continue
		}
		thinking := map[string]any{"managed": false, "supported": false, "can_disable": false, "default_level": "", "levels": []string{}, "labels": map[string]string{}}
		reasoningLevels := []string{}
		defaultReasoning := ""
		if item.Thinking != nil {
			thinking = map[string]any{
				"managed": item.Thinking.Managed, "supported": item.Thinking.Supported,
				"can_disable": item.Thinking.CanDisable, "default_level": item.Thinking.DefaultLevel,
				"levels": item.Thinking.Levels, "labels": item.Thinking.Labels,
			}
			rawLevels := append([]string(nil), item.Thinking.Levels...)
			rawDefault := strings.TrimSpace(item.Thinking.DefaultLevel)
			mappingEnabled := p.reasoningMappingEnabled()
			reasoningLevels = reasoningmap.MapLevels(providerID, rawLevels, mappingEnabled)
			defaultReasoning = reasoningmap.MapDefault(providerID, rawDefault, mappingEnabled)
		}
		displayName := firstNonEmptyString(strings.TrimSpace(item.DisplayName), item.Name)
		modelID := item.Name
		if !strings.HasPrefix(modelID, providerID+"-") {
			modelID = providerID + "-" + modelID
		}
		models = append(models, map[string]any{
			"id": modelID, "raw_id": item.Name, "name": displayName, "provider": providerID, "series": providerID,
			"channels": []string{}, "account_count": 0, "provider_models": []string{},
			"visible": item.Visible, "description": item.Description,
			"category": item.Category, "default": item.Default,
			"is_default":     item.Default,
			"context_window": item.ContextWindow, "max_context": item.ContextWindow,
			"max_output": item.MaxTokens, "prompt_max_tokens": xhxPromptMaxTokens(item.ContextWindow, item.MaxTokens),
			"max_tokens": item.MaxTokens, "multiplier": item.Multiplier, "usage_cost": xhxUsageCost(item),
			"points_multiplier": item.PointsMultiplier, "billing_multiplier": item.BillingMultiplier,
			"billing_effective_multiplier": item.BillingEffectiveMultiplier, "billing_status": item.BillingStatus,
			"billing_discounts": item.BillingDiscounts, "upgrade_pricing": item.UpgradePricing, "free_pricing": item.FreePricing,
			"thinking": thinking, "tags": item.Tags, "vision": item.Vision,
			"reasoning_levels": reasoningLevels, "default_reasoning_level": defaultReasoning,
			"multimodal": item.Vision, "tools_supported": true, "max_mode": xhxMaxMode(item.ContextWindow),
		})
	}
	return map[string]any{
		"ok": true, "fetched_at": p.catalogFetchedAt(),
		"loading": p.catalogIsLoading(), "models": models,
	}
}

func (p *Provider) catalogFetchedAt() int64 {
	p.catalogMu.RLock()
	defer p.catalogMu.RUnlock()
	return p.catalogFetched
}

// ---- 后台任务 ----

// ensureRuntimeUUID 读取账号 user_info 里的 uuid（首次缺失时补拉一次并落库），用于运行时心跳。
func (p *Provider) ensureRuntimeUUID(ctx context.Context, acc *Account) string {
	if acc == nil {
		return ""
	}
	if v := strings.TrimSpace(acc.RuntimeUUID); v != "" {
		return v
	}
	profile, err := p.api.userInfo(ctx, acc.AccessToken)
	if err != nil || profile == nil {
		return ""
	}
	v := strings.TrimSpace(strValue(profile["uuid"]))
	if v == "" {
		return ""
	}
	acc.RuntimeUUID = v
	_ = p.store.saveAccount(ctx, acc)
	return v
}

func (p *Provider) scheduleNewAccount(accountID string) {
	go func() {
		select {
		case <-time.After(time.Duration(1000+rand.Intn(4000)) * time.Millisecond):
		case <-p.stopCh:
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		// 只领一次桌面登录奖励；不再模拟 app-android 头自动领 mobile_login 新人奖励。
		_, _ = p.claimMissingRewards(ctx, accountID, false)
		// 新增账号抖动后确保刷新一次积分并写入统一快照（即使奖励为空也建立基线）。
		if acc, err := p.store.getAccount(ctx, accountID); err == nil && acc != nil {
			_, _ = p.refreshPointsFor(ctx, acc)
		}
	}()
}

func (p *Provider) startBackground() {
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		p.reconcileAllSnapshots()
		ticker := time.NewTicker(60 * time.Second)
		defer ticker.Stop()
		lastPointsDay := ""
		lastCatalogDay := ""
		var lastHeartbeat time.Time
		var lastRuntimeHeartbeat time.Time
		for {
			select {
			case <-p.stopCh:
				return
			case <-ticker.C:
				p.runBackgroundTick(&lastPointsDay, &lastCatalogDay, &lastHeartbeat, &lastRuntimeHeartbeat)
			}
		}
	}()
	p.wg.Add(1)
	go p.billingSettleLoop()
}

func (p *Provider) runBackgroundTick(lastPointsDay, lastCatalogDay *string, lastHeartbeat, lastRuntimeHeartbeat *time.Time) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cfg := p.configSnapshot()
	accounts, err := p.store.listAccounts(ctx)
	if err != nil {
		return
	}
	now := time.Now()
	// 积分耗尽停用的冷却到期后自动恢复启用。
	p.recoverExpiredQuotaDisabled(ctx, accounts, now)
	local := now.In(time.FixedZone("CST", 8*3600))
	today := local.Format("2006-01-02")
	heartbeatInterval := time.Duration(cfg.HeartbeatInterval * float64(time.Second))
	if heartbeatInterval < 30*time.Second {
		heartbeatInterval = 60 * time.Second
	}
	heartbeatDue := lastHeartbeat == nil || lastHeartbeat.IsZero() || now.Sub(*lastHeartbeat) >= heartbeatInterval
	if cfg.DeviceHeartbeat && heartbeatDue {
		if lastHeartbeat != nil {
			*lastHeartbeat = now
		}
		for _, acc := range accounts {
			if (acc.Disabled && !p.quotaDisabled(acc.AccountID)) || acc.ClientDeviceID == "" {
				continue
			}
			if dev, _ := p.store.loadDevice(ctx, acc.AccountID); dev != nil {
				if herr := p.api.heartbeat(ctx, acc.AccessToken, dev); herr != nil && isDeviceBindRequired(herr) {
					_, _ = p.bindAccount(ctx, acc.AccountID, "")
				}
			}
		}
		// 运行时心跳：独立开关，按同一心跳间隔发送；失败不影响主流程。
		runtimeDue := lastRuntimeHeartbeat == nil || lastRuntimeHeartbeat.IsZero() || now.Sub(*lastRuntimeHeartbeat) >= heartbeatInterval
		if cfg.RuntimeHeartbeat && runtimeDue {
			if lastRuntimeHeartbeat != nil {
				*lastRuntimeHeartbeat = now
			}
			for i := range accounts {
				acc := accounts[i]
				if acc.Disabled && !p.quotaDisabled(acc.AccountID) {
					continue
				}
				dev, _ := p.store.loadDevice(ctx, acc.AccountID)
				if dev == nil {
					continue
				}
				runtimeUUID := p.ensureRuntimeUUID(ctx, &acc)
				if runtimeUUID == "" {
					continue
				}
				hbCtx, hbCancel := context.WithTimeout(ctx, 6*time.Second)
				_ = p.api.runtimeHeartbeat(hbCtx, acc.AccessToken, orgCodeForAccount(&acc), dev, runtimeUUID)
				hbCancel()
			}
		}
	}
	// 自动续期与自动积分快照按设置时刻（含按日随机延迟）触发，与顶部手动按钮共用同一套轮次。
	if cfg.AutoRenew && p.dueSlots(local, "renew", cfg.TokenRefreshTimes, cfg.ScheduleJitterMinutes) {
		p.startRenewDuePass("", false)
	}
	if p.dueSlots(local, "points", cfg.CreditRefreshTimes, cfg.ScheduleJitterMinutes) {
		p.startPointsPass("")
	}
	// 每天到点用一个账号（轮流使用）强制刷新一次模型目录；留空关闭。
	if cfg.CatalogRefreshTime != "" && cfg.CatalogRefreshTime == local.Format("15:04") && *lastCatalogDay != today {
		*lastCatalogDay = today
		p.triggerCatalogRefresh(true)
	}
	p.settleRecentBills(ctx)
	p.estimateStaleXhxRows(ctx)
	p.maybeRunAutoCheckin(ctx)
}

func (p *Provider) Close() {
	p.stopOnce.Do(func() {
		close(p.stopCh)
		p.wg.Wait()
	})
}

// ---- 小工具：会话 ID / URL / 试运行 ----

func sessionMeta(messages []map[string]any) (sessionID, turnID, title string) {
	first := ""
	for _, msg := range messages {
		if strValue(msg["role"]) != "user" {
			continue
		}
		switch content := msg["content"].(type) {
		case string:
			first = content
		case []map[string]any:
			parts := []string{}
			for _, block := range content {
				if kind := strValue(block["type"]); kind == "text" || kind == "input_text" {
					if t := strValue(block["text"]); t != "" {
						parts = append(parts, t)
					}
				}
			}
			first = strings.Join(parts, " ")
		}
		break
	}
	title = truncateString(strings.Join(strings.Fields(first), " "), 100)
	// 官方桌面端每个会话使用独立 UUIDv7，不再用「模型+首条消息」派生，避免同首句碰撞或换模型变 session。
	sessionID = newUUIDv7()
	turnID = newUUID()
	return sessionID, turnID, title
}

func newUUIDv7() string {
	if id, err := uuid.NewV7(); err == nil {
		return id.String()
	}
	return newUUID()
}

func uuidV5WithNamespace(namespace, name string) string {
	h := sha1.New()
	ns, _ := hex.DecodeString(strings.ReplaceAll(namespace, "-", ""))
	_, _ = h.Write(ns)
	_, _ = h.Write([]byte(name))
	sum := h.Sum(nil)[:16]
	sum[6] = (sum[6] & 0x0f) | 0x50
	sum[8] = (sum[8] & 0x3f) | 0x80
	hexStr := hex.EncodeToString(sum)
	return hexStr[0:8] + "-" + hexStr[8:12] + "-" + hexStr[12:16] + "-" + hexStr[16:20] + "-" + hexStr[20:32]
}
