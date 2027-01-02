package trae

import (
	"bytes"
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/backends/trae/upstream"
	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/model"
	"github.com/many-mouth/many-mouth/internal/core/provider"
	"github.com/many-mouth/many-mouth/internal/core/store"
)

func TestProviderBasics(t *testing.T) {
	var _ provider.Provider = New(&config.Config{}, nil)
	p := New(&config.Config{}, nil)
	if p.ID() != "trae" {
		t.Fatalf("ID = %q, want trae", p.ID())
	}
	if p.DisplayName() == "" {
		t.Fatal("DisplayName is empty")
	}
	caps := p.Capabilities()
	if !caps.AccountPool || !caps.Catalog {
		t.Fatalf("unexpected capabilities: %+v", caps)
	}
}

func TestProviderModelsEmptyWithoutDB(t *testing.T) {
	p := New(&config.Config{}, nil)
	models, err := p.Models(context.Background())
	if err != nil {
		t.Fatalf("Models error: %v", err)
	}
	if len(models) != 0 {
		t.Fatalf("expected no models without snapshot, got %d", len(models))
	}
}

func TestCheckinAccountSkipsUnusableAccounts(t *testing.T) {
	db := newTestDB(t)
	cfg := &config.Config{MasterKey: make([]byte, 32)}
	p := NewProvider(cfg, db)
	now := time.Now().Unix()
	for _, item := range []struct{ id, status string }{
		{"acc-off", account.StatusDisabled},
		{"acc-relogin", account.StatusRelogin},
		{"acc-invalid", account.StatusInvalid},
	} {
		if _, err := db.Write().Exec(
			"INSERT INTO accounts(id,user_id,label,status,concurrency_limit,model_requests_enabled,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?)",
			item.id, "u-"+item.id, item.id, item.status, 1, 1, now, now); err != nil {
			t.Fatal(err)
		}
		res, err := p.CheckinAccount(context.Background(), item.id)
		if err != nil {
			t.Fatalf("%s: %v", item.id, err)
		}
		if !res.Skipped || res.OK || res.Claimed || res.Message == "" || res.AccountLabel != item.id {
			t.Fatalf("%s result = %+v, want skipped", item.id, res)
		}
	}
}

func TestProviderPickAccountWithoutDB(t *testing.T) {
	p := New(&config.Config{}, nil)
	_, err := p.PickAccount(context.Background(), &model.ChatRequest{Model: "ide-test"}, model.PickPolicy{})
	if err == nil {
		t.Fatal("expected error when database unavailable")
	}
	var apiErr *model.APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("error should be *model.APIError, got %T", err)
	}
	if apiErr.Status != 500 {
		t.Fatalf("status = %d, want 500", apiErr.Status)
	}
	// 释放与上报失败在没有占用/账号时也不应 panic。
	p.ReleaseAccount("missing")
	p.ReportFailure("missing", model.NewAPIError(429, "rate_limit", "too many"))
}

func newTestDB(t *testing.T) *store.DB {
	t.Helper()
	db, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func newTestProvider(t *testing.T, cfg *config.Config, db *store.DB) *Provider {
	t.Helper()
	if cfg == nil {
		cfg = &config.Config{}
	}
	if len(cfg.MasterKey) == 0 {
		cfg.MasterKey = bytes.Repeat([]byte{1}, 32)
	}
	p := NewProvider(cfg, db)
	t.Cleanup(p.Close)
	return p
}

func addTestAccount(t *testing.T, p *Provider, userID string, tokenExpiresAt int64) *account.AccountRecord {
	t.Helper()
	rec, _, err := p.accounts.AddManual(context.Background(), account.ManualAccount{
		UserID: userID, Token: "tok-" + userID, RefreshToken: "ref-" + userID,
		TokenExpiresAt: tokenExpiresAt, RefreshExpiresAt: tokenExpiresAt + 86400,
	})
	if err != nil {
		t.Fatalf("add account: %v", err)
	}
	return rec
}

func TestClassifyNativeErrorAuthCodes(t *testing.T) {
	for _, code := range []string{"1001", "1002", "20403"} {
		if got := classifyNativeError(code, ""); got != 401 {
			t.Fatalf("classifyNativeError(%q) = %d, want 401", code, got)
		}
	}
}

func TestEstimateCreditsForUsesEmpiricalUnitPriceWithoutInferLoop(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	if err := db.SetSetting(ctx, "billing:estimate_coef", `{"a":1000,"b":10,"c":2000}`); err != nil {
		t.Fatalf("set coef: %v", err)
	}
	// 真实积分账单（积分来自上游扣费，缓存列是反推值 cached_inferred=2）：
	// 1000 prompt 花 2 积分（单价 0.002/token）。
	if _, err := db.Write().ExecContext(ctx,
		"INSERT INTO usage_events(request_id, account_id, model, prompt_tokens, cached_tokens, credits, billing_ok, billing_type, cached_inferred, created_at) "+
			"VALUES('r1','acct-1','m1',1000,900,2.0,1,'bill',2,?)", time.Now().Unix()); err != nil {
		t.Fatalf("insert bill: %v", err)
	}
	cached, credits := estimateCreditsFor(db, "acct-1", 1000, "m1", 500, 0)
	// 积分必须按实付单价算成 2.0（若走缓存公式会被反推缓存率带偏）。
	if math.Abs(credits-2.0) > 1e-9 {
		t.Fatalf("credits = %v, want 2.0 from empirical unit price", credits)
	}
	// 高精度未截断反推（cached_inferred=2）可进缓存率先验（900/1000），但积分仍只看实付单价 2.0。
	if cached != 900 {
		t.Fatalf("cached = %d, want 900 (clean high-precision inferred allowed in prior)", cached)
	}
	// standard 精度反推（cached_inferred=1）不进先验；干净非反推账单（cached_inferred=0）进先验。
	if _, err := db.Write().ExecContext(ctx,
		"INSERT INTO usage_events(request_id, account_id, model, prompt_tokens, cached_tokens, credits, billing_ok, billing_type, cached_inferred, created_at) "+
			"VALUES('r_low','acct-1','m-other',10000,10000,50.0,1,'bill',1,?)", time.Now().Unix()); err != nil {
		t.Fatalf("insert standard inferred bill: %v", err)
	}
	if _, err := db.Write().ExecContext(ctx,
		"INSERT INTO usage_events(request_id, account_id, model, prompt_tokens, cached_tokens, credits, billing_ok, billing_type, cached_inferred, created_at) "+
			"VALUES('r2','acct-1','m1',1000,200,3.0,1,'bill',0,?)", time.Now().Unix()); err != nil {
		t.Fatalf("insert clean bill: %v", err)
	}
	cached, credits = estimateCreditsFor(db, "acct-1", 1000, "m1", 500, 0)
	// 先验只统计 0 和 2：(900+200)/(1000+1000)=0.55 → 550；m1 积分仍只按 m1 实付单价 (2+3)/(1000+1000)=0.0025。
	if cached != 550 || math.Abs(credits-2.5) > 1e-9 {
		t.Fatalf("estimate with clean prior = %d/%v, want 550/2.5", cached, credits)
	}
	// 调用方显式传入上游缓存 token 时优先使用。
	cached, _ = estimateCreditsFor(db, "acct-1", 1000, "m1", 500, 300)
	if cached != 300 {
		t.Fatalf("explicit cached = %d, want 300", cached)
	}
}

func TestEstimateCreditsForNormalizesNativeModelKey(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	// 目录价与经验实付单价同时存在时优先经验实付单价（不受 ide-/solo-/__max/:1m 前后缀影响匹配模型）。
	payload := `{"groups":{"ide":{"models":[{"config_name":"deepseek-v4.1-flash-1214","usage_cost":2.0}]}}}`
	if _, err := db.Write().ExecContext(ctx,
		"INSERT INTO model_catalog_snapshot(scope, payload, fetched_at, account_id) VALUES('ide',?,?,?)",
		payload, time.Now().Unix(), "acct-1"); err != nil {
		t.Fatalf("insert catalog: %v", err)
	}
	if _, err := db.Write().ExecContext(ctx,
		"INSERT INTO usage_events(request_id, account_id, model, prompt_tokens, cached_tokens, credits, billing_ok, billing_type, created_at) "+
			"VALUES('r1','acct-1','deepseek-v4.1-flash-1214',1000,0,5.0,1,'bill',?)", time.Now().Unix()); err != nil {
		t.Fatalf("insert bill: %v", err)
	}
	for _, modelName := range []string{
		"ide-deepseek-v4.1-flash-1214__max",
		"solo-deepseek-v4.1-flash-1214:1m",
		"  IDE-DEEPSEEK-V4.1-FLASH-1214__MAX  ",
	} {
		cached, credits := estimateCreditsFor(db, "acct-1", 1000, modelName, 500, 0)
		if cached != 0 || math.Abs(credits-5.0) > 1e-9 {
			t.Fatalf("estimate(%q) = %d/%v, want 0/5.0 from empirical unit price", modelName, cached, credits)
		}
	}
}

func TestApplyConfigHotUpdates(t *testing.T) {
	db := newTestDB(t)
	cfg := &config.Config{ModelCatalogTTL: 86400, DefaultConcurrency: 3, TokenRefreshEnabled: true}
	p := newTestProvider(t, cfg, db)
	ctx := context.Background()
	p.catalogCache.Put(ctx, upstream.IDEScope, map[string]any{
		"groups": map[string]any{}, "fetched_at": time.Now().Unix() - 1000,
	}, "acct")
	if !p.catalogCache.Fresh(upstream.IDEScope) {
		t.Fatal("initial catalog ttl should be fresh")
	}
	next := &config.Config{
		DefaultConcurrency: 7, AccountCooldown: 300, MinAccountCredits: 12,
		TokenRefreshEnabled: false, RefreshWindow: 120, RefreshInterval: 60,
		ModelCatalogTTL: 500, IDEVersion: "3.5.0", IDEVersionCode: "20270101",
		BillingScanSeconds: 2, BillingWindowSeconds: 10,
	}
	p.ApplyConfig(next)
	if p.cfg.DefaultConcurrency != 7 || p.cfg.IDEVersionCode != "20270101" {
		t.Fatalf("cfg not updated: %+v", p.cfg)
	}
	if p.endpoints.IDEVersion != "3.5.0" || p.endpoints.IDEVersionCode != "20270101" {
		t.Fatalf("endpoints not updated: %+v", p.endpoints)
	}
	if p.accounts.DefaultConcurrency() != 7 {
		t.Fatalf("store default concurrency = %d", p.accounts.DefaultConcurrency())
	}
	if p.refresher.Enabled() {
		t.Fatal("refresher should be disabled after ApplyConfig")
	}
	if p.catalogCache.Fresh(upstream.IDEScope) {
		t.Fatal("catalog ttl should be updated to 500s")
	}
	if p.maintenance.Config != p.cfg || p.checkin.Config != p.cfg || p.media.Config != p.cfg {
		t.Fatal("component configs should share updated config")
	}
}

func TestNativeBillingIdleTTLWiredFromHistoryTTL(t *testing.T) {
	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{NativeHistoryTTL: 3600}, db)
	if got := p.billing.IdleTTL(); got != time.Hour {
		t.Fatalf("NewProvider idleTTL = %v, want 1h from NativeHistoryTTL", got)
	}
	p.ApplyConfig(&config.Config{NativeHistoryTTL: 7200})
	if got := p.billing.IdleTTL(); got != 2*time.Hour {
		t.Fatalf("ApplyConfig idleTTL = %v, want 2h from NativeHistoryTTL", got)
	}
	p.ApplyConfig(&config.Config{})
	if got := p.billing.IdleTTL(); got < 24*time.Hour {
		t.Fatalf("default idleTTL = %v, want safe default not shorter than session TTL", got)
	}
}

func TestProviderInflightAndDisabledReason(t *testing.T) {
	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{}, db)
	ctx := context.Background()
	rec := addTestAccount(t, p, "user-1", time.Now().Unix()+3600)
	picked, err := p.PickAccount(ctx, &model.ChatRequest{Model: "ide-m"}, model.PickPolicy{})
	if err != nil {
		t.Fatalf("pick: %v", err)
	}
	if got := p.Inflight(picked.ID); got != 1 {
		t.Fatalf("inflight = %d, want 1", got)
	}
	p.ReleaseAccount(picked.ID)
	if got := p.Inflight(picked.ID); got != 0 {
		t.Fatalf("inflight after release = %d, want 0", got)
	}
	if err := p.SetAccountDisabled(ctx, rec.ID, true); err != nil {
		t.Fatalf("disable: %v", err)
	}
	latest, err := p.GetAccount(ctx, rec.ID)
	if err != nil || latest == nil {
		t.Fatalf("get account: %v", err)
	}
	if latest.Status != account.StatusDisabled || latest.StatusReason != "disabled by admin" {
		t.Fatalf("disabled status = %q/%q", latest.Status, latest.StatusReason)
	}
}

func TestMaintenanceEmptyOnlyMeansZeroAccounts(t *testing.T) {
	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{TokenRefreshEnabled: false}, db)
	ctx := context.Background()
	addTestAccount(t, p, "user-1", time.Now().Unix()+3600)
	all := p.RunMaintenance(ctx, "token", nil)
	if all["total"] != 1 {
		t.Fatalf("nil only total = %v, want 1", all["total"])
	}
	none := p.RunMaintenance(ctx, "token", []string{})
	if none["total"] != 0 {
		t.Fatalf("empty only total = %v, want 0", none["total"])
	}
}

func TestCatalogVersionMatchesChangesWithConfig(t *testing.T) {
	db := newTestDB(t)
	cfg := &config.Config{IDEVersionCode: "20261216"}
	p := newTestProvider(t, cfg, db)
	ctx := context.Background()
	p.catalogCache.Put(ctx, upstream.IDEScope, map[string]any{
		"groups":     map[string]any{"ide": map[string]any{"models": []any{}}},
		"fetched_at": time.Now().Unix(), "version_codes": p.catalogVersionCodes(),
	}, "acct")
	if !p.catalogVersionMatches(upstream.IDEScope) {
		t.Fatal("fresh snapshot should match current version codes")
	}
	next := *cfg
	next.IDEVersionCode = "20270101"
	p.ApplyConfig(&next)
	if p.catalogVersionMatches(upstream.IDEScope) {
		t.Fatal("version code change should invalidate snapshot match")
	}
}

func TestPromptTokenLimitFromEntry(t *testing.T) {
	resolved := &upstream.ResolvedModel{Entry: map[string]any{"max_context": 2000, "max_output": 500}}
	if got := promptTokenLimit(resolved.Entry); got != 1500 {
		t.Fatalf("promptTokenLimit = %d, want 1500", got)
	}
}

func TestComputeNativeHistoryLimitMeasuredRatioNoExtraShare(t *testing.T) {
	resolved := &upstream.ResolvedModel{Entry: map[string]any{"max_context": 10000, "max_output": 2000}}
	// promptTokenLimit=8000，cfgRatio=0.5 -> tokenBudget=4000。
	// 先记住 2.0 字符/token 的实测比例，预算应为 4000*2.0=8000，而不是按估算比例（封顶 3.0）算出的 12000。
	upstream.RememberTextHistoryRatio("conv-ratio", 8000, 4000)
	if got := computeNativeHistoryLimitForSize(20000, 20000, resolved, 0.5, 0, "conv-ratio"); got != 8000 {
		t.Fatalf("measured ratio 2.0 budget = %d, want 8000", got)
	}
	// 实测比例高于估算封顶 3.0 时直接按实测值换算，不再叠加额外份额。
	upstream.RememberTextHistoryRatio("conv-ratio", 14000, 4000)
	if got := computeNativeHistoryLimitForSize(20000, 20000, resolved, 0.5, 0, "conv-ratio"); got != 14000 {
		t.Fatalf("measured ratio 3.5 budget = %d, want 14000", got)
	}
}

func TestPruneExpiredNativeSessions(t *testing.T) {
	db := newTestDB(t)
	p := newTestProvider(t, &config.Config{NativeHistoryTTL: 3600}, db)
	ctx := context.Background()
	oldSess := &upstream.NativeSession{
		ConversationKey: "prune-conv", ConversationID: "conv-old", AccountID: "acct-1",
		Protocol: "v5", ContextID: "ctx-old", UserMessageID: "m-old",
		HistoryIDs: []string{"h1"}, Histories: []map[string]any{{"history_id": "h1"}},
	}
	freshSess := &upstream.NativeSession{
		ConversationKey: "prune-conv", ConversationID: "conv-fresh", AccountID: "acct-1",
		Protocol: "v5", ContextID: "ctx-fresh", UserMessageID: "m-fresh",
		HistoryIDs: []string{"h2"}, Histories: []map[string]any{{"history_id": "h2"}},
	}
	if err := p.nativeSessions.Save(ctx, oldSess); err != nil {
		t.Fatalf("save old: %v", err)
	}
	if err := p.nativeSessions.Save(ctx, freshSess); err != nil {
		t.Fatalf("save fresh: %v", err)
	}
	if _, err := db.Write().ExecContext(ctx, "UPDATE native_sessions SET updated_at = ? WHERE conversation_key = ? AND conversation_id = ?", time.Now().Unix()-7200, "prune-conv", "conv-old"); err != nil {
		t.Fatalf("age old session: %v", err)
	}
	if err := p.PruneExpiredNativeSessions(ctx); err != nil {
		t.Fatalf("prune: %v", err)
	}
	list, err := p.nativeSessions.List(ctx, "prune-conv")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(list) != 1 || list[0].ConversationID != "conv-fresh" {
		t.Fatalf("sessions after prune = %+v, want only conv-fresh", list)
	}
}

func TestNativeSessionListMetaSkipsHistories(t *testing.T) {
	db := newTestDB(t)
	st := upstream.NewNativeSessionStore(db)
	ctx := context.Background()
	if err := st.Save(ctx, &upstream.NativeSession{
		ConversationKey: "meta-conv", ConversationID: "conv-1", AccountID: "acct-1",
		Protocol: "v5", ContextID: "ctx-1", HistoryIDs: []string{"h1"},
		Histories: []map[string]any{{"history_id": "h1", "source": "user_input"}},
	}); err != nil {
		t.Fatalf("save: %v", err)
	}
	meta, err := st.ListMeta(ctx, "meta-conv")
	if err != nil || len(meta) != 1 {
		t.Fatalf("list meta = %v err=%v", meta, err)
	}
	if len(meta[0].Histories) != 0 {
		t.Fatalf("ListMeta decoded histories: %d", len(meta[0].Histories))
	}
	if err := st.EnsureHistories(ctx, meta[0]); err != nil {
		t.Fatalf("ensure: %v", err)
	}
	if len(meta[0].Histories) != 1 || meta[0].Histories[0]["history_id"] != "h1" {
		t.Fatalf("histories after ensure = %#v", meta[0].Histories)
	}
	if err := st.EnsureHistories(ctx, meta[0]); err != nil || len(meta[0].Histories) != 1 {
		t.Fatalf("second ensure = %v len=%d", err, len(meta[0].Histories))
	}
}
