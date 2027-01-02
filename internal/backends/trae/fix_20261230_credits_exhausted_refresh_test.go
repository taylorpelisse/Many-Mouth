package trae

import (
	"context"
	"github.com/many-mouth/many-mouth/internal/core/credit"
	"testing"
	"time"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/core/config"
)

const testCreditCooldown = int64(3600)

// 积分刷新发现余额为 0：active 账号立刻进入「积分用尽」停用，并带冷却到期时间（与 4008 路径同一形态）。
func TestCreditsRefreshMarksActiveAccountExhausted(t *testing.T) {
	p := newTestProvider(t, nil, newTestDB(t))
	ctx := context.Background()
	rec := addTestAccount(t, p, "user-refresh-exhausted", time.Now().Unix()+3600)

	before := time.Now().Unix()
	if err := p.accounts.MarkCreditsExhaustedIfZero(ctx, rec.ID, 0, testCreditCooldown); err != nil {
		t.Fatalf("MarkCreditsExhaustedIfZero: %v", err)
	}
	got, err := p.accounts.Get(ctx, rec.ID)
	if err != nil || got == nil {
		t.Fatalf("get account: %v", err)
	}
	if got.Status != account.StatusDisabled {
		t.Fatalf("status = %q, want %q", got.Status, account.StatusDisabled)
	}
	if got.StatusReason != "积分用尽" {
		t.Fatalf("status_reason = %q, want 积分用尽", got.StatusReason)
	}
	if got.CooldownUntil <= 0 || got.CooldownUntil < before+testCreditCooldown {
		t.Fatalf("cooldown_until = %d, want >= %d", got.CooldownUntil, before+testCreditCooldown)
	}
	assertAccountEvent(t, p, rec.ID, "credit_exhausted")
}

// 余额只有一点（<= 500）时：处于「积分用尽」停用态的账号保持停用，不自动恢复。
func TestCreditsRefreshKeepsExhaustedAccountUnderThreshold(t *testing.T) {
	p := newTestProvider(t, nil, newTestDB(t))
	ctx := context.Background()
	rec := addTestAccount(t, p, "user-refresh-under-threshold", time.Now().Unix()+3600)
	if err := p.accounts.MarkCreditsExhaustedIfZero(ctx, rec.ID, 0, testCreditCooldown); err != nil {
		t.Fatalf("mark exhausted: %v", err)
	}
	for _, balance := range []float64{5, 500} {
		if err := p.accounts.MarkCreditsExhaustedIfZero(ctx, rec.ID, balance, testCreditCooldown); err != nil {
			t.Fatalf("MarkCreditsExhaustedIfZero(%v): %v", balance, err)
		}
		got, err := p.accounts.Get(ctx, rec.ID)
		if err != nil || got == nil {
			t.Fatalf("get account: %v", err)
		}
		if got.Status != account.StatusDisabled {
			t.Fatalf("balance=%v status = %q, want %q", balance, got.Status, account.StatusDisabled)
		}
		if got.CooldownUntil <= 0 {
			t.Fatalf("balance=%v cooldown_until = %d, want > 0", balance, got.CooldownUntil)
		}
	}
	if events := accountEvents(t, p, rec.ID, "credit_restored"); len(events) != 0 {
		t.Fatalf("under-threshold balance should not emit credit_restored, got %d events", len(events))
	}
}

// 全局积分刷新余额大于 500：处于「积分用尽」停用态（disabled + cooldown_until>0）的账号自动恢复为 active。
func TestCreditsRefreshRestoresExhaustedAccount(t *testing.T) {
	p := newTestProvider(t, nil, newTestDB(t))
	ctx := context.Background()
	rec := addTestAccount(t, p, "user-refresh-restored", time.Now().Unix()+3600)
	if err := p.accounts.MarkCreditsExhaustedIfZero(ctx, rec.ID, 0, testCreditCooldown); err != nil {
		t.Fatalf("mark exhausted: %v", err)
	}
	if err := p.accounts.MarkCreditsExhaustedIfZero(ctx, rec.ID, 501, testCreditCooldown); err != nil {
		t.Fatalf("MarkCreditsExhaustedIfZero: %v", err)
	}
	got, err := p.accounts.Get(ctx, rec.ID)
	if err != nil || got == nil {
		t.Fatalf("get account: %v", err)
	}
	if got.Status != account.StatusActive {
		t.Fatalf("status = %q, want %q", got.Status, account.StatusActive)
	}
	if got.CooldownUntil != 0 {
		t.Fatalf("cooldown_until = %d, want 0", got.CooldownUntil)
	}
	assertAccountEvent(t, p, rec.ID, "credit_restored")
}

// 手动停用（disabled、无 cooldown_until）的账号：余额为 0 也不改动，避免覆盖管理员的决定。
func TestCreditsRefreshLeavesManuallyDisabledAccountAlone(t *testing.T) {
	p := newTestProvider(t, nil, newTestDB(t))
	ctx := context.Background()
	rec := addTestAccount(t, p, "user-refresh-manual", time.Now().Unix()+3600)
	if err := p.accounts.SetStatus(ctx, rec.ID, account.StatusDisabled, "手动停用", 0); err != nil {
		t.Fatalf("set manual disabled: %v", err)
	}
	if err := p.accounts.MarkCreditsExhaustedIfZero(ctx, rec.ID, 0, testCreditCooldown); err != nil {
		t.Fatalf("MarkCreditsExhaustedIfZero: %v", err)
	}
	got, err := p.accounts.Get(ctx, rec.ID)
	if err != nil || got == nil {
		t.Fatalf("get account: %v", err)
	}
	if got.Status != account.StatusDisabled || got.StatusReason != "手动停用" || got.CooldownUntil != 0 {
		t.Fatalf("manual disabled changed: status=%q reason=%q cooldown_until=%d", got.Status, got.StatusReason, got.CooldownUntil)
	}
	if events := accountEvents(t, p, rec.ID, "credit_exhausted"); len(events) != 0 {
		t.Fatalf("manually disabled account should not emit credit_exhausted, got %d events", len(events))
	}
}

// 待重登（relogin_required）的账号：余额为 0 也不改动，保留需要重新登录的状态。
func TestCreditsRefreshLeavesReloginAccountAlone(t *testing.T) {
	p := newTestProvider(t, nil, newTestDB(t))
	ctx := context.Background()
	rec := addTestAccount(t, p, "user-refresh-relogin", time.Now().Unix()+3600)
	if err := p.accounts.SetStatus(ctx, rec.ID, account.StatusRelogin, "login invalid", 0); err != nil {
		t.Fatalf("set relogin: %v", err)
	}
	if err := p.accounts.MarkCreditsExhaustedIfZero(ctx, rec.ID, 0, testCreditCooldown); err != nil {
		t.Fatalf("MarkCreditsExhaustedIfZero: %v", err)
	}
	got, err := p.accounts.Get(ctx, rec.ID)
	if err != nil || got == nil {
		t.Fatalf("get account: %v", err)
	}
	if got.Status != account.StatusRelogin || got.StatusReason != "login invalid" {
		t.Fatalf("relogin account changed: status=%q reason=%q", got.Status, got.StatusReason)
	}
	if events := accountEvents(t, p, rec.ID, "credit_exhausted"); len(events) != 0 {
		t.Fatalf("relogin account should not emit credit_exhausted, got %d events", len(events))
	}
}

// 冷却中的账号余额为 0：同样进入「积分用尽」停用（不是手动停用、也不是待重登）。
func TestCreditsRefreshMarksCooldownAccountExhausted(t *testing.T) {
	p := newTestProvider(t, nil, newTestDB(t))
	ctx := context.Background()
	rec := addTestAccount(t, p, "user-refresh-cooldown", time.Now().Unix()+3600)
	if err := p.accounts.SetStatus(ctx, rec.ID, account.StatusCooldown, "HTTP 429", time.Now().Unix()+60); err != nil {
		t.Fatalf("set cooldown: %v", err)
	}
	if err := p.accounts.MarkCreditsExhaustedIfZero(ctx, rec.ID, 0, testCreditCooldown); err != nil {
		t.Fatalf("MarkCreditsExhaustedIfZero: %v", err)
	}
	got, err := p.accounts.Get(ctx, rec.ID)
	if err != nil || got == nil {
		t.Fatalf("get account: %v", err)
	}
	if got.Status != account.StatusDisabled || got.StatusReason != "积分用尽" || got.CooldownUntil <= 0 {
		t.Fatalf("cooldown account not exhausted: status=%q reason=%q cooldown_until=%d", got.Status, got.StatusReason, got.CooldownUntil)
	}
}

// Provider 侧积分刷新使用 cfg.CreditExhaustedCooldownFor("trae")，与 Router.MarkFailure 的 4008 分支同一配置。
func TestCreditCooldownMatchesRouterConfig(t *testing.T) {
	cfg := &config.Config{CreditExhaustedCooldownTrae: 1234}
	newTestProvider(t, cfg, newTestDB(t))
	if got := int64(cfg.CreditExhaustedCooldownFor(providerID)); got != 1234 {
		t.Fatalf("provider credit cooldown = %d, want 1234", got)
	}
	// 未配置时回退 7 天默认值（NewRouter 对非正值同样兜底）。
	if got := int64((&config.Config{}).CreditExhaustedCooldownFor(providerID)); got != int64(config.DefaultCreditExhaustedCooldownSeconds) {
		t.Fatalf("default credit cooldown = %d, want %d", got, int64(config.DefaultCreditExhaustedCooldownSeconds))
	}
}

func accountEvents(t *testing.T, p *Provider, accountID, event string) []account.Event {
	t.Helper()
	events, err := p.accounts.Events(context.Background(), accountID, 50, 0, "")
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	var out []account.Event
	for _, e := range events {
		if e.Event == event {
			out = append(out, e)
		}
	}
	return out
}

func assertAccountEvent(t *testing.T, p *Provider, accountID, event string) {
	t.Helper()
	if got := accountEvents(t, p, accountID, event); len(got) == 0 {
		t.Fatalf("expected %q event for account %s", event, accountID)
	}
}

func TestTraeSnapshotExhaustedManualDisableUntouched(t *testing.T) {
	p := newTestProvider(t, nil, newTestDB(t))
	ctx := context.Background()
	rec := addTestAccount(t, p, "user-snap-manual", time.Now().Unix()+3600)
	if _, err := credit.Sync(ctx, p.db, credit.ProviderTrae, rec.ID, 50, ""); err != nil {
		t.Fatal(err)
	}
	if err := p.accounts.SetStatus(ctx, rec.ID, account.StatusDisabled, "手动停用", 0); err != nil {
		t.Fatal(err)
	}
	p.MarkSnapshotCreditExhausted(ctx, rec.ID)
	got, err := p.accounts.Get(ctx, rec.ID)
	if err != nil || got == nil {
		t.Fatalf("get: %v", err)
	}
	if got.Status != account.StatusDisabled || got.CooldownUntil != 0 || got.StatusReason != "手动停用" {
		t.Fatalf("manual disable overwritten: %+v", got)
	}
}

func TestTraeAttachBillingSnapshotZeroMarksExhausted(t *testing.T) {
	p := newTestProvider(t, nil, newTestDB(t))
	ctx := context.Background()
	now := time.Now().Unix()

	// 校准过余额（10 积分）的账号：本地回灌 15 积分把快照 available 扣到负数 -> 直接进用尽停用。
	rec, err := addTestAccount(t, p, "user-snap-debit", now+3600), error(nil)
	_ = err
	if _, err := credit.Sync(ctx, p.db, credit.ProviderTrae, rec.ID, 10, ""); err != nil {
		t.Fatal(err)
	}
	// 未校准过余额的账号：本地回灌产生占位负值 -> 不应停用。
	rec2 := addTestAccount(t, p, "user-snap-unseeded", now+3600)

	for _, r := range []string{"req-snap-cal", "req-snap-uncal"} {
		aid := rec.ID
		if r == "req-snap-uncal" {
			aid = rec2.ID
		}
		if _, err := p.db.Write().ExecContext(ctx,
			"INSERT INTO usage_events(request_id, account_id, prompt_tokens, cached_tokens, credits, billing_ok, billing_type, created_at) VALUES(?,?,?,?,?,?,?,?)",
			r, aid, 100, 0, 0, 0, "unknown", now); err != nil {
			t.Fatal(err)
		}
	}
	if err := attachBillingWithHook(p.db, p.MarkSnapshotCreditExhausted, "req-snap-cal", 0, 15, false); err != nil {
		t.Fatalf("attachBilling cal: %v", err)
	}
	if err := attachBillingWithHook(p.db, p.MarkSnapshotCreditExhausted, "req-snap-uncal", 0, 15, false); err != nil {
		t.Fatalf("attachBilling uncal: %v", err)
	}

	got, err := p.accounts.Get(ctx, rec.ID)
	if err != nil || got == nil {
		t.Fatal(err)
	}
	if got.Status != account.StatusDisabled || got.CooldownUntil <= now {
		t.Fatalf("calibrated zero account not disabled: status=%q cooldown=%d", got.Status, got.CooldownUntil)
	}
	got2, err := p.accounts.Get(ctx, rec2.ID)
	if err != nil || got2 == nil {
		t.Fatal(err)
	}
	if got2.Status != account.StatusActive {
		t.Fatalf("uncalibrated placeholder debit disabled account: status=%q", got2.Status)
	}
}
