package buddy

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/many-mouth/many-mouth/internal/backends/buddy/account"
	"github.com/many-mouth/many-mouth/internal/core/checkinslot"
	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/credit"
	"github.com/many-mouth/many-mouth/internal/core/egress"
)

const (
	// creditsTick 是后台检查每日刷新时间的间隔。
	creditsTick = time.Minute
	// creditsStaleAfter 是快照超过该时长未同步时，启动后立即补刷一次。
	creditsStaleAfter = config.Day
	// creditsTimeout 是单账号积分刷新的时长上限；批量刷新按账号错峰，时限相应放宽。
	creditsTimeout      = 2 * time.Minute
	batchCreditsTimeout = 30 * time.Minute
	// newAccountCreditsDelay 是新增账号首次建立快照前的延迟，避免登录/导入响应里夹带上游积分请求。
	newAccountCreditsDelay = time.Second
	// creditsStaleRefreshKey 记录启动补刷积分最近一次触发时间，避免重启后连续全量刷新。
	creditsStaleRefreshKey = "backend:buddy:credits_stale_refresh_at"
)

var creditsLoc = time.FixedZone("CST", 8*3600)

// startCreditsLoop 启动定时刷新后台任务：启动时补刷过期快照，之后按设置里的时刻（含按日随机延迟）
// 触发积分快照与到期令牌刷新；可重复调用。顶部手动按钮与这里共用同一套轮次。
func (p *Provider) startCreditsLoop() {
	if p.db == nil || p.accounts == nil || !p.accounts.Ready() {
		return
	}
	p.creditsLoopOnce.Do(func() {
		go p.refreshStaleCredits()
		go func() {
			ticker := time.NewTicker(creditsTick)
			defer ticker.Stop()
			for range ticker.C {
				now := time.Now().In(creditsLoc)
				settings := p.loadRefreshSettings(context.Background())
				if p.dueRefreshSlots(now, "credits", settings.CreditRefreshTimes, settings.ScheduleJitterMinutes) {
					p.refreshCreditsAsync("", "")
				}
				if settings.TokenRefreshEnabled && p.refresher != nil && p.refresher.Available() &&
					p.dueRefreshSlots(now, "token", settings.TokenRefreshTimes, settings.ScheduleJitterMinutes) {
					p.refresher.RefreshDueMatching(nil)
				}
			}
		}()
	})
}

// refreshStaleCredits 在启动后补刷积分：有可用账号的快照超过一天未同步时触发。
func (p *Provider) refreshStaleCredits() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	records, err := p.accounts.List(ctx)
	if err != nil {
		return
	}
	snaps, _ := credit.Snapshots(ctx, p.db, credit.ProviderBuddy)
	stale := false
	for _, rec := range records {
		if !creditsRefreshable(rec) {
			continue
		}
		snap, ok := snaps[rec.ID]
		if !ok || snap.SyncedAt <= 0 || time.Since(time.Unix(snap.SyncedAt, 0)) > creditsStaleAfter {
			stale = true
			break
		}
	}
	if !stale {
		return
	}
	now := time.Now().Unix()
	if p.db != nil {
		if raw, ok, err := p.db.GetSetting(ctx, creditsStaleRefreshKey); err == nil && ok {
			if last, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64); err == nil && now-last < 3600 {
				return
			}
		}
		_ = p.db.SetSetting(ctx, creditsStaleRefreshKey, strconv.FormatInt(now, 10))
	}
	p.refreshCreditsAsync("", "")
}

// refreshCreditsAsync 在后台刷新积分并立即返回；已有刷新在进行时不重复触发。
// accountID 指定单个账号；poolID 限定账号池范围（见 poolScopeMatch），两者都为空时刷新全部可用账号。
func (p *Provider) refreshCreditsAsync(accountID, poolID string) bool {
	return p.refreshCreditsAsyncWith(accountID, poolID, true)
}

// refreshCreditsAsyncWith 同 refreshCreditsAsync；renewTokens 为 false 时跳过续期窗口换票，直接用当前访问令牌查询。
func (p *Provider) refreshCreditsAsyncWith(accountID, poolID string, renewTokens bool) bool {
	if p.db == nil || p.accounts == nil || !p.accounts.Ready() || p.acctClient == nil {
		return false
	}
	if !p.creditsRefreshing.CompareAndSwap(false, true) {
		return false
	}
	accountID = strings.TrimSpace(accountID)
	poolID = strings.TrimSpace(poolID)
	timeout := creditsTimeout
	if accountID == "" {
		timeout = batchCreditsTimeout
	}
	go func() {
		defer p.creditsRefreshing.Store(false)
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		p.refreshCreditsWith(ctx, accountID, poolID, renewTokens)
	}()
	return true
}

// poolScopeMatch 把账号页的 pool_id 参数换成筛选条件：空表示全部账号，none 表示未分组，其余为指定的账号池。
func poolScopeMatch(poolID string) func(account.Record) bool {
	switch strings.TrimSpace(poolID) {
	case "":
		return nil
	case "none":
		return func(rec account.Record) bool { return rec.PoolID == "" }
	}
	poolID = strings.TrimSpace(poolID)
	return func(rec account.Record) bool { return rec.PoolID == poolID }
}

// refreshCredits 拉取账号积分并写入快照；accountID 为空时按 poolID 圈定范围，两者都为空时刷新全部可用账号。
func (p *Provider) refreshCredits(ctx context.Context, accountID, poolID string) {
	p.refreshCreditsWith(ctx, accountID, poolID, true)
}

// refreshCreditsWith 同 refreshCredits；renewTokens 为 false 时跳过续期窗口换票。
func (p *Provider) refreshCreditsWith(ctx context.Context, accountID, poolID string, renewTokens bool) {
	records, err := p.accounts.List(ctx)
	if err != nil {
		return
	}
	match := poolScopeMatch(poolID)
	base, jitter := p.loadRefreshSettings(ctx).spacing()
	done := 0
	for _, rec := range records {
		if accountID != "" {
			if rec.ID != accountID {
				continue
			}
		} else if match != nil && !match(rec) {
			continue
		}
		if !creditsRefreshable(rec) {
			continue
		}
		// 相邻账号之间按设置错峰（基础间隔 + 随机抖动），Buddy 风控严时默认节奏更慢。
		if done > 0 && !checkinslot.WaitStagger(ctx, base, jitter) {
			return
		}
		done++
		if renewTokens {
			p.refreshAccountCredits(ctx, rec)
		} else {
			p.refreshAccountCreditsFresh(ctx, rec)
		}
	}
}

// creditsRefreshable 判断账号是否参与积分刷新：停用的账号和尚未确认身份的临时账号不刷新。
// 积分耗尽停用带冷却到期时间，仍刷新积分以便看到充值后的余额。
func creditsRefreshable(rec account.Record) bool {
	if account.PendingAccount(rec.ID) {
		return false
	}
	status := rec.EffectiveStatus()
	return status != account.StatusDisabled || rec.CooldownUntil > 0
}

// markNewAccountCredits 给尚未建立快照的新账号预置原因 account_add，返回是否存在可刷新的真实账号。
func (p *Provider) markNewAccountCredits(ctx context.Context, accountIDs ...string) bool {
	ready := false
	for _, accountID := range accountIDs {
		accountID = strings.TrimSpace(accountID)
		if accountID == "" || account.PendingAccount(accountID) {
			continue
		}
		ready = true
		if snap, err := credit.Snapshot(ctx, p.db, credit.ProviderBuddy, accountID); err == nil && snap == nil {
			_ = credit.SetPendingReason(ctx, p.db, credit.ProviderBuddy, accountID, "account_add")
		}
	}
	return ready
}

// scheduleNewAccountCredits 在新账号落库后延迟异步刷新积分并建立快照；
// 账号刚拿到有效访问令牌，刷新时不再走续期换票。
func (p *Provider) scheduleNewAccountCredits(accountID string) {
	if p == nil || p.db == nil || !p.markNewAccountCredits(context.Background(), accountID) {
		return
	}
	p.scheduleCreditsRefreshLater(strings.TrimSpace(accountID))
}

// scheduleImportedAccountsCredits 在批量导入完成后为新增账号建立快照，一次刷新覆盖所有导入账号。
func (p *Provider) scheduleImportedAccountsCredits(accountIDs []string) {
	if p == nil || p.db == nil || !p.markNewAccountCredits(context.Background(), accountIDs...) {
		return
	}
	p.scheduleCreditsRefreshLater("")
}

// scheduleCreditsRefreshLater 延迟后在后台刷新积分；延迟避免登录/导入响应期间触发额外上游请求。
func (p *Provider) scheduleCreditsRefreshLater(accountID string) {
	go func() {
		timer := time.NewTimer(newAccountCreditsDelay)
		defer timer.Stop()
		<-timer.C
		p.refreshCreditsAsyncWith(accountID, "", false)
	}()
}

// refreshAccountCredits 刷新单个账号的积分：令牌到了续期窗口先换票，再查询上游并写入快照；
// 积分写入成功后顺带同步套餐资料（见 syncAccountProfile），资源包列表直接复用这次查询的结果。
// 换票失败时跳过本次查询，失败原因已由续期器记入账号日志。
func (p *Provider) refreshAccountCredits(ctx context.Context, rec account.Record) {
	p.refreshAccountCreditsWith(ctx, rec, true)
}

// refreshAccountCreditsFresh 用于刚登录/导入/确认身份的账号：直接使用刚拿到的访问令牌查询积分，不触发换票。
func (p *Provider) refreshAccountCreditsFresh(ctx context.Context, rec account.Record) {
	p.refreshAccountCreditsWith(ctx, rec, false)
}

// refreshAccountCreditsWith 刷新单个账号积分，返回是否成功与失败原因（空串表示成功）。
func (p *Provider) refreshAccountCreditsWith(ctx context.Context, rec account.Record, renewTokens bool) (bool, string) {
	ctx = egress.WithAccount(ctx, providerID, rec.ID)
	if renewTokens && p.refresher != nil && p.refresher.Available() && rec.HasRefreshToken {
		if res, err := p.refresher.Refresh(ctx, rec.ID, false); err != nil || !res.OK {
			msg := strings.TrimSpace(res.Message)
			if msg == "" && err != nil {
				msg = err.Error()
			}
			if msg == "" {
				msg = "令牌刷新失败"
			}
			return false, msg
		}
	}
	tokens, err := p.accounts.LoadTokens(ctx, rec.ID)
	if err != nil || tokens.AccessToken == "" {
		const msg = "缺少访问令牌，无法查询积分"
		_ = p.accounts.LogEvent(ctx, rec.ID, "credit_refresh_failed", msg)
		return false, msg
	}
	billing, err := p.acctClient.Billing(ctx, tokens.AccessToken, rec.UID, rec.EnterpriseID, rec.Domain)
	if isUpstreamUnauthorized(err) && p.recoverBuddyAuth(ctx, rec) {
		if fresh, loadErr := p.accounts.LoadTokens(ctx, rec.ID); loadErr == nil && fresh.AccessToken != "" {
			billing, err = p.acctClient.Billing(ctx, fresh.AccessToken, rec.UID, rec.EnterpriseID, rec.Domain)
		}
	}
	if err != nil {
		_ = p.accounts.LogEvent(ctx, rec.ID, "credit_refresh_failed", err.Error())
		return false, err.Error()
	}
	if billing.PackagesError != "" {
		// 余额已经拿到，只是临期资源包明细没查到：单独记一条，便于排查。
		_ = p.accounts.LogEvent(ctx, rec.ID, "credit_packages_failed", billing.PackagesError)
	}
	snap := account.BillingSnapshot{
		Available: billing.Available, Total: billing.Total, Unlimited: billing.Unlimited,
		Expiring: billing.Expiring, SyncedAt: time.Now().Unix(),
	}
	if err := p.accounts.SaveBilling(ctx, rec.ID, snap); err != nil {
		_ = p.accounts.LogEvent(ctx, rec.ID, "credit_refresh_failed", err.Error())
		return false, err.Error()
	}
	// 积分已经落盘：顺带同步套餐资料，这部分失败只记事件，不影响本次积分刷新。
	// 临期资源包明细已经失败并记过事件时不再重复记。
	p.syncAccountProfile(rec, billing, billing.PackagesError == "")
	if billing.Unlimited {
		// 企业账号不限量：没有可记的余额，只保留查询结果。
		_ = p.accounts.LogEvent(ctx, rec.ID, "credit_refresh_ok", "企业账号积分不限量")
		return true, ""
	}
	if _, err := credit.Sync(ctx, p.db, credit.ProviderBuddy, rec.ID, billing.Available, ""); err != nil {
		_ = p.accounts.LogEvent(ctx, rec.ID, "credit_refresh_failed", err.Error())
		log.Printf("[%s] credit sync failed for %s: %v", providerID, rec.ID, err)
		return false, err.Error()
	}
	if billing.Available <= 0 {
		p.MarkSnapshotCreditExhausted(ctx, rec.ID)
	}
	_ = p.accounts.LogEvent(ctx, rec.ID, "credit_refresh_ok", fmt.Sprintf("剩余积分 %s", formatCredits(billing.Available)))
	return true, ""
}

func formatCredits(value float64) string {
	if value == float64(int64(value)) {
		return strconv.FormatInt(int64(value), 10)
	}
	return fmt.Sprintf("%.2f", value)
}

// ---- 原生请求积分估算 ----

const (
	// buddyBillingCoefKey 与 trae / xhx 共用同一份估算系数设置。
	buddyBillingCoefKey = "billing:estimate_coef"
	// buddyUsageEstimateDelay 是估算兜底的观察窗口：等网关用量行落库后再回填积分。
	buddyUsageEstimateDelay = 5 * time.Second
	// buddyUsageEstimateInterval 是估算兜底的轮询间隔。
	buddyUsageEstimateInterval = 10 * time.Second
	// buddyUsageEstimateLimit 是单轮最多回填的请求数。
	buddyUsageEstimateLimit = 500
)

var buddyEstimateDefaults = map[string]float64{"a": 570.0, "b": 14.0, "c": 1600.0}

// startUsageBillingLoop 启动原生请求积分估算兜底：Buddy 没有逐请求账单接口，
// 请求完成后按模型倍率估算积分，回填 usage_events 并扣减统一快照，供仪表盘展示。
func (p *Provider) startUsageBillingLoop() {
	if p == nil || p.db == nil || p.db.Read() == nil || p.db.Write() == nil {
		return
	}
	go func() {
		ticker := time.NewTicker(buddyUsageEstimateInterval)
		defer ticker.Stop()
		p.estimateStaleUsageCredits(context.Background())
		for range ticker.C {
			p.estimateStaleUsageCredits(context.Background())
		}
	}()
}

// estimateStaleUsageCredits 为超过观察窗口仍未结算的 buddy 原生成功请求补写估算积分。
func (p *Provider) estimateStaleUsageCredits(ctx context.Context) {
	if p == nil || p.db == nil || p.db.Read() == nil || p.db.Write() == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	cutoff := time.Now().Unix() - int64(buddyUsageEstimateDelay.Seconds())
	rows, err := p.db.Read().QueryContext(ctx,
		"SELECT request_id, model, prompt_tokens, completion_tokens, cached_tokens FROM usage_events "+
			"WHERE COALESCE(NULLIF(provider,''),'trae') = ? AND account_id <> '' "+
			"AND COALESCE(transport, '') <> 'playground' "+
			"AND status >= 200 AND status < 300 AND billing_type = 'unknown' "+
			"AND (prompt_tokens > 0 OR completion_tokens > 0) AND created_at <= ? ORDER BY id LIMIT ?",
		providerID, cutoff, buddyUsageEstimateLimit)
	if err != nil {
		return
	}
	type pendingUsage struct {
		requestID, model           string
		prompt, completion, cached int
	}
	items := make([]pendingUsage, 0, 32)
	for rows.Next() {
		var item pendingUsage
		if err := rows.Scan(&item.requestID, &item.model, &item.prompt, &item.completion, &item.cached); err == nil {
			items = append(items, item)
		}
	}
	_ = rows.Close()
	for _, item := range items {
		credits := p.estimateUsageCredits(ctx, item.model, item.prompt, item.completion, item.cached)
		p.applyEstimatedUsageBilling(ctx, item.requestID, credits)
	}
}

// estimateUsageCredits 按模型倍率与估算系数计算一次请求的积分消耗。
func (p *Provider) estimateUsageCredits(ctx context.Context, modelName string, prompt, completion, cached int) float64 {
	if prompt < 0 {
		prompt = 0
	}
	if completion < 0 {
		completion = 0
	}
	if cached < 0 {
		cached = 0
	}
	if cached > prompt {
		cached = prompt
	}
	rate := buddyModelCreditRate(modelName)
	if rate <= 0 {
		return 0
	}
	coef := p.estimateCoefficients(ctx)
	credits := rate * (coef["a"]*float64(prompt-cached) + coef["b"]*float64(cached) + coef["c"]*float64(completion)) * 1e-6
	if credits <= 0 {
		return 0
	}
	return roundCredits(credits)
}

// buddyModelCreditRate 返回内置目录里模型的积分倍率；未知模型或免费模型返回 0。
func buddyModelCreditRate(modelName string) float64 {
	key := strings.ToLower(strings.TrimSpace(modelName))
	for _, prefix := range []string{"buddy-", "buddy/"} {
		key = strings.TrimPrefix(key, prefix)
	}
	if row, ok := builtinModels[key]; ok && row.credits > 0 {
		return row.credits
	}
	return 0
}

// estimateCoefficients 读取估算系数（a 未缓存输入、b 缓存输入、c 输出，单位 1e-6），缺失时用默认值。
func (p *Provider) estimateCoefficients(ctx context.Context) map[string]float64 {
	out := map[string]float64{}
	for k, v := range buddyEstimateDefaults {
		out[k] = v
	}
	if p == nil || p.db == nil || p.db.Read() == nil {
		return out
	}
	var raw string
	if err := p.db.Read().QueryRowContext(ctx, "SELECT value FROM settings WHERE key = ?", buddyBillingCoefKey).Scan(&raw); err != nil || strings.TrimSpace(raw) == "" {
		return out
	}
	var data map[string]float64
	if json.Unmarshal([]byte(raw), &data) != nil {
		return out
	}
	for k := range out {
		if v, ok := data[k]; ok && v >= 0 {
			out[k] = v
		}
	}
	return out
}

// applyEstimatedUsageBilling 把估算积分写回 usage_events 与 usage_daily，并扣减统一积分快照；
// 已有真实账单或已估算过的记录不再重复处理。
func (p *Provider) applyEstimatedUsageBilling(ctx context.Context, requestID string, credits float64) bool {
	if p == nil || p.db == nil || p.db.Write() == nil || p.db.Read() == nil {
		return false
	}
	requestID = strings.TrimSpace(requestID)
	if requestID == "" {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	credits = roundCredits(credits)
	tx, err := p.db.Write().BeginTx(ctx, nil)
	if err != nil {
		return false
	}
	defer tx.Rollback()
	var day, accountID, prov, billingType string
	var oldCredits float64
	var billingOK int
	if err := tx.QueryRowContext(ctx,
		"SELECT date(created_at, 'unixepoch', 'localtime'), account_id, provider, credits, billing_ok, billing_type "+
			"FROM usage_events WHERE request_id = ? ORDER BY id DESC LIMIT 1", requestID).
		Scan(&day, &accountID, &prov, &oldCredits, &billingOK, &billingType); err != nil {
		return false
	}
	if billingType == "bill" || billingType == "estimated" || billingOK != 0 {
		return true
	}
	deltaCredits := roundCredits(credits - oldCredits)
	if _, err := tx.ExecContext(ctx,
		"UPDATE usage_events SET credits = ?, billing_ok = 0, billing_type = 'estimated' WHERE request_id = ?",
		credits, requestID); err != nil {
		return false
	}
	now := time.Now().Unix()
	usageProvider := strings.ToLower(strings.TrimSpace(prov))
	if usageProvider == "" {
		usageProvider = credit.ProviderTrae
	}
	if _, err := tx.ExecContext(ctx, "INSERT OR IGNORE INTO usage_daily(day, provider, updated_at) VALUES(?, ?, ?)", day, usageProvider, now); err != nil {
		return false
	}
	if _, err := tx.ExecContext(ctx,
		"UPDATE usage_daily SET credits = credits + ?, updated_at = ? WHERE day = ? AND provider = ?",
		deltaCredits, now, day, usageProvider); err != nil {
		return false
	}
	exhausted := false
	if deltaCredits > 0 && accountID != "" {
		if err := credit.DebitTx(ctx, tx, credit.NormalizeProvider(prov), accountID, deltaCredits, requestID); err != nil {
			return false
		}
		if avail, calibrated, err := credit.SnapshotAvailableTx(ctx, tx, prov, accountID); err == nil && calibrated && avail <= 0 {
			exhausted = true
		}
	}
	if tx.Commit() != nil {
		return false
	}
	if exhausted {
		p.MarkSnapshotCreditExhausted(context.Background(), accountID)
	}
	return true
}
