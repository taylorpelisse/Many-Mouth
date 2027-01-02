package xhx

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/credit"
	"github.com/many-mouth/many-mouth/internal/core/egress"
)

const (
	// xhxTurnNamespace 用于把内部 request_id 稳定映射成上游接受的 UUID turn_id，便于账单 biz_id 精确对账。
	xhxTurnNamespace = "6f9619ff-8b86-d011-b42d-00c04fc964ff"
	// 默认与 trae 的结算窗口一致：60s 窗口、5s 轮询，超时未出账单再按估算落账。
	defaultBillingWindow = 60 * time.Second
	defaultBillingScan   = 5 * time.Second
	xhxBillingCoefKey    = "billing:estimate_coef"
)

var xhxEstimateDefaults = map[string]float64{"a": 570.0, "b": 14.0, "c": 1600.0}

type billJob struct {
	requestID string
	accountID string
	model     string
	turnID    string
	deadline  time.Time
	nextPoll  time.Time
}

func xhxTurnID(requestID string) string {
	requestID = strings.TrimSpace(requestID)
	if requestID == "" {
		return ""
	}
	return uuidV5WithNamespace(xhxTurnNamespace, "xhx-turn\n"+requestID)
}

// billTurnID 从上游消费账单 biz_id（session_id:turn_id）中取出 turn_id。
func billTurnID(bill map[string]any) string {
	bizID := strings.TrimSpace(strValue(bill["biz_id"]))
	if idx := strings.LastIndex(bizID, ":"); idx >= 0 {
		return strings.TrimSpace(bizID[idx+1:])
	}
	return ""
}

func isConsumeBill(bill map[string]any) bool {
	if bill == nil {
		return false
	}
	if floatValue(bill["points"]) >= 0 {
		return false
	}
	if estimated, _ := bill["estimated"].(bool); estimated {
		return false
	}
	return true
}

func billIndexFromBills(bills []map[string]any) map[string]map[string]any {
	out := map[string]map[string]any{}
	for _, bill := range bills {
		if !isConsumeBill(bill) {
			continue
		}
		if turnID := billTurnID(bill); turnID != "" {
			if _, exists := out[turnID]; !exists {
				out[turnID] = bill
			}
		}
	}
	return out
}

// accountBillIndex 返回账号积分快照中「轮次号 -> 真实消费账单」的索引。
func (p *Provider) accountBillIndex(ctx context.Context, accountID string) map[string]map[string]any {
	ctx = egress.WithAccount(ctx, providerID, accountID)
	if p == nil || p.store == nil || strings.TrimSpace(accountID) == "" {
		return map[string]map[string]any{}
	}
	snap, err := p.store.loadPoints(ctx, accountID)
	if err != nil || snap == nil {
		return map[string]map[string]any{}
	}
	return billIndexFromBills(xhxSnapshotBills(snap["bills"]))
}

func (p *Provider) billingWindowSettings() (time.Duration, time.Duration) {
	window := defaultBillingWindow
	scan := defaultBillingScan
	if p != nil {
		p.mu.RLock()
		cfg := p.appCfg
		p.mu.RUnlock()
		if cfg != nil {
			if cfg.BillingWindowSeconds > 0 {
				window = time.Duration(cfg.BillingWindowSeconds) * time.Second
			}
			if cfg.BillingScanSeconds > 0 {
				scan = time.Duration(cfg.BillingScanSeconds) * time.Second
			}
		}
	}
	if scan <= 0 {
		scan = defaultBillingScan
	}
	if window <= 0 {
		window = defaultBillingWindow
	}
	return window, scan
}

// scheduleRequestSettlement 为一次成功请求登记结算窗口：
// 窗口内每 scan 秒轮询上游账单；命中账单写入真实积分，超过窗口仍未出账单则按估算落账。
func (p *Provider) scheduleRequestSettlement(requestID, accountID, modelName, turnID string) {
	requestID = strings.TrimSpace(requestID)
	accountID = strings.TrimSpace(accountID)
	if p == nil || p.db == nil || p.store == nil || requestID == "" || accountID == "" {
		return
	}
	if strings.TrimSpace(turnID) == "" {
		turnID = xhxTurnIDFor(accountID, requestID)
	}
	window, scan := p.billingWindowSettings()
	now := time.Now()
	job := &billJob{
		requestID: requestID,
		accountID: accountID,
		model:     strings.TrimSpace(modelName),
		turnID:    turnID,
		deadline:  now.Add(window),
		nextPoll:  now.Add(scan),
	}
	p.billMu.Lock()
	if p.billJobs == nil {
		p.billJobs = map[string]*billJob{}
	}
	p.billJobs[requestID] = job
	p.billMu.Unlock()
}

func (p *Provider) removeBillJob(requestID string) {
	p.billMu.Lock()
	delete(p.billJobs, requestID)
	p.billMu.Unlock()
}

func (p *Provider) billingSettleLoop() {
	defer p.wg.Done()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-p.stopCh:
			return
		case <-ticker.C:
			p.processBillSettlement()
		}
	}
}

func (p *Provider) processBillSettlement() {
	p.billMu.Lock()
	if len(p.billJobs) == 0 {
		p.billMu.Unlock()
		return
	}
	now := time.Now()
	dueUIDs := map[string]bool{}
	for _, job := range p.billJobs {
		if !job.nextPoll.After(now) || !job.deadline.After(now) {
			dueUIDs[job.accountID] = true
		}
	}
	p.billMu.Unlock()
	if len(dueUIDs) == 0 {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	indexes := make(map[string]map[string]map[string]any, len(dueUIDs))
	var mu sync.Mutex
	var wg sync.WaitGroup
	sem := make(chan struct{}, 4)
	for accountID := range dueUIDs {
		wg.Add(1)
		go func(accountID string) {
			defer wg.Done()
			sem <- struct{}{}
			index := p.pollAccountBills(ctx, accountID)
			<-sem
			mu.Lock()
			indexes[accountID] = index
			mu.Unlock()
		}(accountID)
	}
	wg.Wait()

	_, scan := p.billingWindowSettings()
	now = time.Now()
	p.billMu.Lock()
	jobs := make([]*billJob, 0, len(p.billJobs))
	turnRefs := map[string]int{}
	for _, job := range p.billJobs {
		key := job.accountID + "|" + job.turnID
		turnRefs[key]++
		if !job.nextPoll.After(now) || !job.deadline.After(now) {
			jobs = append(jobs, job)
		}
	}
	p.billMu.Unlock()

	// 同一用户轮的多个工具步骤请求共用 turn_id；这类请求超时按估算兜底，避免重复记同一张账单。
	for _, job := range jobs {
		if turnRefs[job.accountID+"|"+job.turnID] <= 1 && indexes[job.accountID] != nil {
			if bill, ok := indexes[job.accountID][job.turnID]; ok && isConsumeBill(bill) {
				credits := xhxRound(-floatValue(bill["points"]), 4)
				if p.applyUsageBilling(ctx, job.requestID, credits, false) {
					p.removeBillJob(job.requestID)
					continue
				}
			}
		}
		if !now.Before(job.deadline) {
			p.estimateBillJob(ctx, job)
			p.removeBillJob(job.requestID)
			continue
		}
		job.nextPoll = now.Add(scan)
	}
}

// pollAccountBills 拉取账号最新账单，合并保存积分快照、回写真实积分，并返回 turn_id 索引。
func (p *Provider) pollAccountBills(ctx context.Context, accountID string) map[string]map[string]any {
	ctx = egress.WithAccount(ctx, providerID, accountID)
	if p == nil || p.store == nil || strings.TrimSpace(accountID) == "" {
		return map[string]map[string]any{}
	}
	snap, _ := p.store.loadPoints(ctx, accountID)
	bills := xhxSnapshotBills(nil)
	if snap != nil {
		bills = xhxSnapshotBills(snap["bills"])
	}
	if acc, err := p.store.getAccount(ctx, accountID); err == nil && acc != nil && (!acc.Disabled || p.quotaDisabled(accountID)) && strings.TrimSpace(acc.AccessToken) != "" {
		if fetched, ferr := p.api.bills(ctx, acc.AccessToken, "all", 100, orgCodeForAccount(acc)); ferr == nil {
			wasEstimate := strValue(snap["source"]) == "estimate"
			next := map[string]any{}
			for k, v := range snap {
				next[k] = v
			}
			merged := mergeBills(snap["bills"], fetched, 1000)
			next["uid"] = accountID
			next["bills"] = merged
			next["bills_fetched_at"] = float64(time.Now().Unix())
			next["source"] = "upstream"
			if wasEstimate {
				next["last_error"] = ""
			}
			next["updated_at"] = time.Now().Format(time.RFC3339)
			_ = p.store.savePoints(ctx, accountID, next)
			bills = xhxSnapshotBills(merged)
			p.reconcileUsageBills(ctx, accountID, bills)
		}
	}
	return billIndexFromBills(bills)
}

// reconcileUsageBills 将已匹配到的真实消费账单回写 usage_events。
func (p *Provider) reconcileUsageBills(ctx context.Context, accountID string, bills []map[string]any) {
	if p == nil || p.db == nil || p.db.Read() == nil || p.db.Write() == nil || strings.TrimSpace(accountID) == "" {
		return
	}
	index := billIndexFromBills(bills)
	if len(index) == 0 {
		return
	}
	cutoff := time.Now().Unix() - 7*config.SecondsPerDay
	rows, err := queryAdminRows(p.db.Read(),
		"SELECT request_id FROM usage_events WHERE COALESCE(NULLIF(provider,''),'trae')='xhx' AND account_id = ? AND created_at >= ? "+
			"AND (billing_ok = 0 OR billing_type IS NULL OR billing_type <> 'bill') LIMIT 1000",
		accountID, cutoff)
	if err != nil || len(rows) == 0 {
		return
	}
	for _, row := range rows {
		requestID := asStringValue(row["request_id"])
		// 兼容历史数据：同时匹配按账号派生的 turn_id 与旧版 turn_id。
		bill, ok := index[xhxTurnIDFor(accountID, requestID)]
		if !ok {
			bill, ok = index[xhxTurnID(requestID)]
		}
		if !ok || !isConsumeBill(bill) {
			continue
		}
		p.applyUsageBilling(ctx, requestID, xhxRound(-floatValue(bill["points"]), 4), false)
	}
}

// reconcileAllSnapshots 在启动时用已保存的积分账单回写历史 usage_events。
func (p *Provider) reconcileAllSnapshots() {
	if p == nil || p.store == nil || p.db == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	accounts, err := p.store.listAccounts(ctx)
	if err != nil {
		return
	}
	for i := range accounts {
		snap, _ := p.store.loadPoints(ctx, accounts[i].AccountID)
		if snap == nil {
			continue
		}
		if bills := xhxSnapshotBills(snap["bills"]); len(bills) > 0 {
			p.reconcileUsageBills(ctx, accounts[i].AccountID, bills)
		}
	}
}

// applyUsageBilling 将一次结算结果写入 usage_events，并同步 usage_daily 与积分账本，口径与网关 applyBilling 一致。
func (p *Provider) applyUsageBilling(ctx context.Context, requestID string, credits float64, estimated bool) bool {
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
	credits = xhxRound(credits, 4)
	db := p.db.Write()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return false
	}
	defer tx.Rollback()

	var day, accountID, providerID, oldBillingType string
	var prompt, oldCached, oldBillingOK int
	var oldCredits float64
	if err := tx.QueryRowContext(ctx,
		"SELECT date(created_at, 'unixepoch', 'localtime') AS day, account_id, provider, prompt_tokens, cached_tokens, credits, billing_ok, billing_type FROM usage_events WHERE request_id = ? ORDER BY id DESC LIMIT 1",
		requestID).Scan(&day, &accountID, &providerID, &prompt, &oldCached, &oldCredits, &oldBillingOK, &oldBillingType); err != nil {
		return false
	}
	if estimated && oldBillingOK == 1 && oldBillingType == "bill" {
		return true
	}
	billingOK := 0
	billingType := "estimated"
	if !estimated {
		billingOK = 1
		billingType = "bill"
	}
	deltaCredits := xhxRound(credits-oldCredits, 4)
	if _, err := tx.ExecContext(ctx,
		"UPDATE usage_events SET credits = ?, billing_ok = ?, billing_type = ? WHERE request_id = ?",
		credits, billingOK, billingType, requestID); err != nil {
		return false
	}
	billedCached, billedPrompt, billedCount := 0, 0, 0
	if prompt > 0 && !estimated && oldBillingOK == 0 {
		billedCached = oldCached
		billedPrompt = prompt
		billedCount = 1
	}
	now := time.Now().Unix()
	usageProvider := strings.ToLower(strings.TrimSpace(providerID))
	if usageProvider == "" {
		usageProvider = credit.ProviderTrae
	}
	if _, err := tx.ExecContext(ctx, "INSERT OR IGNORE INTO usage_daily(day, provider, updated_at) VALUES(?, ?, ?)", day, usageProvider, now); err != nil {
		return false
	}
	if _, err := tx.ExecContext(ctx,
		"UPDATE usage_daily SET credits = credits + ?, billed_cached = billed_cached + ?, billed_prompt = billed_prompt + ?, billed_count = billed_count + ?, updated_at = ? WHERE day = ? AND provider = ?",
		deltaCredits, billedCached, billedPrompt, billedCount, now, day, usageProvider); err != nil {
		return false
	}
	exhausted := false
	if deltaCredits > 0 && accountID != "" {
		if err := credit.DebitTx(ctx, tx, providerID, accountID, deltaCredits, requestID); err != nil {
			return false
		}
		if avail, calibrated, err := credit.SnapshotAvailableTx(ctx, tx, providerID, accountID); err == nil && calibrated && avail <= 0 {
			exhausted = true
		}
	}
	if tx.Commit() != nil {
		return false
	}
	if exhausted {
		p.MarkSnapshotCreditExhausted(ctx, accountID)
	}
	return true
}

func (p *Provider) loadUsageRowForRequest(ctx context.Context, requestID string) map[string]any {
	if p == nil || p.db == nil || p.db.Read() == nil {
		return nil
	}
	rows, err := queryAdminRows(p.db.Read(),
		"SELECT request_id, account_id, model, status, prompt_tokens, completion_tokens, cached_tokens, billing_type, billing_ok, created_at FROM usage_events WHERE request_id = ? ORDER BY id DESC LIMIT 1",
		requestID)
	if err != nil || len(rows) == 0 {
		return nil
	}
	return rows[0]
}

func (p *Provider) estimateBillJob(ctx context.Context, job *billJob) {
	if job == nil {
		return
	}
	row := p.loadUsageRowForRequest(ctx, job.requestID)
	if row == nil {
		return
	}
	if asStringValue(row["billing_type"]) == "bill" && asInt64Value(row["billing_ok"]) == 1 {
		return
	}
	status := asInt64Value(row["status"])
	if status < http.StatusOK || status >= http.StatusMultipleChoices {
		return
	}
	prompt := int(asInt64Value(row["prompt_tokens"]))
	completion := int(asInt64Value(row["completion_tokens"]))
	cached := int(asInt64Value(row["cached_tokens"]))
	if prompt <= 0 && completion <= 0 {
		return
	}
	modelName := asStringValue(row["model"])
	if modelName == "" {
		modelName = job.model
	}
	credits := p.estimateCreditsForRow(ctx, modelName, prompt, completion, cached)
	p.applyUsageBilling(ctx, job.requestID, credits, true)
}

func (p *Provider) estimateCreditsForRow(ctx context.Context, modelName string, prompt, completion, cached int) float64 {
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
	cost := credit.XhxModelPriceMultiplier(ctx, p.db, modelName)
	if cost <= 0 {
		return 0
	}
	coef := p.estimateCoefficients(ctx)
	uncached := float64(prompt - cached)
	credits := cost * (coef["a"]*uncached + coef["b"]*float64(cached) + coef["c"]*float64(completion)) * 1e-6
	if credits <= 0 {
		return 0
	}
	return xhxRound(credits, 4)
}

func (p *Provider) estimateCoefficients(ctx context.Context) map[string]float64 {
	out := map[string]float64{}
	for k, v := range xhxEstimateDefaults {
		out[k] = v
	}
	if p == nil || p.db == nil || p.db.Read() == nil {
		return out
	}
	var raw string
	if err := p.db.Read().QueryRowContext(ctx, "SELECT value FROM settings WHERE key = ?", xhxBillingCoefKey).Scan(&raw); err != nil || strings.TrimSpace(raw) == "" {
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

// estimateStaleXhxRows 兜底：超过结算窗口仍未回灌账单的 xhx 成功请求按估算落账。
func (p *Provider) estimateStaleXhxRows(ctx context.Context) {
	if p == nil || p.db == nil || p.db.Read() == nil {
		return
	}
	window, _ := p.billingWindowSettings()
	cutoff := time.Now().Unix() - int64(window.Seconds())
	rows, err := queryAdminRows(p.db.Read(),
		"SELECT request_id, model, prompt_tokens, completion_tokens, cached_tokens FROM usage_events "+
			"WHERE COALESCE(NULLIF(provider,''),'trae')='xhx' AND billing_type = 'unknown' "+
			"AND status >= 200 AND status < 300 AND (prompt_tokens > 0 OR completion_tokens > 0) AND created_at <= ? ORDER BY id LIMIT 500",
		cutoff)
	if err != nil || len(rows) == 0 {
		return
	}
	for _, row := range rows {
		requestID := asStringValue(row["request_id"])
		if requestID == "" {
			continue
		}
		prompt := int(asInt64Value(row["prompt_tokens"]))
		completion := int(asInt64Value(row["completion_tokens"]))
		cached := int(asInt64Value(row["cached_tokens"]))
		credits := p.estimateCreditsForRow(ctx, asStringValue(row["model"]), prompt, completion, cached)
		p.applyUsageBilling(ctx, requestID, credits, true)
	}
}

func (p *Provider) hasUsageSince(ctx context.Context, accountID string, since int64) bool {
	if p == nil || p.db == nil || p.db.Read() == nil {
		return false
	}
	var count int
	err := p.db.Read().QueryRowContext(ctx,
		"SELECT COUNT(*) FROM usage_events WHERE COALESCE(NULLIF(provider,''),'trae')='xhx' AND account_id = ? "+
			"AND status >= 200 AND status < 300 AND (total_tokens > 0 OR prompt_tokens > 0 OR completion_tokens > 0) AND created_at >= ?",
		accountID, since).Scan(&count)
	return err == nil && count > 0
}

// settleRecentBills 兜底：为最近有用量且账单快照落后的账号拉取最新消费账单。
func (p *Provider) settleRecentBills(ctx context.Context) {
	if p == nil || p.store == nil || p.db == nil || p.db.Read() == nil {
		return
	}
	accounts, err := p.store.listAccounts(ctx)
	if err != nil {
		return
	}
	now := time.Now()
	for i := range accounts {
		acc := &accounts[i]
		if (acc.Disabled && !p.quotaDisabled(acc.AccountID)) || strings.TrimSpace(acc.AccessToken) == "" {
			continue
		}
		snap, _ := p.store.loadPoints(ctx, acc.AccountID)
		fetchedAt := int64(0)
		if snap != nil {
			fetchedAt = int64(timestampFromAny(snap["bills_fetched_at"]))
		}
		if fetchedAt <= 0 {
			fetchedAt = now.Unix() - 3600
		}
		if !p.hasUsageSince(ctx, acc.AccountID, fetchedAt) {
			continue
		}
		p.pollAccountBills(ctx, acc.AccountID)
	}
}
