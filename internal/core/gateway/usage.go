package gateway

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"net/http"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/many-mouth/many-mouth/internal/core/credit"
	"github.com/many-mouth/many-mouth/internal/core/model"
	"github.com/many-mouth/many-mouth/internal/core/provider"
)

const usageEventLimit = 200000

// 估算公式初值：积分 = 倍率 × (未缓存输入×a + 缓存输入×b + 输出×c) × 1e-6。
var estimateDefaults = map[string]float64{"a": 570.0, "b": 14.0, "c": 1600.0}

const estimateCoefSetting = "billing:estimate_coef"

type usageRecord struct {
	RequestID               string
	APIKeyID                string
	AccountID               string
	Provider                string
	Model                   string
	Endpoint                string
	Status                  int
	PromptTokens            int
	CompletionTokens        int
	TotalTokens             int
	CachedTokens            int
	Credits                 float64
	CreditsKnown            bool
	FirstToken              int
	LatencyMS               int
	Error                   string
	SourceIP                string
	Client                  string
	Reasoning               string
	ToolCalls               int
	ToolsUsed               bool
	Transport               string
	Truncated               bool
	ContextWindow           int
	ContextCompacted        bool
	ContextGatewayCompacted bool
	ContextTrimmed          bool
	ConversationKey         string
	EstimateFailure         bool
	ProducedChars           int
	pendingRemoved          bool
}

func truncateStr(value string, limit int) string {
	if limit <= 0 || utf8.RuneCountInString(value) <= limit {
		return value
	}
	return string([]rune(value)[:limit])
}

var usageCloseTimeout = 5 * time.Second

const backgroundCloseTimeout = 2 * time.Second

const (
	usageBatchSize        = 64
	usageFlushInterval    = 50 * time.Millisecond
	usageWriteTimeout     = 10 * time.Second
	usageRetryInitial     = 100 * time.Millisecond
	usageRetryMax         = 2 * time.Second
	usageFallbackTimeout  = 2 * time.Second
	usageTrimInterval     = 60 * time.Second
	usageTrimEveryRecords = 1000
	usageEventInsertSQL   = "INSERT INTO usage_events(request_id, api_key_id, account_id, provider, model, endpoint, status, " +
		"prompt_tokens, completion_tokens, total_tokens, first_token_ms, latency_ms, error, " +
		"source_ip, client, reasoning_effort, context_window, cached_tokens, credits, " +
		"conversation_key, tools_used, tool_calls, transport, truncated, billing_ok, billing_type, context_compacted, " +
		"context_gateway_compacted, context_trimmed, created_at) " +
		"VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"
	usageDailyUpdateSQL = "UPDATE usage_daily SET requests = requests + ?, errors = errors + ?, " +
		"prompt_tokens = prompt_tokens + ?, completion_tokens = completion_tokens + ?, " +
		"total_tokens = total_tokens + ?, cached_tokens = cached_tokens + ?, credits = credits + ?, " +
		"billed_cached = billed_cached + ?, billed_prompt = billed_prompt + ?, billed_count = billed_count + ?, " +
		"first_token_total = first_token_total + ?, first_token_count = first_token_count + ?, " +
		"generation_ms = generation_ms + ?, generation_tokens = generation_tokens + ?, " +
		"updated_at = ? WHERE day = ? AND provider = ?"
)

type usageDailyAgg struct {
	provider         string
	requests         int64
	errors           int64
	promptTokens     int64
	completionTokens int64
	totalTokens      int64
	cachedTokens     int64
	credits          float64
	billedCached     int64
	billedPrompt     int64
	billedCount      int64
	firstTokenTotal  int64
	firstTokenCount  int64
	generationMs     int64
	generationTokens int64
	updatedAt        int64
}

type usageKeyAgg struct {
	usedTokens   int64
	usedRequests int64
	updatedAt    int64
}

type pendingKeyUsage struct {
	tokens   int64
	requests int64
}

func usageTotalTokens(rec usageRecord) int64 {
	total := rec.TotalTokens
	if total == 0 {
		total = rec.PromptTokens + rec.CompletionTokens
	}
	if total < 0 {
		total = 0
	}
	return int64(total)
}

func (g *Gateway) addPendingUsageLocked(rec usageRecord) {
	if rec.APIKeyID == "" {
		return
	}
	if g.usagePending == nil {
		g.usagePending = map[string]*pendingKeyUsage{}
	}
	entry := g.usagePending[rec.APIKeyID]
	if entry == nil {
		entry = &pendingKeyUsage{}
		g.usagePending[rec.APIKeyID] = entry
	}
	entry.tokens += usageTotalTokens(rec)
	entry.requests++
}

func (g *Gateway) removePendingBatch(records []usageRecord) {
	if g == nil || len(records) == 0 {
		return
	}
	g.usageMu.Lock()
	defer g.usageMu.Unlock()
	for _, rec := range records {
		if rec.APIKeyID == "" || rec.pendingRemoved {
			continue
		}
		entry := g.usagePending[rec.APIKeyID]
		if entry == nil {
			continue
		}
		entry.tokens -= usageTotalTokens(rec)
		entry.requests--
		if entry.tokens < 0 {
			entry.tokens = 0
		}
		if entry.requests < 0 {
			entry.requests = 0
		}
		if entry.tokens == 0 && entry.requests == 0 {
			delete(g.usagePending, rec.APIKeyID)
		}
	}
}

func (g *Gateway) pendingUsageFor(keyID string) (int64, int64) {
	if g == nil || keyID == "" {
		return 0, 0
	}
	g.usageMu.Lock()
	defer g.usageMu.Unlock()
	if entry := g.usagePending[keyID]; entry != nil {
		return entry.tokens, entry.requests
	}
	return 0, 0
}

func (g *Gateway) startUsageWorkerLocked() {
	if g.usageStarted {
		return
	}
	notify := make(chan struct{}, 1)
	stop := make(chan struct{})
	done := make(chan struct{})
	if !g.runBackground(func(context.Context) { g.usageWorker(notify, stop, done) }) {
		return
	}
	g.usageNotify = notify
	g.usageStop = stop
	g.usageDone = done
	g.usageStarted = true
}

// ensureUsageWorker 惰性启动批量写入 worker；网关已关闭时返回 false。
func (g *Gateway) ensureUsageWorker() bool {
	if g == nil || g.db == nil || g.db.Write() == nil {
		return false
	}
	g.usageMu.Lock()
	defer g.usageMu.Unlock()
	if g.usageClosed {
		return false
	}
	g.startUsageWorkerLocked()
	return true
}

// recordUsage 快速异步入队，由单个 worker 按时间/批量阈值聚合后一个事务提交。
// 队列为无界 slice，入队绝不阻塞请求路径，也绝不在 handler 内同步写库。
func (g *Gateway) recordUsage(rec usageRecord) {
	if g == nil || g.db == nil || g.db.Write() == nil {
		return
	}
	g.usageMu.Lock()
	if !g.usageStarted && !g.usageClosed {
		g.startUsageWorkerLocked()
	}
	if g.usageStarted && !g.usageClosed {
		g.usageQueue = append(g.usageQueue, rec)
		g.addPendingUsageLocked(rec)
		notify := g.usageNotify
		g.usageMu.Unlock()
		select {
		case notify <- struct{}{}:
		default:
		}
		return
	}
	// 关闭阶段兜底：异步 worker 已停止，保留同步单条写入以兼容已有行为。
	g.addPendingUsageLocked(rec)
	g.usageMu.Unlock()
	g.writeUsageFallback(rec)
}

func (g *Gateway) writeUsageFallback(rec usageRecord) {
	if g == nil || g.db == nil || g.db.Write() == nil {
		return
	}
	records := []usageRecord{rec}
	if err := g.writeUsageBatchSafe(records, usageFallbackTimeout); err != nil {
		log.Printf("usage: fallback write failed: %v", err)
		return
	}
	g.removePendingBatch(records)
}

func (g *Gateway) popUsageQueueLocked(limit int) []usageRecord {
	if limit <= 0 || len(g.usageQueue) == 0 {
		return nil
	}
	n := limit
	if n > len(g.usageQueue) {
		n = len(g.usageQueue)
	}
	out := make([]usageRecord, n)
	copy(out, g.usageQueue[:n])
	g.usageQueue = g.usageQueue[n:]
	if len(g.usageQueue) == 0 {
		g.usageQueue = nil
	}
	return out
}

// flushUsageBatchWithRetry 写入一批记录，失败时保留原批次并按退避重试直到成功；
// 关闭阶段超过截止时间则放弃并记录失败。
func (g *Gateway) flushUsageBatchWithRetry(records []usageRecord, closeDeadline time.Time) bool {
	backoff := usageRetryInitial
	attempt := 0
	for {
		attempt++
		timeout := usageWriteTimeout
		if !closeDeadline.IsZero() {
			remaining := time.Until(closeDeadline)
			if remaining <= 0 {
				log.Printf("usage: close deadline reached before writing %d records", len(records))
				return false
			}
			if remaining < timeout {
				timeout = remaining
			}
		}
		err := g.writeUsageBatchSafe(records, timeout)
		if err == nil {
			return true
		}
		if g.metrics != nil {
			g.metrics.UsageWriteFailures.Add(1)
		}
		log.Printf("usage: batch write failed (attempt=%d records=%d): %v", attempt, len(records), err)
		if !closeDeadline.IsZero() && !time.Now().Before(closeDeadline) {
			log.Printf("usage: giving up on %d records after close deadline", len(records))
			return false
		}
		wait := backoff
		if !closeDeadline.IsZero() {
			remaining := time.Until(closeDeadline)
			if remaining <= 0 {
				log.Printf("usage: giving up on %d records after close deadline", len(records))
				return false
			}
			if remaining < wait {
				wait = remaining
			}
		}
		timer := time.NewTimer(wait)
		if closeDeadline.IsZero() {
			select {
			case <-timer.C:
			case <-g.usageStop:
				timer.Stop()
				closeDeadline = time.Now().Add(usageCloseTimeout)
			}
		} else {
			<-timer.C
		}
		if backoff < usageRetryMax {
			backoff *= 2
			if backoff > usageRetryMax {
				backoff = usageRetryMax
			}
		}
	}
}

// usageWorker 聚合队列中的用量记录并批量写入。
func (g *Gateway) usageWorker(notify <-chan struct{}, stop <-chan struct{}, done chan<- struct{}) {
	defer close(done)
	ticker := time.NewTicker(usageFlushInterval)
	defer ticker.Stop()
	batch := make([]usageRecord, 0, usageBatchSize)
	recordsSinceTrim := 0
	lastTrim := time.Now()
	var closeDeadline time.Time
	maybeTrim := func() {
		if recordsSinceTrim >= usageTrimEveryRecords || time.Since(lastTrim) >= usageTrimInterval {
			g.trimUsageEvents()
			recordsSinceTrim = 0
			lastTrim = time.Now()
		}
	}
	flush := func(closeMode bool) bool {
		if len(batch) == 0 {
			return true
		}
		deadline := time.Time{}
		if !closeDeadline.IsZero() {
			deadline = closeDeadline
		} else if closeMode {
			closeDeadline = time.Now().Add(usageCloseTimeout)
			deadline = closeDeadline
		}
		if !g.flushUsageBatchWithRetry(batch, deadline) {
			if g.metrics != nil {
				g.metrics.UsageRecordsDropped.Add(int64(len(batch)))
			}
			log.Printf("usage: dropping %d records after close timeout", len(batch))
			return false
		}
		g.removePendingBatch(batch)
		recordsSinceTrim += len(batch)
		batch = batch[:0]
		if !closeMode {
			maybeTrim()
		}
		return true
	}
	for {
		select {
		case <-stop:
			if closeDeadline.IsZero() {
				closeDeadline = time.Now().Add(usageCloseTimeout)
			}
			for {
				g.usageMu.Lock()
				items := g.popUsageQueueLocked(usageBatchSize - len(batch))
				g.usageMu.Unlock()
				batch = append(batch, items...)
				if len(batch) >= usageBatchSize {
					if !flush(true) {
						return
					}
					continue
				}
				if len(items) == 0 {
					if len(batch) > 0 {
						_ = flush(true)
					}
					return
				}
			}
		case <-notify:
			for {
				g.usageMu.Lock()
				items := g.popUsageQueueLocked(usageBatchSize - len(batch))
				empty := len(g.usageQueue) == 0
				g.usageMu.Unlock()
				batch = append(batch, items...)
				if len(batch) >= usageBatchSize {
					if !flush(false) {
						return
					}
					continue
				}
				if empty || len(items) == 0 {
					break
				}
			}
		case <-ticker.C:
			if len(batch) > 0 {
				if !flush(false) {
					return
				}
			} else {
				maybeTrim()
			}
		}
	}
}

// writeUsageBatch 在单个事务内写入一批用量记录，按天/按 Key 聚合后续更新。
func (g *Gateway) writeUsageBatch(records []usageRecord) error {
	return g.writeUsageBatchTimeout(records, usageWriteTimeout)
}

func (g *Gateway) writeUsageBatchTimeout(records []usageRecord, timeout time.Duration) error {
	if g == nil || len(records) == 0 {
		return nil
	}
	if g.usageWriteHook != nil {
		return g.usageWriteHook(records)
	}
	return g.writeUsageBatchDB(records, timeout)
}

func (g *Gateway) writeUsageBatchSafe(records []usageRecord, timeout time.Duration) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = fmt.Errorf("usage write panic: %v", rec)
		}
	}()
	return g.writeUsageBatchTimeout(records, timeout)
}

func (g *Gateway) writeUsageBatchDB(records []usageRecord, timeout time.Duration) error {
	if g == nil || g.db == nil || len(records) == 0 {
		return nil
	}
	db := g.db.Write()
	if db == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var exhaustedPairs [][2]string
	exhaustedSeen := map[string]struct{}{}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	insertStmt, err := tx.PrepareContext(ctx, usageEventInsertSQL)
	if err != nil {
		return err
	}
	defer insertStmt.Close()

	daily := map[string]*usageDailyAgg{}
	keys := map[string]*usageKeyAgg{}
	var estimateFailures []usageRecord
	for _, rec := range records {
		now := time.Now().Unix()
		total := rec.TotalTokens
		if total == 0 {
			total = rec.PromptTokens + rec.CompletionTokens
		}
		cached := rec.CachedTokens
		if rec.PromptTokens > 0 {
			if cached < 0 {
				cached = 0
			}
			if cached > rec.PromptTokens {
				cached = rec.PromptTokens
			}
		}
		provider := strings.ToLower(strings.TrimSpace(rec.Provider))
		if provider == "" {
			provider = "trae"
		}
		credits := 0.0
		billingOK := 0
		billingType := "unknown"
		if rec.CreditsKnown {
			credits = round4(rec.Credits)
			if credits < 0 {
				credits = 0
			}
			billingOK = 1
			billingType = "bill"
		}
		if _, err := insertStmt.ExecContext(ctx,
			rec.RequestID, rec.APIKeyID, rec.AccountID, provider, rec.Model, rec.Endpoint, rec.Status,
			rec.PromptTokens, rec.CompletionTokens, total, rec.FirstToken, rec.LatencyMS,
			truncateStr(rec.Error, 1000), truncateStr(rec.SourceIP, 64), truncateStr(rec.Client, 64),
			truncateStr(rec.Reasoning, 32), rec.ContextWindow, cached, credits, truncateStr(rec.ConversationKey, 200),
			boolInt(rec.ToolsUsed), rec.ToolCalls, truncateStr(rec.Transport, 16), boolInt(rec.Truncated),
			billingOK, billingType, boolInt(rec.ContextCompacted), boolInt(rec.ContextGatewayCompacted), boolInt(rec.ContextTrimmed), now,
		); err != nil {
			return err
		}
		day := time.Unix(now, 0).Format("2006-01-02")
		ft := rec.FirstToken
		if ft < 0 {
			ft = 0
		}
		dailyKey := day + "|" + provider
		agg := daily[dailyKey]
		if agg == nil {
			agg = &usageDailyAgg{provider: provider}
			daily[dailyKey] = agg
		}
		agg.requests++
		if rec.Status >= http.StatusBadRequest {
			agg.errors++
		}
		agg.promptTokens += int64(rec.PromptTokens)
		agg.completionTokens += int64(rec.CompletionTokens)
		agg.totalTokens += int64(total)
		agg.cachedTokens += int64(cached)
		agg.credits += credits
		if billingOK == 1 && rec.PromptTokens > 0 {
			agg.billedCached += int64(cached)
			agg.billedPrompt += int64(rec.PromptTokens)
			agg.billedCount++
		}
		if ft > 0 {
			agg.firstTokenTotal += int64(ft)
			agg.firstTokenCount++
		}
		if rec.Status >= http.StatusOK && rec.Status < http.StatusBadRequest && rec.CompletionTokens > 0 {
			genMs := 0
			if rec.LatencyMS > 0 {
				if rec.FirstToken > 0 && rec.LatencyMS > rec.FirstToken {
					genMs = rec.LatencyMS - rec.FirstToken
				} else {
					genMs = rec.LatencyMS
				}
			}
			if genMs > 0 {
				agg.generationMs += int64(genMs)
				agg.generationTokens += int64(rec.CompletionTokens)
			}
		}
		agg.updatedAt = now
		if rec.APIKeyID != "" {
			keyAgg := keys[rec.APIKeyID]
			if keyAgg == nil {
				keyAgg = &usageKeyAgg{}
				keys[rec.APIKeyID] = keyAgg
			}
			keyAgg.usedTokens += int64(total)
			keyAgg.usedRequests++
			keyAgg.updatedAt = now
		}
		if rec.EstimateFailure && estimateAppliesTo(rec.Provider, rec.AccountID) {
			estimateFailures = append(estimateFailures, rec)
		}
		if billingOK == 1 && credits > 0 && rec.AccountID != "" {
			if err := credit.DebitTx(ctx, tx, provider, rec.AccountID, credits, rec.RequestID); err != nil {
				return err
			}
			if avail, calibrated, err := credit.SnapshotAvailableTx(ctx, tx, provider, rec.AccountID); err == nil && calibrated && avail <= 0 {
				if _, seen := exhaustedSeen[provider+"|"+rec.AccountID]; !seen {
					exhaustedSeen[provider+"|"+rec.AccountID] = struct{}{}
					exhaustedPairs = append(exhaustedPairs, [2]string{provider, rec.AccountID})
				}
			}
		}
	}

	for key, agg := range daily {
		day := key[:strings.LastIndexByte(key, '|')]
		if _, err := tx.ExecContext(ctx,
			"INSERT OR IGNORE INTO usage_daily(day, provider, updated_at) VALUES(?, ?, ?)", day, agg.provider, agg.updatedAt); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, usageDailyUpdateSQL,
			agg.requests, agg.errors, agg.promptTokens, agg.completionTokens,
			agg.totalTokens, agg.cachedTokens, agg.credits,
			agg.billedCached, agg.billedPrompt, agg.billedCount,
			agg.firstTokenTotal, agg.firstTokenCount, agg.generationMs, agg.generationTokens, agg.updatedAt, day, agg.provider); err != nil {
			return err
		}
	}
	for keyID, agg := range keys {
		if _, err := tx.ExecContext(ctx,
			"UPDATE api_keys SET used_tokens = used_tokens + ?, used_requests = used_requests + ?, "+
				"last_used_at = ?, updated_at = ? WHERE id = ?",
			agg.usedTokens, agg.usedRequests, agg.updatedAt, agg.updatedAt, keyID); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	g.markCreditExhaustedAccounts(exhaustedPairs)
	// 事务已提交，先从 pending 扣减再估算补账，避免 used 已更新但 pending 未清导致重复计数。
	g.removePendingBatch(records)
	for i := range records {
		records[i].pendingRemoved = true
	}

	// 估算补账依赖刚插入的行，提交后再单独处理（低频，失败/中断请求才触发）。
	for _, rec := range estimateFailures {
		ectx, ecancel := context.WithTimeout(context.Background(), 5*time.Second)
		g.estimateFailedBilling(ectx, db, rec.RequestID, rec.AccountID, rec.Model, rec.ProducedChars)
		ecancel()
	}
	return nil
}

// trimUsageEvents 保留最近 usageEventLimit 条已结算调用日志；
// 尚未回灌账单的 unknown 行保留到超过账单窗口与安全余量后才允许清理。
func (g *Gateway) markCreditExhaustedAccounts(pairs [][2]string) {
	if g == nil || g.reg == nil || len(pairs) == 0 {
		return
	}
	for _, pair := range pairs {
		prov, ok := g.reg.Get(pair[0])
		if !ok {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		provider.MarkSnapshotCreditExhausted(ctx, prov, pair[1])
		cancel()
	}
}

func (g *Gateway) trimUsageEvents() {
	if g == nil || g.db == nil || g.db.Write() == nil {
		return
	}
	unknownRetention := int64(3600)
	if g.cfg != nil {
		if window := int64(g.cfg.BillingWindowSeconds); window > 0 && window+300 > unknownRetention {
			unknownRetention = window + 300
		}
	}
	unknownCutoff := time.Now().Unix() - unknownRetention
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _ = g.db.Write().ExecContext(ctx,
		"DELETE FROM usage_events WHERE "+
			"(billing_type <> 'unknown' AND id <= ("+
			"SELECT id FROM usage_events WHERE billing_type <> 'unknown' ORDER BY id DESC LIMIT 1 OFFSET ?)) "+
			"OR (billing_type = 'unknown' AND created_at < ?)", usageEventLimit, unknownCutoff)
}

// Close 停止账单扫描循环、用量写入 worker 与所有后台补账/记账协程，
// 并在超时内排空队列，供进程优雅退出调用。重复调用也会等待已注册任务退出。
func (g *Gateway) Close() {
	if g == nil {
		return
	}
	// 先标记关闭并取消生命周期 context，让 scheduleBilling/attachBilling 重试/recordKeyUsage 感知退出。
	g.lifeMu.Lock()
	if !g.lifeClosed {
		g.lifeClosed = true
		if g.lifeCancel != nil {
			g.lifeCancel()
		}
	}
	g.lifeMu.Unlock()

	// 停止 billingLoop，避免关闭过程中继续扫描/补账写库。
	g.billingMu.Lock()
	if !g.billingClosed {
		g.billingClosed = true
		stop := g.billingStop
		if stop != nil {
			close(stop)
		}
	}
	billingDone := g.billingDone
	g.billingMu.Unlock()
	if billingDone != nil {
		select {
		case <-billingDone:
		case <-time.After(2 * time.Second):
			log.Printf("billing: close timed out waiting for billing loop")
		}
	}

	// 停止 usage worker 并排空队列。
	g.usageMu.Lock()
	if !g.usageClosed {
		g.usageClosed = true
		if stop := g.usageStop; stop != nil {
			close(stop)
		}
	}
	usageDone := g.usageDone
	g.usageMu.Unlock()
	if usageDone != nil {
		closeWait := usageCloseTimeout
		if usageWriteTimeout > closeWait {
			closeWait = usageWriteTimeout
		}
		select {
		case <-usageDone:
		case <-time.After(closeWait + time.Second):
			log.Printf("usage: close timed out waiting for worker to drain queue")
		}
	}

	// 等待所有后台一次性任务退出（第二次 Close 也等待同一 done）。
	g.waitBackgroundTasks(backgroundCloseTimeout)
}

// estimateFailedBilling 为已产生内容但失败/中断的请求按估算补账，
// 参考 openai_routes.py charge_failed_request。
func (g *Gateway) estimateFailedBilling(ctx context.Context, db *sql.DB, requestID, accountID, modelName string, producedChars int) {
	if db == nil || requestID == "" || accountID == "" {
		return
	}
	row, err := queryRowMap(db,
		"SELECT prompt_tokens, completion_tokens FROM usage_events WHERE request_id = ? ORDER BY id DESC LIMIT 1", requestID)
	if err != nil {
		return
	}
	prompt := int(asInt64(row["prompt_tokens"]))
	completion := int(asInt64(row["completion_tokens"]))
	if prompt <= 0 {
		if avgRow, avgErr := queryRowMap(db,
			"SELECT AVG(prompt_tokens) AS avg_prompt FROM ("+
				"SELECT prompt_tokens FROM usage_events WHERE account_id = ? "+
				"AND status = 200 AND prompt_tokens > 0 ORDER BY id DESC LIMIT 20)", accountID); avgErr == nil {
			prompt = int(asFloat(avgRow["avg_prompt"]))
		}
	}
	if completion <= 0 && producedChars > 0 {
		completion = producedChars / 4
	}
	if prompt <= 0 {
		return
	}
	cached, credits := estimateCreditsFor(ctx, db, accountID, prompt, modelName, completion, nil)
	if credits <= 0 {
		return
	}
	// 可能发生在 Close 排空 usage worker 期间，允许同步补账但不再调度后台重试。
	g.attachBillingInternal(ctx, requestID, cached, credits, true, true)
}

// estimateAppliesTo 判断一条请求是否参与本地积分估算，provider 为空时按 trae 处理。
// xhx 的积分由真实账单回写；buddy 的积分以同步快照为准，两端都不走本地估算。
func estimateAppliesTo(provider, accountID string) bool {
	_ = accountID
	provider = strings.ToLower(strings.TrimSpace(provider))
	if provider == "" {
		provider = "trae"
	}
	return provider != "xhx" && provider != "buddy"
}

// estimateAppliesSQL 是 estimateAppliesTo 的 SQL 写法。
const estimateAppliesSQL = "COALESCE(NULLIF(provider,''),'trae') NOT IN ('xhx','buddy')"

func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

// addPendingKeyRequest 把尚未落库的 Key 请求次数计入 pending，避免在途与落库间隙漏算配额。
func (g *Gateway) addPendingKeyRequest(keyID string) {
	if g == nil || keyID == "" {
		return
	}
	g.usageMu.Lock()
	defer g.usageMu.Unlock()
	if g.usagePending == nil {
		g.usagePending = map[string]*pendingKeyUsage{}
	}
	entry := g.usagePending[keyID]
	if entry == nil {
		entry = &pendingKeyUsage{}
		g.usagePending[keyID] = entry
	}
	entry.requests++
}

func (g *Gateway) removePendingKeyRequest(keyID string) {
	if g == nil || keyID == "" {
		return
	}
	g.usageMu.Lock()
	defer g.usageMu.Unlock()
	entry := g.usagePending[keyID]
	if entry == nil {
		return
	}
	entry.requests--
	if entry.tokens <= 0 && entry.requests <= 0 {
		delete(g.usagePending, keyID)
	}
}

// recordKeyUsage 媒体接口只累计请求次数。
func (g *Gateway) recordKeyUsage(apiKeyID string) {
	if apiKeyID == "" || g.db == nil {
		return
	}
	g.addPendingKeyRequest(apiKeyID)
	started := g.runBackground(func(lifeCtx context.Context) {
		defer g.removePendingKeyRequest(apiKeyID)
		ctx, cancel := context.WithTimeout(lifeCtx, 5*time.Second)
		defer cancel()
		db := g.db.Write()
		if db == nil {
			return
		}
		now := time.Now().Unix()
		_, _ = db.ExecContext(ctx,
			"UPDATE api_keys SET used_requests = used_requests + 1, last_used_at = ?, updated_at = ? WHERE id = ?",
			now, now, apiKeyID)
	})
	if !started {
		g.removePendingKeyRequest(apiKeyID)
	}
}

var (
	attachBillingRetryTimeout  = 3 * time.Second
	attachBillingRetryInterval = 100 * time.Millisecond
)

type attachBillingParams struct {
	cachedTokens int
	credits      float64
	estimated    bool
}

type attachBillingRetryEntry struct {
	params attachBillingParams
}

// attachBilling 将账单结果补写到用量记录并同步每日汇总。
// 若 usage_events 行尚未落库（记账队列稍后才写入），异步短重试而不阻塞调用方。
func (g *Gateway) attachBilling(ctx context.Context, requestID string, cachedTokens int, credits float64, estimated bool) {
	g.attachBillingInternal(ctx, requestID, cachedTokens, credits, estimated, false)
}

// attachBillingInternal 允许关闭排空阶段由 usage worker 同步补账；普通路径在 Close 后直接忽略。
func (g *Gateway) attachBillingInternal(ctx context.Context, requestID string, cachedTokens int, credits float64, estimated bool, allowDuringClose bool) {
	if requestID == "" || g.db == nil || g.db.Write() == nil {
		return
	}
	lifeCtx, open := g.lifecycleContext()
	if !open && !allowDuringClose {
		return
	}
	if ctx == nil {
		if open {
			ctx = lifeCtx
		} else {
			ctx = context.Background()
		}
	} else if open {
		combined, cancel := context.WithCancel(ctx)
		stop := context.AfterFunc(lifeCtx, cancel)
		defer func() {
			stop()
			cancel()
		}()
		ctx = combined
	}
	err := g.applyBilling(ctx, requestID, cachedTokens, credits, estimated)
	if err == nil {
		g.clearAttachBillingRetry(requestID)
		return
	}
	if errors.Is(err, sql.ErrNoRows) {
		if !open {
			return
		}
		g.scheduleAttachBillingRetry(attachBillingParams{cachedTokens: cachedTokens, credits: credits, estimated: estimated}, requestID)
		return
	}
	if lifeCtx != nil && lifeCtx.Err() != nil {
		// 关闭取消导致的失败无需告警/重试。
		return
	}
	log.Printf("attachBilling: update failed request_id=%s: %v", requestID, err)
}

func (g *Gateway) applyBilling(ctx context.Context, requestID string, cachedTokens int, credits float64, estimated bool) error {
	if requestID == "" || g.db == nil || g.db.Write() == nil {
		return sql.ErrNoRows
	}
	if ctx == nil {
		ctx = context.Background()
	}
	db := g.db.Write()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	row, err := queryRowMapContext(ctx, tx,
		"SELECT date(created_at, 'unixepoch', 'localtime') AS day, account_id, provider, prompt_tokens, cached_tokens, credits, billing_ok FROM usage_events WHERE request_id = ? ORDER BY id DESC LIMIT 1", requestID)
	if err != nil {
		return err
	}
	day := asString(row["day"])
	accountID := asString(row["account_id"])
	providerID := asString(row["provider"])
	provider := strings.ToLower(strings.TrimSpace(providerID))
	if provider == "" {
		provider = "trae"
	}
	prompt := int(asInt64(row["prompt_tokens"]))
	oldCached := int(asInt64(row["cached_tokens"]))
	oldCredits := asFloat(row["credits"])
	wasBilled := asBool(row["billing_ok"])
	newCached := cachedTokens
	if prompt > 0 && newCached > prompt {
		newCached = prompt
	}
	newCredits := credits
	deltaCached := newCached - oldCached
	deltaCredits := newCredits - oldCredits
	billingOK := 1
	billingType := "bill"
	if estimated {
		billingOK = 0
		billingType = "estimated"
	}
	if _, err := tx.ExecContext(ctx,
		"UPDATE usage_events SET cached_tokens = ?, credits = ?, billing_ok = ?, billing_type = ? WHERE request_id = ?",
		newCached, newCredits, billingOK, billingType, requestID); err != nil {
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
	if _, err := tx.ExecContext(ctx, "INSERT OR IGNORE INTO usage_daily(day, provider, updated_at) VALUES(?, ?, ?)", day, provider, now); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		"UPDATE usage_daily SET cached_tokens = cached_tokens + ?, credits = credits + ?, "+
			"billed_cached = billed_cached + ?, billed_prompt = billed_prompt + ?, "+
			"billed_count = billed_count + ?, updated_at = ? WHERE day = ? AND provider = ?",
		deltaCached, deltaCredits, billedCached, billedPrompt, billedCount, now, day, provider); err != nil {
		return err
	}
	exhausted := false
	if deltaCredits > 0 && accountID != "" {
		if err := credit.DebitTx(ctx, tx, providerID, accountID, deltaCredits, requestID); err != nil {
			return err
		}
		if avail, calibrated, err := credit.SnapshotAvailableTx(ctx, tx, provider, accountID); err == nil && calibrated && avail <= 0 {
			exhausted = true
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if exhausted {
		g.markCreditExhaustedAccounts([][2]string{{provider, accountID}})
	}
	return nil
}

func (g *Gateway) clearAttachBillingRetry(requestID string) {
	g.attachRetryMu.Lock()
	if g.attachRetrying != nil {
		delete(g.attachRetrying, requestID)
	}
	g.attachRetryMu.Unlock()
}

func (g *Gateway) scheduleAttachBillingRetry(params attachBillingParams, requestID string) {
	if _, open := g.lifecycleContext(); !open {
		return
	}
	timeout := attachBillingRetryTimeout
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	interval := attachBillingRetryInterval
	if interval <= 0 {
		interval = 50 * time.Millisecond
	}
	entry := &attachBillingRetryEntry{params: params}
	g.attachRetryMu.Lock()
	if g.attachRetrying == nil {
		g.attachRetrying = map[string]*attachBillingRetryEntry{}
	}
	if existing := g.attachRetrying[requestID]; existing != nil {
		// 已有重试协程在等待，更新为最新参数即可，避免重复注入。
		existing.params = params
		g.attachRetryMu.Unlock()
		return
	}
	g.attachRetrying[requestID] = entry
	g.attachRetryMu.Unlock()
	if !g.runBackground(func(ctx context.Context) {
		g.runAttachBillingRetry(ctx, requestID, entry, timeout, interval)
	}) {
		g.attachRetryMu.Lock()
		if g.attachRetrying[requestID] == entry {
			delete(g.attachRetrying, requestID)
		}
		g.attachRetryMu.Unlock()
	}
}

func (g *Gateway) runAttachBillingRetry(ctx context.Context, requestID string, entry *attachBillingRetryEntry, timeout, interval time.Duration) {
	defer func() {
		g.attachRetryMu.Lock()
		// 仅当 map 中仍是本次条目时才删除，避免旧协程吞掉期间新建/更新的条目。
		if g.attachRetrying[requestID] == entry {
			delete(g.attachRetrying, requestID)
		}
		g.attachRetryMu.Unlock()
	}()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			break
		}
		wait := interval
		if wait > remaining {
			wait = remaining
		}
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return
		}
		g.attachRetryMu.Lock()
		latest := g.attachRetrying[requestID]
		if latest != entry {
			g.attachRetryMu.Unlock()
			return
		}
		params := latest.params
		g.attachRetryMu.Unlock()
		attemptCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := g.applyBilling(attemptCtx, requestID, params.cachedTokens, params.credits, params.estimated)
		cancel()
		if err == nil {
			return
		}
		if ctx.Err() != nil {
			return
		}
		lastErr = err
		if time.Now().After(deadline) {
			break
		}
	}
	if ctx.Err() == nil {
		log.Printf("attachBilling: giving up on request_id=%s after %s: %v", requestID, timeout, lastErr)
	}
}

// --- 积分估算与校准 ---

func round4(v float64) float64 { return math.Round(v*10000) / 10000 }

type usageQuerier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// modelCosts 读取目录快照里的模型倍率（config_name 小写 → usage_cost 最大值）。
func modelCosts(ctx context.Context, db usageQuerier) map[string]float64 {
	costs := map[string]float64{}
	if db == nil {
		return costs
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var payload string
	if err := db.QueryRowContext(ctx, "SELECT payload FROM model_catalog_snapshot WHERE scope = 'ide'").Scan(&payload); err != nil {
		return costs
	}
	var parsed map[string]any
	if json.Unmarshal([]byte(payload), &parsed) != nil {
		return costs
	}
	groups, _ := parsed["groups"].(map[string]any)
	for _, rawGroup := range groups {
		group, _ := rawGroup.(map[string]any)
		models, _ := group["models"].([]any)
		for _, rawModel := range models {
			model, _ := rawModel.(map[string]any)
			name := strings.ToLower(strings.TrimSpace(anyString(model["config_name"])))
			if name == "" {
				continue
			}
			if value, ok := model["usage_cost"].(float64); ok {
				if value > costs[name] {
					costs[name] = value
				}
			} else if value, ok := model["usage_cost"].(int); ok {
				if float64(value) > costs[name] {
					costs[name] = float64(value)
				}
			}
		}
	}
	return costs
}

func (g *Gateway) estimateCoefficients() map[string]float64 {
	result := map[string]float64{}
	for k, v := range estimateDefaults {
		result[k] = v
	}
	if g.db == nil {
		return result
	}
	raw, ok, err := g.db.GetSetting(context.Background(), estimateCoefSetting)
	if err != nil || !ok || strings.TrimSpace(raw) == "" {
		return result
	}
	var data map[string]float64
	if json.Unmarshal([]byte(raw), &data) != nil {
		return result
	}
	for key := range result {
		if v, ok := data[key]; ok && v >= 0 {
			result[key] = v
		}
	}
	return result
}

// estimateCreditsFor 无上游订单时估算：积分走账号同模型经验实付单价（不依赖缓存率公式），
// 缓存 token 优先用上游显式上报值，否则参考非反推干净样本的缓存率作展示（不回喂积分）。
func estimateCreditsFor(ctx context.Context, db usageQuerier, accountID string, promptTokens int, modelName string, completionTokens int, cachedTokens *int) (int, float64) {
	if db == nil || promptTokens <= 0 {
		return 0, 0
	}
	if ctx == nil {
		ctx = context.Background()
	}
	cached := 0
	if cachedTokens != nil {
		cached = max(0, min(*cachedTokens, promptTokens))
	} else {
		cached = int(math.Round(float64(promptTokens) * credit.EmpiricalCacheRatio(ctx, db, accountID)))
	}
	if unitPrice := credit.EmpiricalModelUnitPrice(ctx, db, accountID, modelName); unitPrice > 0 {
		return cached, round4(float64(promptTokens) * unitPrice)
	}
	// 无历史实付账单时退回目录公式（cached 仅来自上游显式上报时非零）。
	cost := lookupModelCost(modelCosts(ctx, db), modelName)
	if cost > 0 {
		coef := estimateCoefficientsFromDB(ctx, db)
		uncached := float64(promptTokens - cached)
		completion := float64(max(0, completionTokens))
		credits := cost * (coef["a"]*uncached + coef["b"]*float64(cached) + coef["c"]*completion) * 1e-6
		if credits > 0 {
			return cached, round4(credits)
		}
	}
	return cached, 0
}

// attachProviderRealtimeBilling 请求完成后按后端定价本地估算积分并实时扣减快照。
// xhx 的积分只在真实账单结算后由后端回写，未出账单前保持空值，不做本地估算写入。
func (g *Gateway) attachProviderRealtimeBilling(req *model.ChatRequest, accountID string, usage *model.Usage) {
}

// estimateCreditsForProvider 按后端估算积分，供 Xhx 等非 Trae 后端请求完成后实时扣减快照。
func (g *Gateway) estimateCreditsForProvider(ctx context.Context, accountID, providerID, modelName string, usage *model.Usage) (int, float64) {
	if usage == nil || usage.PromptTokens <= 0 {
		return 0, 0
	}
	providerID = strings.ToLower(strings.TrimSpace(providerID))
	cached := usage.CachedTokens
	if cached < 0 {
		cached = 0
	}
	if cached > usage.PromptTokens {
		cached = usage.PromptTokens
	}
	if providerID == "xhx" {
		if g == nil || g.db == nil {
			return cached, 0
		}
		cost := credit.XhxModelPriceMultiplier(ctx, g.db, modelName)
		if cost <= 0 {
			return cached, 0
		}
		coef := g.estimateCoefficients()
		if g.db != nil && g.db.Read() != nil {
			coef = estimateCoefficientsFromDB(ctx, g.db.Read())
		}
		uncached := float64(usage.PromptTokens - cached)
		completion := float64(usage.CompletionTokens)
		if completion < 0 {
			completion = 0
		}
		credits := cost * (coef["a"]*uncached + coef["b"]*float64(cached) + coef["c"]*completion) * 1e-6
		if credits <= 0 {
			return cached, 0
		}
		return cached, round4(credits)
	}
	if g == nil || g.db == nil || g.db.Read() == nil {
		return cached, 0
	}
	return estimateCreditsFor(ctx, g.db.Read(), accountID, usage.PromptTokens, modelName, usage.CompletionTokens, &cached)
}

// lookupModelCost 按目录 config_name 查倍率，兼容 ide-/solo- 前缀与档位后缀。
func lookupModelCost(costs map[string]float64, modelName string) float64 {
	key := strings.ToLower(strings.TrimSpace(modelName))
	if key == "" {
		return 0
	}
	candidates := []string{key}
	for _, prefix := range []string{"ide-", "solo-", "agent-"} {
		if strings.HasPrefix(key, prefix) {
			candidates = append(candidates, strings.TrimPrefix(key, prefix))
		}
	}
	for _, suffix := range []string{"__max", ":1m", "-1m"} {
		for _, base := range append([]string(nil), candidates...) {
			if strings.HasSuffix(base, suffix) {
				candidates = append(candidates, strings.TrimSuffix(base, suffix))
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

func estimateCoefficientsFromDB(ctx context.Context, db usageQuerier) map[string]float64 {
	result := map[string]float64{}
	for k, v := range estimateDefaults {
		result[k] = v
	}
	if db == nil {
		return result
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var raw string
	if db.QueryRowContext(ctx, "SELECT value FROM settings WHERE key = ?", estimateCoefSetting).Scan(&raw) != nil || raw == "" {
		return result
	}
	var data map[string]float64
	if json.Unmarshal([]byte(raw), &data) != nil {
		return result
	}
	for key := range result {
		if v, ok := data[key]; ok && v >= 0 {
			result[key] = v
		}
	}
	return result
}

// calibrateEstimateCoefficients 用真实账单拟合 a/b/c 并写入 settings。
func (g *Gateway) calibrateEstimateCoefficients(ctx context.Context) map[string]any {
	if g.db == nil || g.db.Read() == nil || g.db.Write() == nil {
		return map[string]any{"updated": false, "rows": 0, "reason": "db unavailable"}
	}
	costs := modelCosts(ctx, g.db.Read())
	rows, err := queryRowsMap(g.db.Read(),
		"SELECT model, prompt_tokens, cached_tokens, completion_tokens, credits "+
			"FROM usage_events WHERE billing_type = 'bill' AND billing_ok = 1 "+
			"AND transport IN ('', 'raw') AND prompt_tokens >= 5000 AND credits > 0 "+
			"ORDER BY id DESC LIMIT ?", 500)
	if err != nil {
		return map[string]any{"updated": false, "rows": 0, "reason": err.Error()}
	}
	type sample struct{ x1, x2, x3, y float64 }
	samples := make([]sample, 0, len(rows))
	for _, row := range rows {
		factor := lookupModelCost(costs, asString(row["model"]))
		if factor <= 0 {
			continue
		}
		prompt := asFloat(row["prompt_tokens"])
		cached := asFloat(row["cached_tokens"])
		if cached > prompt {
			cached = prompt
		}
		output := asFloat(row["completion_tokens"])
		samples = append(samples, sample{factor * (prompt - cached), factor * cached, factor * output, asFloat(row["credits"]) * 1e6})
	}
	if len(samples) < 30 {
		return map[string]any{"updated": false, "rows": len(samples), "reason": "样本不足"}
	}
	var matrix [3][3]float64
	var vector [3]float64
	for _, s := range samples {
		x := [3]float64{s.x1, s.x2, s.x3}
		for i := 0; i < 3; i++ {
			vector[i] += x[i] * s.y
			for j := 0; j < 3; j++ {
				matrix[i][j] += x[i] * x[j]
			}
		}
	}
	var aug [3][4]float64
	for i := 0; i < 3; i++ {
		copy(aug[i][:3], matrix[i][:])
		aug[i][3] = vector[i]
	}
	for col := 0; col < 3; col++ {
		pivot := col
		for r := col + 1; r < 3; r++ {
			if math.Abs(aug[r][col]) > math.Abs(aug[pivot][col]) {
				pivot = r
			}
		}
		aug[col], aug[pivot] = aug[pivot], aug[col]
		if math.Abs(aug[col][col]) < 1e-9 {
			return map[string]any{"updated": false, "rows": len(samples), "reason": "样本不具区分度"}
		}
		for r := 0; r < 3; r++ {
			if r == col {
				continue
			}
			f := aug[r][col] / aug[col][col]
			for c := col; c < 4; c++ {
				aug[r][c] -= f * aug[col][c]
			}
		}
	}
	a := aug[0][3] / aug[0][0]
	b := aug[1][3] / aug[1][1]
	c := aug[2][3] / aug[2][2]
	if a < 50 {
		a = 50
	}
	if a > 5000 {
		a = 5000
	}
	if b < 0 {
		b = 0
	}
	if b > a {
		b = a
	}
	if c < 0 {
		c = 0
	}
	if c > a*20 {
		c = a * 20
	}
	coef := map[string]float64{"a": round4(a), "b": round4(b), "c": round4(c)}
	raw, _ := json.Marshal(coef)
	if err := g.db.SetSetting(ctx, estimateCoefSetting, string(raw)); err != nil {
		return map[string]any{"updated": false, "rows": len(samples), "reason": err.Error()}
	}
	errs := make([]float64, 0, len(samples))
	for _, s := range samples {
		predicted := (coef["a"]*s.x1 + coef["b"]*s.x2 + coef["c"]*s.x3) / 1e6
		actual := s.y / 1e6
		if actual > 0 && predicted > 0 {
			errs = append(errs, math.Abs(predicted-actual)/actual)
		}
	}
	sort.Float64s(errs)
	median := 0.0
	if len(errs) > 0 {
		median = errs[len(errs)/2]
	}
	within20 := 0.0
	if len(errs) > 0 {
		within := 0
		for _, e := range errs {
			if e <= 0.2 {
				within++
			}
		}
		within20 = float64(within) / float64(len(errs))
	}
	return map[string]any{
		"updated": true, "rows": len(samples), "coef": coef,
		"median_error": math.Round(median*1000) / 10,
		"within_20pct": math.Round(within20*1000) / 10,
		"errors":       len(errs),
	}
}

// estimateStaleCredits 兜底：超过窗口仍未结算的成功请求按估算落账。
// 候选读取、条件更新与每日汇总增量写入在同一写事务内完成，避免覆盖真实账单或重复记账。
func (g *Gateway) estimateStaleCredits(ctx context.Context, olderThan int) int {
	if g.db == nil || g.db.Read() == nil || g.db.Write() == nil {
		return 0
	}
	if ctx == nil {
		ctx = context.Background()
	}
	cutoff := time.Now().Unix() - int64(max(0, olderThan))
	db := g.db.Write()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return 0
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx,
		"SELECT id, request_id, account_id, provider, model, prompt_tokens, cached_tokens, "+
			"completion_tokens, credits, date(created_at, 'unixepoch', 'localtime') AS day "+
			"FROM usage_events WHERE billing_type = 'unknown' AND status = 200 "+
			"AND "+estimateAppliesSQL+" "+
			"AND prompt_tokens > 0 AND created_at <= ? ORDER BY id LIMIT ?", cutoff, 500)
	if err != nil {
		return 0
	}
	type staleCandidate struct {
		id               int64
		requestID        string
		accountID        string
		provider         string
		model            string
		promptTokens     int
		cachedTokens     int
		completionTokens int
		credits          float64
		day              string
	}
	var candidates []staleCandidate
	for rows.Next() {
		var row staleCandidate
		if err := rows.Scan(&row.id, &row.requestID, &row.accountID, &row.provider, &row.model, &row.promptTokens, &row.cachedTokens,
			&row.completionTokens, &row.credits, &row.day); err != nil {
			rows.Close()
			return 0
		}
		candidates = append(candidates, row)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0
	}
	rows.Close()

	updated := 0
	var exhaustedPairs [][2]string
	now := time.Now().Unix()
	for _, row := range candidates {
		var cachedPtr *int
		if row.cachedTokens > 0 {
			stored := row.cachedTokens
			cachedPtr = &stored
		}
		cached, credits := estimateCreditsFor(ctx, tx, row.accountID, row.promptTokens, row.model, row.completionTokens, cachedPtr)
		if credits <= 0 {
			continue
		}
		res, err := tx.ExecContext(ctx,
			"UPDATE usage_events SET cached_tokens = ?, credits = ?, billing_type = 'estimated' "+
				"WHERE id = ? AND billing_type = 'unknown'",
			cached, credits, row.id)
		if err != nil {
			return 0
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return 0
		}
		if affected != 1 {
			// 已被 attachBilling 结算或被清理，跳过且不写每日汇总。
			continue
		}
		deltaCredits := credits - row.credits
		deltaCached := int64(cached - row.cachedTokens)
		provider := strings.ToLower(strings.TrimSpace(row.provider))
		if provider == "" {
			provider = "trae"
		}
		if _, err := tx.ExecContext(ctx,
			"INSERT OR IGNORE INTO usage_daily(day, provider, updated_at) VALUES(?, ?, ?)", row.day, provider, now); err != nil {
			return 0
		}
		if _, err := tx.ExecContext(ctx,
			"UPDATE usage_daily SET credits = credits + ?, cached_tokens = cached_tokens + ?, updated_at = ? WHERE day = ? AND provider = ?",
			deltaCredits, deltaCached, now, row.day, provider); err != nil {
			return 0
		}
		if deltaCredits > 0 && row.accountID != "" {
			if err := credit.DebitTx(ctx, tx, row.provider, row.accountID, deltaCredits, row.requestID); err != nil {
				return 0
			}
			if avail, calibrated, err := credit.SnapshotAvailableTx(ctx, tx, provider, row.accountID); err == nil && calibrated && avail <= 0 {
				exhaustedPairs = append(exhaustedPairs, [2]string{provider, row.accountID})
			}
		}
		updated++
	}
	if err := tx.Commit(); err != nil {
		return 0
	}
	g.markCreditExhaustedAccounts(exhaustedPairs)
	return updated
}

// billingLoop 定时扫描过期未结算请求，并每小时校准估算系数。
func (g *Gateway) billingLoop(parent context.Context, stop <-chan struct{}, done chan<- struct{}) {
	defer close(done)
	if g == nil || g.cfg == nil || g.db == nil {
		return
	}
	interval := time.Duration(g.cfg.BillingScanSeconds) * time.Second
	if interval <= 0 {
		interval = 5 * time.Second
	}
	window := g.cfg.BillingWindowSeconds
	if window <= 0 {
		window = 60
	}
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	lastFit := time.Time{}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
		}
		if ctx.Err() != nil {
			return
		}
		scanCtx, cancelScan := context.WithTimeout(ctx, 15*time.Second)
		g.estimateStaleCredits(scanCtx, window)
		cancelScan()
		if ctx.Err() != nil {
			return
		}
		if time.Since(lastFit) >= time.Hour {
			lastFit = time.Now()
			fitCtx, cancelFit := context.WithTimeout(ctx, 30*time.Second)
			g.calibrateEstimateCoefficients(fitCtx)
			cancelFit()
		}
	}
}

// recordMediaUsageOnce 记录媒体任务终态的用量事件（billing_type=observed/unknown/unmetered）。
func (g *Gateway) recordMediaUsageOnce(ctx context.Context, job map[string]any) {
	if g.db == nil || g.db.Read() == nil || g.db.Write() == nil || job == nil {
		return
	}
	jobID := anyString(job["id"])
	if jobID == "" {
		return
	}
	status := anyString(job["status"])
	if status != "succeeded" && status != "failed" {
		return
	}
	if row, err := queryRowMap(g.db.Read(), "SELECT id FROM usage_events WHERE request_id = ? LIMIT 1", jobID); err == nil && row != nil {
		return
	}
	kind := anyString(job["kind"])
	providerID := "trae"
	var mediaCap provider.MediaProvider
	if p, mp, ok := g.mediaProvider(); ok && p != nil {
		providerID = p.ID()
		mediaCap = mp
	}
	endpoint := "/v1/images/generations"
	defaultModel := "seedream_5"
	if mediaCap != nil && strings.TrimSpace(mediaCap.DefaultImageModel()) != "" {
		defaultModel = mediaCap.DefaultImageModel()
	}
	if kind == "video" {
		endpoint = "/v1/videos/generations"
		defaultModel = "doubao-seedance-2-0-mini"
		if mediaCap != nil && strings.TrimSpace(mediaCap.DefaultVideoModel()) != "" {
			defaultModel = mediaCap.DefaultVideoModel()
		}
	}
	modelName := anyString(job["model"])
	if modelName == "" {
		modelName = defaultModel
	}
	code := 200
	errText := ""
	if status == "failed" {
		code = 500
		errText = anyString(job["error"])
	}
	credits := asFloat(job["credits"])
	billingType := anyString(job["billing_type"])
	if billingType == "" {
		billingType = "unknown"
	}
	billingOK := 0
	if credits > 0 && billingType == "observed" {
		billingOK = 1
	}
	if code == 500 {
		billingType = "unknown"
		billingOK = 0
	}
	created := asInt64(job["created_at"])
	finished := asInt64(job["finished_at"])
	latency := 0
	if finished > created && created > 0 {
		latency = int(finished-created) * 1000
	}
	now := time.Now().Unix()
	db := g.db.Write()
	if _, err := db.ExecContext(ctx,
		"INSERT INTO usage_events(request_id, api_key_id, account_id, provider, model, endpoint, status, "+
			"prompt_tokens, completion_tokens, total_tokens, first_token_ms, latency_ms, error, "+
			"source_ip, client, reasoning_effort, context_window, cached_tokens, credits, "+
			"conversation_key, tools_used, tool_calls, transport, truncated, billing_ok, billing_type, created_at) "+
			"VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
		jobID, anyString(job["api_key_id"]), anyString(job["account_id"]), providerID, modelName, endpoint, code,
		0, 0, 0, 0, latency, truncateStr(errText, 1000),
		"", "", "", 0, 0, credits,
		"", 0, 0, "", 0, billingOK, billingType, now); err != nil {
		return
	}
	day := time.Unix(now, 0).Format("2006-01-02")
	_, _ = db.ExecContext(ctx, "INSERT OR IGNORE INTO usage_daily(day, provider, updated_at) VALUES(?, ?, ?)", day, providerID, now)
	errCount := 0
	if code >= 400 {
		errCount = 1
	}
	_, _ = db.ExecContext(ctx,
		"UPDATE usage_daily SET requests = requests + 1, errors = errors + ?, credits = credits + ?, updated_at = ? WHERE day = ? AND provider = ?",
		errCount, credits, now, day, providerID)
}
