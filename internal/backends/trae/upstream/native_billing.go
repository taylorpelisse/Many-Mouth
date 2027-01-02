package upstream

import (
	"context"
	"math"
	"sync"
	"time"

	"github.com/many-mouth/many-mouth/internal/core/config"
)

// NativeBillingZero 是零用量基线。
var NativeBillingZero = map[string]float64{"input_tokens": 0, "cached_tokens": 0, "credits": 0}

// BillingFetch 查询会话累计账单。
type BillingFetch func(ctx context.Context, token, sessionID string) (map[string]float64, bool)

// BillingInject 回灌单轮结算结果：requestID、缓存 token、积分、是否估算、缓存来源标记（cached_inferred）。
type BillingInject func(requestID string, cachedTokens int, credits float64, estimated bool, cachedInferred int)

// BillingEstimate 上游无增量时估算：账号、本轮 prompt、模型 → (缓存 token, 积分)。
type BillingEstimate func(accountID string, promptTokens int, model string, completionTokens, cachedTokens int) (int, float64)

// BillingCachedInfer 在账单没上报缓存命中时，用待结算轮次的 token 与积分增量反推缓存 token；
// prompts/completions 与返回切片一一对应，clean 表示高精度积分且未触发 [0,1] 截断（可作缓存率先验），ok=false 表示不反推。
type BillingCachedInfer func(accountID, model string, prompts, completions []int, credits float64) (vals []int, clean bool, ok bool)

// BillingRound 是一轮请求的计费信息。
type BillingRound struct {
	RequestID        string
	PromptTokens     int
	ReportedPrompt   int
	CostWeight       float64
	CompletionTokens int
	CachedTokens     int
	Baseline         map[string]float64
	registeredAt     time.Time
	recordedAt       time.Time
	recordedSeq      uint64
}

type billingState struct {
	sessionID string
	token     string
	accountID string
	model     string
	rounds    []*BillingRound
	floor     map[string]float64
	updatedAt time.Time
	roundSeq  uint64

	// 已估算轮次的用量偏移：下一次真实 totals 结算时从 delta 中扣除，
	// 避免估算值被真实账单重复计入。
	estimatedInput   float64
	estimatedCached  float64
	estimatedCredits float64
	offsetPending    int

	polling    bool
	idle       bool
	dirty      bool
	closed     bool
	wake       chan struct{}
	stop       chan struct{}
	stopClosed bool
}

type billingInjection struct {
	requestID      string
	cachedTokens   int
	credits        float64
	estimated      bool
	cachedInferred int
}

// NativeBillingTracker 按轮拆分原生会话账单，参考 native_billing.py。
type NativeBillingTracker struct {
	fetch            BillingFetch
	inject           BillingInject
	estimate         BillingEstimate
	infer            BillingCachedInfer
	pollInterval     time.Duration
	settleGrace      time.Duration
	pollTimeout      time.Duration
	fetchTimeout     time.Duration
	pollFetchTimeout time.Duration
	mu               sync.Mutex
	ctx              context.Context
	cancel           context.CancelFunc
	wg               sync.WaitGroup
	closed           bool
	idleTTL          time.Duration
	states           map[string]*billingState
}

// nativeBillingStaleRoundAge 是 Before 登记占位轮次的过期清理窗口。
// 取较长窗口，避免把长时间运行的流式请求误判为 stale 占位。
var nativeBillingStaleRoundAge = time.Hour

// defaultNativeBillingIdleTTL 是会话空闲状态的默认 TTL；结算后保留 floor 防重复计费，
// 仅当会话空闲超过该时长且无在途轮次时回收。该默认值不短于默认原生会话 TTL。
const defaultNativeBillingIdleTTL = 7 * config.Day

func NewNativeBillingTracker(fetch BillingFetch, inject BillingInject, estimate BillingEstimate) *NativeBillingTracker {
	ctx, cancel := context.WithCancel(context.Background())
	return &NativeBillingTracker{
		fetch: fetch, inject: inject, estimate: estimate,
		pollInterval: 5 * time.Second, settleGrace: 12 * time.Second,
		pollTimeout: 60 * time.Second, fetchTimeout: 800 * time.Millisecond,
		pollFetchTimeout: 10 * time.Second, idleTTL: defaultNativeBillingIdleTTL,
		states: map[string]*billingState{},
		ctx:    ctx, cancel: cancel,
	}
}

// SetIntervals 调整轮询间隔与整体等待窗口（对应配置 billing_scan_seconds / billing_window_seconds）。
func (t *NativeBillingTracker) SetIntervals(pollInterval, pollTimeout time.Duration) {
	if t == nil {
		return
	}
	t.mu.Lock()
	if pollInterval > 0 {
		t.pollInterval = pollInterval
	}
	if pollTimeout > 0 {
		t.pollTimeout = pollTimeout
	}
	t.mu.Unlock()
}

// SetCachedInfer 设置账单未报缓存命中时的反推函数。
func (t *NativeBillingTracker) SetCachedInfer(fn BillingCachedInfer) {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.infer = fn
	t.mu.Unlock()
}

// SetIdleTTL 设置已结算会话空闲状态的回收 TTL；非正值回退到安全默认值。
func (t *NativeBillingTracker) SetIdleTTL(ttl time.Duration) {
	if t == nil {
		return
	}
	if ttl <= 0 {
		ttl = defaultNativeBillingIdleTTL
	}
	t.mu.Lock()
	t.idleTTL = ttl
	t.mu.Unlock()
}

// IdleTTL 返回当前空闲状态回收 TTL。
func (t *NativeBillingTracker) IdleTTL() time.Duration {
	if t == nil {
		return 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.idleTTL <= 0 {
		return defaultNativeBillingIdleTTL
	}
	return t.idleTTL
}

func cloneZero() map[string]float64 {
	return map[string]float64{"input_tokens": 0, "cached_tokens": 0, "credits": 0}
}

func (t *NativeBillingTracker) stateLocked(sessionID, token, accountID, model string) *billingState {
	if t.states == nil {
		t.states = map[string]*billingState{}
	}
	st := t.states[sessionID]
	if st == nil {
		st = &billingState{sessionID: sessionID, token: token, accountID: accountID, model: model, floor: cloneZero()}
		t.states[sessionID] = st
	}
	st.token = token
	if accountID != "" {
		st.accountID = accountID
	}
	if model != "" {
		st.model = model
	}
	st.updatedAt = time.Now()
	return st
}

func hasPendingPromptLocked(st *billingState) bool {
	if st == nil {
		return false
	}
	for _, r := range st.rounds {
		if r != nil && r.PromptTokens > 0 {
			return true
		}
	}
	return false
}

// hasUnrecordedRoundLocked 判断是否存在已 Before 登记但尚未 After 的在途轮次。
func hasUnrecordedRoundLocked(st *billingState) bool {
	if st == nil {
		return false
	}
	for _, r := range st.rounds {
		if r != nil && r.PromptTokens <= 0 {
			return true
		}
	}
	return false
}

func (t *NativeBillingTracker) wakeLocked(st *billingState) {
	if st == nil || st.wake == nil {
		return
	}
	select {
	case st.wake <- struct{}{}:
	default:
	}
}

func (t *NativeBillingTracker) ensureWorkerLocked(st *billingState) bool {
	if t == nil || st == nil || t.closed || st.polling || st.closed {
		return false
	}
	st.polling = true
	st.idle = false
	st.wake = make(chan struct{}, 1)
	st.stop = make(chan struct{})
	st.stopClosed = false
	wake, stop := st.wake, st.stop
	t.wg.Add(1)
	go func() {
		defer t.wg.Done()
		t.runWorker(st, wake, stop)
	}()
	return true
}

func (t *NativeBillingTracker) finishWorkerLocked(st *billingState, stop chan struct{}) {
	if st == nil || !st.polling || st.stop != stop {
		return
	}
	st.polling = false
	st.idle = false
	st.wake = nil
	st.stop = nil
	st.stopClosed = false
	if st.dirty && !st.closed && !t.closed && len(st.rounds) > 0 {
		// worker 退出瞬间又有新登记/用量更新，继续复用同一会话 worker。
		st.dirty = false
		t.ensureWorkerLocked(st)
		return
	}
	st.dirty = false
	// 结算完成后保留状态与 floor：同一会话下一轮只按 delta 计费，
	// 否则下游同一 ConversationID / UserMessageID 续跑会从 floor=0 重复计账。
	// 状态仅由空闲 TTL 回收，见 pruneIdleLocked。
	st.updatedAt = time.Now()
	t.pruneIdleLocked(st.updatedAt)
}

// pruneIdleLocked 回收空闲超时且无轮次/无在途操作的会话状态（含 Drop/估算偏移）。
func (t *NativeBillingTracker) pruneIdleLocked(now time.Time) {
	if t == nil || len(t.states) == 0 {
		return
	}
	ttl := t.idleTTL
	if ttl <= 0 {
		ttl = defaultNativeBillingIdleTTL
	}
	for sessionID, st := range t.states {
		if st == nil {
			delete(t.states, sessionID)
			continue
		}
		if st.polling || st.closed || st.dirty || len(st.rounds) > 0 || st.offsetPending > 0 {
			continue
		}
		if st.updatedAt.IsZero() || now.Sub(st.updatedAt) >= ttl {
			delete(t.states, sessionID)
		}
	}
}

func (t *NativeBillingTracker) totals(st *billingState, timeout time.Duration) (map[string]float64, bool) {
	if t == nil || t.fetch == nil || st == nil {
		return nil, false
	}
	t.mu.Lock()
	token, sessionID := st.token, st.sessionID
	base := t.ctx
	if timeout <= 0 {
		timeout = t.fetchTimeout
	}
	t.mu.Unlock()
	if base == nil {
		base = context.Background()
	}
	cctx, cancel := context.WithTimeout(base, timeout)
	defer cancel()
	res, ok := t.fetch(cctx, token, sessionID)
	if !ok || res == nil {
		return nil, false
	}
	return map[string]float64{
		"input_tokens": res["input_tokens"], "cached_tokens": res["cached_tokens"], "credits": res["credits"],
	}, true
}

// Before 请求发出前只做内存登记：本轮 PromptTokens=0，等待 After 补齐后再参与结算。
func (t *NativeBillingTracker) Before(ctx context.Context, sessionID, token, requestID, accountID, model string) {
	if t == nil || sessionID == "" || token == "" {
		return
	}
	_ = ctx
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return
	}
	now := time.Now()
	t.pruneIdleLocked(now)
	st := t.stateLocked(sessionID, token, accountID, model)
	kept := st.rounds[:0]
	for _, r := range st.rounds {
		if r == nil {
			continue
		}
		if r.PromptTokens > 0 {
			kept = append(kept, r)
			continue
		}
		// 仅清理同 requestID 的旧占位（rewrite 重复登记）或超过 stale 窗口的占位，
		// 保留其他并发请求尚未 After 的在途轮次，由 hasUnrecordedRoundLocked 阻塞结算。
		if r.RequestID == requestID {
			continue
		}
		if !r.registeredAt.IsZero() && now.Sub(r.registeredAt) >= nativeBillingStaleRoundAge {
			continue
		}
		kept = append(kept, r)
	}
	st.rounds = kept
	st.rounds = append(st.rounds, &BillingRound{RequestID: requestID, Baseline: cloneZero(), registeredAt: now})
	st.updatedAt = now
	st.dirty = true
}

// After 记录本轮 prompt 并确保该会话最多一个后台轮询 worker。
func (t *NativeBillingTracker) After(ctx context.Context, sessionID, requestID string, promptTokens, reportedPrompt int, costWeight float64, completionTokens, cachedTokens int) {
	if t == nil || sessionID == "" || requestID == "" {
		return
	}
	_ = ctx
	promptTokens = max(0, promptTokens)
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	now := time.Now()
	t.pruneIdleLocked(now)
	st := t.states[sessionID]
	if st == nil {
		t.mu.Unlock()
		return
	}
	st.updatedAt = now
	found := false
	removed := false
	for i, r := range st.rounds {
		if r.RequestID != requestID {
			continue
		}
		found = true
		if promptTokens <= 0 {
			st.rounds = append(st.rounds[:i], st.rounds[i+1:]...)
			removed = true
			break
		}
		r.PromptTokens = promptTokens
		r.ReportedPrompt = max(0, reportedPrompt)
		r.CostWeight = math.Max(0, costWeight)
		r.CompletionTokens = max(0, completionTokens)
		r.CachedTokens = max(0, cachedTokens)
		r.recordedAt = time.Now()
		st.roundSeq++
		r.recordedSeq = st.roundSeq
		break
	}
	if found && !removed {
		st.dirty = true
		started := t.ensureWorkerLocked(st)
		if !started && st.wake != nil {
			t.wakeLocked(st)
		}
	} else if removed {
		if len(st.rounds) == 0 && !st.polling {
			t.cleanupIdleStateLocked(st)
		} else if st.idle || len(st.rounds) == 0 {
			t.wakeLocked(st)
		}
	}
	t.mu.Unlock()
}

// cleanupIdleStateLocked 在轮次清空后保留会话 floor（避免同会话下一轮从零重复计费），
// 状态仅由空闲 TTL 回收。
func (t *NativeBillingTracker) cleanupIdleStateLocked(st *billingState) {
	if t == nil || st == nil || st.polling || st.closed {
		return
	}
	if len(st.rounds) == 0 {
		st.updatedAt = time.Now()
	}
}

// eligibleRoundsLocked 返回 fetch 前已记录的已 After 轮次；
// fetch 期间新登记的轮次（seq/时间晚于快照）留到下一次结算，避免被旧 totals 误结算。
func eligibleRoundsLocked(st *billingState, cutoff time.Time, cutoffSeq uint64) []*BillingRound {
	if st == nil {
		return nil
	}
	var rounds []*BillingRound
	for _, r := range st.rounds {
		if r == nil || r.PromptTokens <= 0 {
			continue
		}
		if cutoffSeq > 0 && r.recordedSeq > cutoffSeq {
			continue
		}
		if !cutoff.IsZero() && r.recordedAt.After(cutoff) {
			continue
		}
		rounds = append(rounds, r)
	}
	return rounds
}

// hasNewRecordedRoundLocked 判断 fetch 快照之后是否又有轮次完成记录；
// 若存在，当前 totals 可能已包含新轮次用量，必须放弃快照，避免旧轮吞掉新轮增量。
func hasNewRecordedRoundLocked(st *billingState, cutoff time.Time, cutoffSeq uint64) bool {
	if st == nil {
		return false
	}
	for _, r := range st.rounds {
		if r == nil || r.PromptTokens <= 0 {
			continue
		}
		if cutoffSeq > 0 && r.recordedSeq > cutoffSeq {
			return true
		}
		if !cutoff.IsZero() && r.recordedAt.After(cutoff) {
			return true
		}
	}
	return false
}

// settleLocked 只允许在没有未 After 的在途轮次时结算；仅结算 fetch 快照前已记录的轮次，
// 返回待执行的注入项，调用方必须在释放 t.mu 后再调用 inject，避免 SQLite 回灌阻塞所有会话。
func (t *NativeBillingTracker) settleLocked(st *billingState, totals map[string]float64, force bool, cutoff time.Time, cutoffSeq uint64) []billingInjection {
	if st == nil || hasUnrecordedRoundLocked(st) || st.offsetPending > 0 {
		return nil
	}
	if hasNewRecordedRoundLocked(st, cutoff, cutoffSeq) {
		// fetch 期间新完成的轮次可能已计入 totals；放弃本次快照，等待下一次轮询合并结算。
		return nil
	}
	rounds := eligibleRoundsLocked(st, cutoff, cutoffSeq)
	if len(rounds) == 0 {
		return nil
	}
	rawDeltaInput := totals["input_tokens"] - st.floor["input_tokens"]
	if rawDeltaInput <= 0 {
		return nil
	}
	deltaInput := rawDeltaInput - st.estimatedInput
	if deltaInput <= 0 {
		return nil
	}
	expected := 0
	for _, r := range rounds {
		expected += r.PromptTokens
	}
	if !force && expected > 0 && deltaInput < float64(int(float64(expected)*0.9)) {
		return nil
	}
	deltaCached := math.Max(0, totals["cached_tokens"]-st.floor["cached_tokens"]-st.estimatedCached)
	deltaCredits := math.Max(0, totals["credits"]-st.floor["credits"]-st.estimatedCredits)
	ratio := 0.0
	if deltaInput > 0 {
		ratio = math.Min(1.0, deltaCached/deltaInput)
	}
	// 账单没上报缓存命中（deltaCached=0）时，用同一批轮次的 token 与积分增量反推缓存 token。
	var inferred []int
	cachedInferred := 0
	if deltaCached <= 0 && t.infer != nil {
		prompts := make([]int, len(rounds))
		completions := make([]int, len(rounds))
		for i, r := range rounds {
			prompts[i] = r.PromptTokens
			completions[i] = r.CompletionTokens
		}
		if vals, clean, ok := t.infer(st.accountID, st.model, prompts, completions, deltaCredits); ok && len(vals) == len(rounds) {
			inferred = vals
			cachedInferred = 1
			if clean {
				cachedInferred = 2
			}
		}
	}
	weightTotal := 0.0
	weights := make([]float64, len(rounds))
	for i, r := range rounds {
		w := r.CostWeight
		if w <= 0 {
			w = float64(r.PromptTokens)
		}
		weights[i] = w
		weightTotal += w
	}
	if weightTotal == 0 {
		weightTotal = 1
	}
	settled := map[*BillingRound]bool{}
	injections := make([]billingInjection, 0, len(rounds))
	for i, r := range rounds {
		base := r.ReportedPrompt
		if base == 0 {
			base = r.PromptTokens
		}
		cached := int(math.Round(float64(base) * ratio))
		if inferred != nil {
			cached = inferred[i]
		}
		if cached < 0 {
			cached = 0
		}
		if cached > base {
			cached = base
		}
		credits := math.Round(deltaCredits*weights[i]/weightTotal*10000) / 10000
		injections = append(injections, billingInjection{
			requestID: r.RequestID, cachedTokens: cached, credits: credits, estimated: false,
			cachedInferred: cachedInferred,
		})
		settled[r] = true
	}
	kept := st.rounds[:0]
	for _, r := range st.rounds {
		if r != nil && !settled[r] {
			kept = append(kept, r)
		}
	}
	st.rounds = kept
	st.floor = map[string]float64{
		"input_tokens": totals["input_tokens"], "cached_tokens": totals["cached_tokens"], "credits": totals["credits"],
	}
	// totals 已包含之前估算轮次的用量，基线推进后清零偏移。
	st.estimatedInput, st.estimatedCached, st.estimatedCredits = 0, 0, 0
	st.updatedAt = time.Now()
	return injections
}

func (t *NativeBillingTracker) injectAll(items []billingInjection) {
	if t == nil || t.inject == nil {
		return
	}
	for _, item := range items {
		if item.requestID == "" {
			continue
		}
		t.inject(item.requestID, item.cachedTokens, item.credits, item.estimated, item.cachedInferred)
	}
}

// runWorker 是每个会话唯一的后台结算 worker：周期轮询、多轮合并、估算兜底。
func (t *NativeBillingTracker) runWorker(st *billingState, wake <-chan struct{}, stop chan struct{}) {
	defer func() {
		t.mu.Lock()
		t.finishWorkerLocked(st, stop)
		t.mu.Unlock()
	}()
	for {
		t.mu.Lock()
		if t.closed || st.closed {
			t.mu.Unlock()
			return
		}
		st.dirty = false
		if len(st.rounds) == 0 {
			t.mu.Unlock()
			return
		}
		pending := hasPendingPromptLocked(st)
		interval := t.pollInterval
		t.mu.Unlock()

		if !pending {
			// 只有未 After 的在途轮次：等待 After 唤醒或停止。
			t.mu.Lock()
			if t.closed || st.closed || len(st.rounds) == 0 {
				t.mu.Unlock()
				return
			}
			if hasPendingPromptLocked(st) {
				t.mu.Unlock()
				continue
			}
			st.idle = true
			t.mu.Unlock()
			select {
			case <-stop:
				return
			case <-wake:
			}
			t.mu.Lock()
			st.idle = false
			t.mu.Unlock()
			continue
		}

		timer := time.NewTimer(interval)
		select {
		case <-stop:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return
		case <-wake:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		case <-timer.C:
		}

		now := time.Now()
		t.mu.Lock()
		if t.closed || st.closed {
			t.mu.Unlock()
			return
		}
		if len(st.rounds) == 0 {
			t.mu.Unlock()
			return
		}
		pending = hasPendingPromptLocked(st)
		unrecorded := hasUnrecordedRoundLocked(st)
		offsetPending := st.offsetPending > 0
		fetchWait := t.pollFetchTimeout
		fetchCutoff := time.Now()
		fetchSeq := st.roundSeq
		t.mu.Unlock()
		if !pending {
			continue
		}

		if !unrecorded && !offsetPending {
			totals, ok := t.totals(st, fetchWait)
			now = time.Now()
			if ok {
				t.mu.Lock()
				if t.closed || st.closed {
					t.mu.Unlock()
					return
				}
				if len(st.rounds) > 0 && !hasUnrecordedRoundLocked(st) && st.offsetPending == 0 {
					if hasNewRecordedRoundLocked(st, fetchCutoff, fetchSeq) {
						// fetch 阻塞期间有新轮次完成，返回的 totals 可能已含新轮用量；
						// 放弃本次快照（不结算、不推进 floor），等下一次 poll 重新拉取。
						t.mu.Unlock()
						continue
					}
					eligible := eligibleRoundsLocked(st, fetchCutoff, fetchSeq)
					expected := 0
					var oldest time.Time
					for _, r := range eligible {
						expected += r.PromptTokens
						if !r.recordedAt.IsZero() && (oldest.IsZero() || r.recordedAt.Before(oldest)) {
							oldest = r.recordedAt
						}
					}
					deltaInput := totals["input_tokens"] - st.floor["input_tokens"] - st.estimatedInput
					ready := expected > 0 && deltaInput >= float64(int(float64(expected)*0.9))
					graceElapsed := !oldest.IsZero() && now.Sub(oldest) >= t.settleGrace
					if (ready || (graceElapsed && deltaInput > 0)) && len(eligible) > 0 {
						injections := t.settleLocked(st, totals, true, fetchCutoff, fetchSeq)
						remaining := len(st.rounds)
						t.mu.Unlock()
						t.injectAll(injections)
						if remaining == 0 {
							return
						}
						continue
					}
				}
				t.mu.Unlock()
			}
		}

		// 估算兜底：窗口到期仍未拿到真实账单的轮次按估算回灌，并记录偏移避免重复计费。
		t.mu.Lock()
		if t.closed || st.closed {
			t.mu.Unlock()
			return
		}
		if len(st.rounds) == 0 {
			t.mu.Unlock()
			return
		}
		window := t.pollTimeout
		var expired []*BillingRound
		for _, r := range st.rounds {
			if r.PromptTokens <= 0 {
				continue
			}
			at := r.recordedAt
			if at.IsZero() {
				at = st.updatedAt
			}
			if !at.IsZero() && now.Sub(at) >= window {
				expired = append(expired, r)
			}
		}
		if len(expired) == 0 {
			t.mu.Unlock()
			continue
		}
		if t.estimate == nil || st.accountID == "" {
			// 无估算兜底时结束当前 worker，等待后续 Before/After 重新触发。
			t.mu.Unlock()
			return
		}
		type expiredInput struct {
			requestID  string
			prompt     int
			completion int
			cached     int
		}
		expiredIDs := make(map[string]bool, len(expired))
		pendingExpired := make([]expiredInput, 0, len(expired))
		for _, r := range expired {
			expiredIDs[r.RequestID] = true
			pendingExpired = append(pendingExpired, expiredInput{
				requestID: r.RequestID, prompt: r.PromptTokens,
				completion: r.CompletionTokens, cached: r.CachedTokens,
			})
		}
		kept := st.rounds[:0]
		for _, r := range st.rounds {
			if r != nil && !expiredIDs[r.RequestID] {
				kept = append(kept, r)
			}
		}
		st.rounds = kept
		st.offsetPending++
		accountID, model := st.accountID, st.model
		t.mu.Unlock()

		injections := make([]billingInjection, 0, len(pendingExpired))
		var addInput, addCached, addCredits float64
		for _, r := range pendingExpired {
			cached, credits := t.estimate(accountID, r.prompt, model, r.completion, r.cached)
			addInput += float64(max(0, r.prompt))
			addCached += math.Max(0, float64(cached))
			addCredits += math.Max(0, credits)
			injections = append(injections, billingInjection{
				requestID: r.requestID, cachedTokens: cached, credits: credits, estimated: true,
			})
		}
		t.mu.Lock()
		if t.states[st.sessionID] == st {
			st.estimatedInput += addInput
			st.estimatedCached += addCached
			st.estimatedCredits += addCredits
			st.updatedAt = time.Now()
		}
		if st.offsetPending > 0 {
			st.offsetPending--
		}
		remaining := len(st.rounds)
		t.mu.Unlock()
		t.injectAll(injections)
		if remaining == 0 {
			return
		}
	}
}

// Drop 丢弃某轮登记；已记录用量的轮次转为估算偏移，避免被后续真实 totals 重复计费。
func (t *NativeBillingTracker) Drop(sessionID, requestID string) {
	if t == nil || sessionID == "" || requestID == "" {
		return
	}
	var (
		needEst       bool
		estPrompt     int
		estCompletion int
		estCached     int
		accountID     string
		model         string
	)
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	now := time.Now()
	t.pruneIdleLocked(now)
	st := t.states[sessionID]
	if st == nil {
		t.mu.Unlock()
		return
	}
	st.updatedAt = now
	idx := -1
	for i, r := range st.rounds {
		if r != nil && r.RequestID == requestID {
			idx = i
			break
		}
	}
	if idx < 0 {
		t.mu.Unlock()
		return
	}
	r := st.rounds[idx]
	st.rounds = append(st.rounds[:idx], st.rounds[idx+1:]...)
	if r.PromptTokens > 0 {
		needEst = true
		estPrompt = r.PromptTokens
		estCompletion = r.CompletionTokens
		estCached = r.CachedTokens
		accountID, model = st.accountID, st.model
		st.offsetPending++
	}
	if !needEst {
		if len(st.rounds) == 0 && !st.polling {
			t.cleanupIdleStateLocked(st)
		} else if st.idle || len(st.rounds) == 0 {
			t.wakeLocked(st)
		}
		t.mu.Unlock()
		return
	}
	t.mu.Unlock()

	var cached int
	var credits float64
	if t.estimate != nil && accountID != "" {
		cached, credits = t.estimate(accountID, estPrompt, model, estCompletion, estCached)
	} else {
		cached = estCached
	}
	t.mu.Lock()
	if st2 := t.states[sessionID]; st2 == st {
		st.estimatedInput += float64(max(0, estPrompt))
		st.estimatedCached += math.Max(0, float64(cached))
		st.estimatedCredits += math.Max(0, credits)
		st.updatedAt = time.Now()
		if st.offsetPending > 0 {
			st.offsetPending--
		}
		t.wakeLocked(st)
	}
	t.mu.Unlock()
}

// Close 停止后台 worker、取消在途 fetch，并等待所有 worker 退出。
func (t *NativeBillingTracker) Close() {
	if t == nil {
		return
	}
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		t.wg.Wait()
		return
	}
	t.closed = true
	if t.cancel != nil {
		t.cancel()
	}
	states := t.states
	t.states = map[string]*billingState{}
	for _, st := range states {
		st.closed = true
		if st.stop != nil && !st.stopClosed {
			st.stopClosed = true
			close(st.stop)
		}
	}
	t.mu.Unlock()
	t.wg.Wait()
}
