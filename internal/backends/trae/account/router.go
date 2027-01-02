package account

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/model"
	"github.com/many-mouth/many-mouth/internal/core/provider"
)

// ErrNoAccount 表示当前没有满足条件的可用账号。
var ErrNoAccount = errors.New("trae: no available account")

const (
	// 对话粘性默认保留 24 小时。
	defaultAffinityTTL = config.SecondsPerDay
	// defaultMaxConversationAccounts 是单个对话生命周期内最多绑定多少个不同账号。
	defaultMaxConversationAccounts = 5
)

// RouterOptions 控制选号策略。
type RouterOptions struct {
	AffinityTTL            int64
	CooldownSeconds        int64
	CreditsCooldownSeconds int64
	DefaultConcurrency     int
	// MinCredits 低于它不再接新请求；没有余额记录的账号不受限。
	MinCredits float64
	// PreferExpiring 新对话优先挑有临期积分的账号。
	PreferExpiring bool
	ExpiringWindow int64
	// MaxConversationAccounts 限制单个对话生命周期内最多绑定多少个不同账号；
	// 达到上限后不再对新的账号建立粘性（请求仍可正常选号，只是走全量重放）。
	MaxConversationAccounts int
	// RotationIdleSeconds 是旧版“空闲换号”阈值：绑定账号超过此时长没有新请求就断开粘性。
	// 仅在 ContinuationMode=false（旧规则）时生效；服务端续聊开启时忽略。
	RotationIdleSeconds int64
	// RotationCreditShare 是旧版“消耗占比换号”阈值（0–1）：同一会话在绑定账号上累计消耗
	// 达到其余额此比例后断开粘性；0 表示不按比例换号。
	// 同样仅在 ContinuationMode=false（旧规则）时生效；服务端续聊开启时忽略。
	RotationCreditShare float64
	// ContinuationMode 选择粘性规则集：true（续聊开启）只在 AffinityTTL 到期或余额耗尽时断开；
	// false（旧规则）额外按 RotationIdleSeconds 空闲换号。
	// bool 零值是 false，所以 Provider 必须始终显式传入 cfg.NativeContinuation；
	// 直接构造 RouterOptions 的调用方（测试）未设置时按旧规则处理。
	ContinuationMode bool
	// Shared=true 时在途计数写 SQLite（多 worker 共享容量），否则只放内存。
	Shared bool
	Now    func() int64
}

// Router 负责可用账号过滤、粘性选号、并发计数与失败冷却。
type Router struct {
	store *Store
	opts  RouterOptions

	mu             sync.Mutex
	pickMu         sync.Mutex
	inflight       map[string]int
	rows           map[string][]int64
	cursors        map[string]int
	leaseOnce      sync.Once
	leaseCloseOnce sync.Once
	leaseStop      chan struct{}
	leaseDone      chan struct{}
}

func NewRouter(store *Store, opts RouterOptions) *Router {
	if opts.AffinityTTL <= 0 {
		opts.AffinityTTL = defaultAffinityTTL
	}
	if opts.CooldownSeconds <= 0 {
		opts.CooldownSeconds = 120
	}
	if opts.CreditsCooldownSeconds <= 0 {
		opts.CreditsCooldownSeconds = int64(config.DefaultCreditExhaustedCooldownSeconds)
	}
	if opts.DefaultConcurrency <= 0 {
		opts.DefaultConcurrency = 3
	}
	if opts.MaxConversationAccounts <= 0 {
		opts.MaxConversationAccounts = defaultMaxConversationAccounts
	}
	if opts.Now == nil {
		opts.Now = func() int64 { return time.Now().Unix() }
	}
	router := &Router{
		store:    store,
		opts:     opts,
		inflight: map[string]int{},
		rows:     map[string][]int64{},
		cursors:  map[string]int{},
	}
	if opts.Shared {
		router.startLeaseRenewal()
	}
	return router
}

func (r *Router) startLeaseRenewal() {
	if r == nil {
		return
	}
	r.leaseOnce.Do(func() {
		stop := make(chan struct{})
		done := make(chan struct{})
		r.mu.Lock()
		r.leaseStop = stop
		r.leaseDone = done
		r.mu.Unlock()
		go func() {
			defer close(done)
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-stop:
					return
				case <-ticker.C:
					r.touchLeases()
				}
			}
		}()
	})
}

// Close 停止共享模式下的在途租约续租 goroutine；可重复调用。
func (r *Router) Close() {
	if r == nil {
		return
	}
	r.mu.Lock()
	stop, done := r.leaseStop, r.leaseDone
	r.mu.Unlock()
	if stop == nil {
		return
	}
	r.leaseCloseOnce.Do(func() { close(stop) })
	if done != nil {
		<-done
	}
}

func (r *Router) touchLeases() {
	if r == nil || r.store == nil {
		return
	}
	r.mu.Lock()
	shared := r.opts.Shared
	var ids []int64
	if shared {
		for _, list := range r.rows {
			ids = append(ids, list...)
		}
	}
	r.mu.Unlock()
	if !shared || len(ids) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = r.store.TouchLeases(ctx, ids)
}

// AffinityTTL 返回当前生效的会话粘性 TTL（秒），供管理端/测试核对续聊开关联动结果。
func (r *Router) AffinityTTL() int64 {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.opts.AffinityTTL
}

// Configure 热更新选号参数（对齐 admin PATCH 后无需重启）。
func (r *Router) Configure(opts RouterOptions) {
	if r == nil {
		return
	}
	if opts.AffinityTTL <= 0 {
		opts.AffinityTTL = defaultAffinityTTL
	}
	if opts.CooldownSeconds <= 0 {
		opts.CooldownSeconds = 120
	}
	if opts.CreditsCooldownSeconds <= 0 {
		opts.CreditsCooldownSeconds = int64(config.DefaultCreditExhaustedCooldownSeconds)
	}
	if opts.DefaultConcurrency <= 0 {
		opts.DefaultConcurrency = 3
	}
	if opts.MaxConversationAccounts <= 0 {
		opts.MaxConversationAccounts = defaultMaxConversationAccounts
	}
	r.mu.Lock()
	if opts.Now == nil {
		opts.Now = r.opts.Now
	}
	r.opts = opts
	shared := opts.Shared
	r.mu.Unlock()
	if shared {
		r.startLeaseRenewal()
	}
}

// FilterCandidates 按白名单、排除列表、状态与 model_requests_enabled 过滤候选账号。
// 冷却已到期的账号视为 active，并通过第二个返回值告知调用方需要回写状态。
func FilterCandidates(records []AccountRecord, allowed, excluded map[string]struct{}, now int64) ([]AccountRecord, []string) {
	out := make([]AccountRecord, 0, len(records))
	var reactivated []string
	for _, rec := range records {
		if allowed != nil {
			if _, ok := allowed[rec.ID]; !ok {
				continue
			}
		}
		if excluded != nil {
			if _, ok := excluded[rec.ID]; ok {
				continue
			}
		}
		switch rec.Status {
		case StatusActive:
			if rec.ModelRequestsEnabled {
				out = append(out, rec)
			}
		case StatusCooldown, StatusDisabled:
			// 冷却到期恢复；停用且带冷却到期时间的是积分耗尽停用，到期同样恢复，
			// 手动停用没有到期时间，不会自动恢复。
			if rec.CooldownUntil > 0 && rec.CooldownUntil <= now {
				rec.Status = StatusActive
				rec.StatusReason = ""
				rec.CooldownUntil = 0
				reactivated = append(reactivated, rec.ID)
				if rec.ModelRequestsEnabled {
					out = append(out, rec)
				}
			}
		}
	}
	return out, reactivated
}

// Active 返回当前可用账号（已处理冷却到期恢复与 model_requests_enabled）。
func (r *Router) Active(ctx context.Context, allowed map[string]struct{}) ([]AccountRecord, error) {
	records, err := r.store.List(ctx)
	if err != nil {
		return nil, err
	}
	candidates, reactivated := FilterCandidates(records, allowed, nil, r.opts.Now())
	for _, id := range reactivated {
		_ = r.store.SetStatus(ctx, id, StatusActive, "", 0)
	}
	return candidates, nil
}

// Pick 按 PickPolicy 选号：池/白名单/排除列表 → 状态过滤 → 积分闸值 → 会话粘性 → 临期/积分/并发/轮转。
func (r *Router) Pick(ctx context.Context, policy model.PickPolicy) (*AccountRecord, error) {
	var allowed map[string]struct{}
	if policy.PoolID != "" {
		ids, err := r.store.PoolAccountIDs(ctx, policy.PoolID)
		if err != nil {
			return nil, err
		}
		// 池为空时白名单为空集合，结果是无号可用，而不是回落全部账号。
		allowed = ids
	} else if len(policy.AllowedAccounts) > 0 {
		allowed = make(map[string]struct{}, len(policy.AllowedAccounts))
		for _, id := range policy.AllowedAccounts {
			if id != "" {
				allowed[id] = struct{}{}
			}
		}
	}
	excluded := make(map[string]struct{}, len(policy.ExcludeAccounts))
	for _, id := range policy.ExcludeAccounts {
		if id != "" {
			excluded[id] = struct{}{}
		}
	}

	records, err := r.store.List(ctx)
	if err != nil {
		return nil, err
	}
	if disabled := r.store.DisabledPools(ctx); len(disabled) > 0 {
		filtered := records[:0]
		for _, rec := range records {
			if rec.PoolID != "" && disabled[rec.PoolID] {
				continue
			}
			filtered = append(filtered, rec)
		}
		records = filtered
	}
	candidates, reactivated := FilterCandidates(records, allowed, excluded, r.opts.Now())
	for _, id := range reactivated {
		_ = r.store.SetStatus(ctx, id, StatusActive, "", 0)
	}
	if r.opts.MinCredits > 0 && len(candidates) > 0 {
		balances := r.store.CreditBalances(ctx)
		filtered := make([]AccountRecord, 0, len(candidates))
		for _, rec := range candidates {
			balance, ok := balances[rec.ID]
			if !ok || balance >= r.opts.MinCredits {
				filtered = append(filtered, rec)
			}
		}
		candidates = filtered
	}
	if len(candidates) == 0 {
		return nil, ErrNoAccount
	}

	inflight := r.inflightSnapshot(ctx)

	// 会话粘性：绑定账号仍有并发容量时优先保持；已满则让溢出请求走正常选号。
	if policy.ConversationKey != "" {
		if bound := r.affinityOrRotate(ctx, policy.ConversationKey); bound != "" {
			defaultConcurrency := r.store.DefaultConcurrency()
			for i := range candidates {
				if candidates[i].ID == bound {
					if inflight[bound] < concurrencyOf(candidates[i], defaultConcurrency) {
						return &candidates[i], nil
					}
					break
				}
			}
		}
	}
	balances := r.store.CreditBalances(ctx)
	var expiring map[string]int64
	if r.opts.PreferExpiring {
		window := r.opts.ExpiringWindow
		if window <= 0 {
			window = 7 * config.SecondsPerDay
		}
		expiring = r.store.ExpiringAccounts(ctx, window)
	}
	scope := scopeKey(candidates)
	r.mu.Lock()
	cursor := r.cursors[scope]
	r.mu.Unlock()
	ordered := make([]AccountRecord, len(candidates))
	copy(ordered, candidates)
	total := len(ordered)
	positions := make(map[string]int, total)
	for i, rec := range candidates {
		positions[rec.ID] = i
	}
	sort.SliceStable(ordered, func(i, j int) bool {
		return provider.SelectionLess(ordered[i].ID, ordered[j].ID, inflight[ordered[i].ID], inflight[ordered[j].ID], balances, expiring, cursor, total, positions)
	})
	chosen := ordered[0]
	for _, rec := range ordered {
		cap := rec.ConcurrencyLimit
		if cap <= 0 {
			cap = r.store.DefaultConcurrency()
		}
		if inflight[rec.ID] < cap {
			chosen = rec
			break
		}
	}
	// 全部满并发：退回按容量比例最不拥挤的账号（原始 inflight 最小口径会让容量 1 的账号被反复压）。
	if inflight[chosen.ID] >= concurrencyOf(chosen, r.store.DefaultConcurrency()) {
		chosen = ordered[0]
		bestScore := inflight[chosen.ID] * 1000 / concurrencyOf(chosen, r.store.DefaultConcurrency())
		for _, rec := range ordered[1:] {
			score := inflight[rec.ID] * 1000 / concurrencyOf(rec, r.store.DefaultConcurrency())
			if score < bestScore {
				chosen = rec
				bestScore = score
			}
		}
	}
	// 游标推进到选中账号的下一位
	idx := 0
	for i, rec := range candidates {
		if rec.ID == chosen.ID {
			idx = i
			break
		}
	}
	r.mu.Lock()
	r.cursors[scope] = (idx + 1) % len(candidates)
	r.mu.Unlock()

	return &chosen, nil
}

// PickAndAcquire 在同一把选号锁内完成选号与在途占用：避免突发并发时多个请求读到同一份旧 inflight 快照
// （或同样的游标）把同一账号打到超过并发上限。调用方需对应 Release。
func (r *Router) PickAndAcquire(ctx context.Context, policy model.PickPolicy) (*AccountRecord, error) {
	if r == nil {
		return nil, ErrNoAccount
	}
	r.pickMu.Lock()
	defer r.pickMu.Unlock()
	rec, err := r.Pick(ctx, policy)
	if err != nil {
		return nil, err
	}
	r.Acquire(ctx, rec.ID)
	return rec, nil
}

// boundStillUsable 判断当前粘性绑定的账号是否仍可用（状态正常、允许接模型请求、余额未耗尽）。
// 只有原绑定账号不可用时才允许其他账号改绑粘性；并发溢出的临时选号不得抢走粘性。
func (r *Router) boundStillUsable(ctx context.Context, accountID string) bool {
	if r == nil || r.store == nil || accountID == "" {
		return false
	}
	rec, err := r.store.Get(ctx, accountID)
	if err != nil || rec == nil || rec.Status != StatusActive || !rec.ModelRequestsEnabled {
		return false
	}
	if bal := r.store.AccountCreditBalance(ctx, accountID); bal != nil {
		if *bal <= 0 || (r.opts.MinCredits > 0 && *bal < r.opts.MinCredits) {
			return false
		}
	}
	return true
}

// BindConversation 记录会话粘性绑定；调用方应在上游请求成功后再调用。
// 绑定同时会把该账号记入对话的“曾绑定账号”集合，用于 MaxConversationAccounts 上限判断。
func (r *Router) BindConversation(ctx context.Context, conversationKey, accountID string) {
	if r == nil || conversationKey == "" || accountID == "" {
		return
	}
	var purge int64
	if r.opts.AffinityTTL > 0 {
		purge = r.opts.Now() - r.opts.AffinityTTL
	}
	// 已粘在另一个账号上：只有原绑定已过期或该账号已不可用（冷却/停用/余额耗尽）才允许改绑。
	// 并发溢出到其他账号的请求成功回来时不得改绑，否则一次溢出就永久换号并丢掉原账号的续聊上下文。
	if bound, updatedAt, ok := r.store.ConversationAffinity(ctx, conversationKey); ok && bound != "" && bound != accountID {
		expired := r.opts.AffinityTTL > 0 && r.opts.Now()-updatedAt > r.opts.AffinityTTL
		if !expired && r.boundStillUsable(ctx, bound) {
			return
		}
	}
	// 达到 MaxConversationAccounts 上限后，新账号不再形成粘性：连粘性行也不写，
	// 避免出现“粘性指向一个不承认的账号、下轮又被忽略”的空转。
	if max := r.opts.MaxConversationAccounts; max > 0 {
		if r.store.ConversationBoundAccounts(ctx, conversationKey) >= max &&
			!r.store.ConversationHasBoundAccount(ctx, conversationKey, accountID) {
			return
		}
	}
	_ = r.store.BindConversationAccount(ctx, conversationKey, accountID, purge)
	_ = r.store.RecordConversationAccount(ctx, conversationKey, accountID, purge)
}

// ConversationBoundAccounts 返回对话生命周期内曾绑定过的不同账号数量。
func (r *Router) ConversationBoundAccounts(ctx context.Context, conversationKey string) int {
	if r == nil || r.store == nil || conversationKey == "" {
		return 0
	}
	return r.store.ConversationBoundAccounts(ctx, conversationKey)
}

func concurrencyOf(rec AccountRecord, def int) int {
	if rec.ConcurrencyLimit > 0 {
		return rec.ConcurrencyLimit
	}
	if def <= 0 {
		return 3
	}
	return def
}

func (r *Router) affinityOrRotate(ctx context.Context, conversationKey string) string {
	bound, updatedAt, ok := r.store.ConversationAffinity(ctx, conversationKey)
	if !ok {
		return ""
	}
	now := r.opts.Now()
	// 续聊开启时粘性只在两种情况下断开：超过 AffinityTTL 没有新请求，或绑定账号余额已耗尽。
	// 不按“空闲 / 消耗占比”轮转：服务端续聊（history_id_list）绑定在账号上，
	// 换号就会丢掉上游上下文，所以只要有可续聊会话就尽量保持同一账号。
	if r.opts.AffinityTTL > 0 && now-updatedAt > r.opts.AffinityTTL {
		_ = r.store.UnbindConversationAccount(ctx, conversationKey)
		return ""
	}
	// 旧规则（服务端续聊关闭）：空闲超过 RotationIdleSeconds 就断开粘性，下次请求重新选号。
	// 这是续聊开启前的行为，保留为一个开关以便上游放宽限制时切回。
	if !r.opts.ContinuationMode && r.opts.RotationIdleSeconds > 0 && now-updatedAt > r.opts.RotationIdleSeconds {
		_ = r.store.UnbindConversationAccount(ctx, conversationKey)
		return ""
	}
	balance := r.store.AccountCreditBalance(ctx, bound)
	if balance != nil && *balance <= 0 {
		return ""
	}
	// 旧规则（服务端续聊关闭）：同一会话在该账号上累计消耗达到其余额的 RotationCreditShare
	// 比例就断开粘性，下次请求重新选号。续聊开启时忽略——history_id_list 绑定在账号上，
	// 换号会丢掉上游上下文，所以只要有可续聊会话就尽量保持同一账号。
	if !r.opts.ContinuationMode && r.opts.RotationCreditShare > 0 {
		used := r.store.ConversationCredits(ctx, conversationKey, bound)
		if used > 0 && balance != nil && used >= *balance*r.opts.RotationCreditShare {
			return ""
		}
	}
	// 对话已绑定过太多不同账号时，不再让“新账号”形成粘性，避免上下文在账号间来回丢；
	// 绑定账号本身已在集合内（即仍是它）则照常返回，保证已建立的粘性不被自己踢掉。
	if max := r.opts.MaxConversationAccounts; max > 0 {
		if !r.store.ConversationHasBoundAccount(ctx, conversationKey, bound) &&
			r.store.ConversationBoundAccounts(ctx, conversationKey) >= max {
			return ""
		}
	}
	return bound
}

func scopeKey(records []AccountRecord) string {
	ids := make([]string, 0, len(records))
	for _, rec := range records {
		ids = append(ids, rec.ID)
	}
	return provider.ScopeKey(ids)
}

func (r *Router) inflightSnapshot(ctx context.Context) map[string]int {
	if r.opts.Shared {
		counts, err := r.store.InflightCounts(ctx)
		if err == nil {
			return counts
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]int, len(r.inflight))
	for id, n := range r.inflight {
		out[id] = n
	}
	return out
}

// Acquire 记一次在途请求；Pick 成功后由 Provider 调用。
func (r *Router) Acquire(ctx context.Context, accountID string) {
	if accountID == "" {
		return
	}
	if r.opts.Shared {
		if rowID, err := r.store.AddInflight(ctx, accountID); err == nil {
			r.mu.Lock()
			r.rows[accountID] = append(r.rows[accountID], rowID)
			r.mu.Unlock()
			return
		}
	}
	r.mu.Lock()
	r.inflight[accountID]++
	r.mu.Unlock()
}

// Release 释放在途请求计数。
func (r *Router) Release(ctx context.Context, accountID string) {
	if accountID == "" {
		return
	}
	if r.opts.Shared {
		r.mu.Lock()
		rows := r.rows[accountID]
		var rowID int64
		if len(rows) > 0 {
			rowID = rows[len(rows)-1]
			rows = rows[:len(rows)-1]
			if len(rows) == 0 {
				delete(r.rows, accountID)
			} else {
				r.rows[accountID] = rows
			}
		}
		r.mu.Unlock()
		if rowID > 0 {
			_ = r.store.RemoveInflight(ctx, rowID)
		} else {
			// 本地没有记录（如进程重启后兜底）：删掉自己名下最近的一条。
			_ = r.store.RemoveLatestInflight(ctx, accountID)
		}
		return
	}
	r.mu.Lock()
	if cur := r.inflight[accountID]; cur <= 1 {
		delete(r.inflight, accountID)
	} else {
		r.inflight[accountID] = cur - 1
	}
	r.mu.Unlock()
}

// Inflight 返回账号当前在途请求数。
func (r *Router) Inflight(ctx context.Context, accountID string) int {
	if r.opts.Shared {
		if counts, err := r.store.InflightCounts(ctx); err == nil {
			return counts[accountID]
		}
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.inflight[accountID]
}

// MarkFailure 根据错误状态码更新账号状态：401/403 需重登，429/5xx/网络失败进冷却，积分耗尽冷却一天。
func (r *Router) MarkFailure(ctx context.Context, accountID string, err error) {
	if accountID == "" || err == nil {
		return
	}
	status, code, reason := failureInfo(err)
	reason = truncate(reason, 500)
	detail := reason
	if status <= 0 {
		if detail == "" {
			detail = "连接失败"
		}
	} else if !strings.Contains(detail, "HTTP ") {
		detail = strings.TrimSpace(fmt.Sprintf("HTTP %d %s", status, reason))
	}
	if creditsExhausted(code, reason) {
		_ = r.store.MarkCreditsSpent(ctx, accountID)
		_ = r.store.LogEvent(ctx, accountID, "credit_exhausted", truncate(reason, 500))
		// 积分耗尽按停用保存，并记录冷却到期时间：到期自动恢复启用，也可在面板手动启用。
		detail := truncate(reason, 500)
		if code != "" && !strings.Contains(detail, code) {
			if detail == "" {
				detail = "code=" + code
			} else {
				detail = "code=" + code + ": " + detail
			}
		}
		_ = r.store.SetStatus(ctx, accountID, StatusDisabled, detail, r.opts.Now()+r.opts.CreditsCooldownSeconds)
		return
	}
	switch {
	case code == "4011" || strings.Contains(reason, "access_rejected"):
		// 4011 / U002 风控拒绝或设备限流不是登录失效，进冷却而不是要求重新登录。
		_ = r.store.SetStatus(ctx, accountID, StatusCooldown, detail, r.opts.Now()+r.opts.CooldownSeconds)
	case status == http.StatusUnauthorized || status == http.StatusForbidden || LoginInvalidCodes[code]:
		_ = r.store.SetStatus(ctx, accountID, StatusRelogin, detail, 0)
	case status == http.StatusTooManyRequests || status >= http.StatusInternalServerError || status == 0:
		_ = r.store.SetStatus(ctx, accountID, StatusCooldown, detail, r.opts.Now()+r.opts.CooldownSeconds)
	default:
		// 请求侧错误（400/404 等）不算账号故障，只记最近错误。
		_ = r.store.MarkError(ctx, accountID, detail)
	}
}

func failureInfo(err error) (int, string, string) {
	var apiErr *model.APIError
	if errors.As(err, &apiErr) && apiErr != nil {
		return apiErr.Status, apiErr.Code, apiErr.Message
	}
	status := 0
	if sc, ok := err.(interface{ StatusCode() int }); ok {
		status = sc.StatusCode()
	}
	code := ""
	if ec, ok := err.(interface{ ErrorCode() string }); ok {
		code = ec.ErrorCode()
	}
	return status, code, err.Error()
}

func creditsExhausted(code, message string) bool {
	if code == "4008" || code == "1008" {
		return true
	}
	text := strings.ToLower(message)
	for _, marker := range []string{
		"exceeded the quota", "quota exceeded", "insufficient credit",
		"no credit", "积分不足", "额度不足",
	} {
		if strings.Contains(text, marker) {
			return true
		}
	}
	return strings.Contains(text, "code=4008") || strings.Contains(text, "code=1008") ||
		strings.Contains(text, "code: 4008") || strings.Contains(text, "code: 1008")
}
