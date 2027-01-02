package account

import (
	"context"
	"testing"
	"time"

	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/model"
)

// newAffinityTestRouter 建一个带可控时钟的 Router，便于推进空闲/TTL 时间。
// 时钟以真实当前时间为起点：绑定行写入的 updated_at 用的是 time.Now()，必须与之同一时间轴。
func newAffinityTestRouter(t *testing.T, opts RouterOptions) (*Store, *Router, *int64) {
	t.Helper()
	st := round4Store(t)
	clock := time.Now().Unix()
	opts.Now = func() int64 { return clock }
	router := NewRouter(st, opts)
	t.Cleanup(router.Close)
	return st, router, &clock
}

func bindTestAccount(t *testing.T, st *Store, userID string) string {
	t.Helper()
	rec, _, err := st.AddManual(context.Background(), ManualAccount{UserID: userID, Token: "tok-" + userID})
	if err != nil {
		t.Fatalf("add account %s: %v", userID, err)
	}
	return rec.ID
}

// 空闲超过旧默认的 1800 秒（即使设了 RotationIdleSeconds 也已被移除）不再断开粘性。
func TestAffinitySurvivesIdleBeyondOldRotationWindow(t *testing.T) {
	st, router, clock := newAffinityTestRouter(t, RouterOptions{
		AffinityTTL:      config.SecondsPerDay,
		ContinuationMode: true,
		// 即使配置了空闲阈值，续聊开启时也必须忽略。
		RotationIdleSeconds: 1800,
	})
	ctx := context.Background()
	a1 := bindTestAccount(t, st, "user-idle-1")
	bindTestAccount(t, st, "user-idle-2")
	router.BindConversation(ctx, "conv-idle", a1)

	*clock += 1800 + 600 // 空闲 35 分钟，超过旧的 30 分钟轮转阈值
	if got := router.affinityOrRotate(ctx, "conv-idle"); got != a1 {
		t.Fatalf("affinity after 35m idle = %q, want sticky %q", got, a1)
	}
	policy := model.PickPolicy{ConversationKey: "conv-idle", Model: "ide-m"}
	rec, err := router.Pick(ctx, policy)
	if err != nil || rec.ID != a1 {
		t.Fatalf("Pick after idle = %+v err=%v, want %s", rec, err, a1)
	}
}

// 旧规则（服务端续聊关闭）：空闲超过 RotationIdleSeconds 就断开粘性，下次请求重新选号。
func TestLegacyIdleRotationBreaksAffinityWhenContinuationOff(t *testing.T) {
	st, router, clock := newAffinityTestRouter(t, RouterOptions{
		AffinityTTL:         config.SecondsPerDay,
		ContinuationMode:    false,
		RotationIdleSeconds: 1800,
	})
	ctx := context.Background()
	a1 := bindTestAccount(t, st, "user-legacy-1")
	bindTestAccount(t, st, "user-legacy-2")
	router.BindConversation(ctx, "conv-legacy", a1)

	*clock += 1800 + 15*60 // 空闲 35 分钟，超过 30 分钟的旧轮转阈值
	if got := router.affinityOrRotate(ctx, "conv-legacy"); got != "" {
		t.Fatalf("legacy affinity after 35m idle = %q, want empty", got)
	}
	if _, _, ok := st.ConversationAffinity(ctx, "conv-legacy"); ok {
		t.Fatal("legacy idle rotation should unbind the conversation")
	}
}

// 旧规则下，空闲未超过阈值时仍保持粘性；RotationIdleSeconds=0 表示不按空闲换号。
func TestLegacyIdleRotationKeepsAffinityWithinWindow(t *testing.T) {
	st, router, clock := newAffinityTestRouter(t, RouterOptions{
		AffinityTTL:         config.SecondsPerDay,
		ContinuationMode:    false,
		RotationIdleSeconds: 1800,
	})
	ctx := context.Background()
	a1 := bindTestAccount(t, st, "user-legacy-window")
	router.BindConversation(ctx, "conv-legacy-window", a1)
	*clock += 1800 - 1
	if got := router.affinityOrRotate(ctx, "conv-legacy-window"); got != a1 {
		t.Fatalf("legacy affinity within idle window = %q, want %q", got, a1)
	}
	// 恰好等于阈值不断开（与旧实现一致：严格大于才换号）。
	*clock++
	if got := router.affinityOrRotate(ctx, "conv-legacy-window"); got != a1 {
		t.Fatalf("legacy affinity at idle threshold = %q, want %q", got, a1)
	}
}

// 旧规则但 RotationIdleSeconds=0：不按空闲换号，只剩 TTL / 余额断开。
func TestLegacyModeWithoutIdleThresholdKeepsAffinity(t *testing.T) {
	st, router, clock := newAffinityTestRouter(t, RouterOptions{
		AffinityTTL:      config.SecondsPerDay,
		ContinuationMode: false,
	})
	ctx := context.Background()
	a1 := bindTestAccount(t, st, "user-legacy-zero")
	router.BindConversation(ctx, "conv-legacy-zero", a1)
	*clock += 3 * 3600
	if got := router.affinityOrRotate(ctx, "conv-legacy-zero"); got != a1 {
		t.Fatalf("legacy affinity with idle=0 = %q, want %q", got, a1)
	}
}

// seedConversationSpend 给账号写入余额，并记录对话在该账号上已消耗的积分（usage_events）。
func seedConversationSpend(t *testing.T, st *Store, accountID, conversationKey string, balance, spent float64) {
	t.Helper()
	ctx := context.Background()
	if _, err := st.DB().Write().ExecContext(ctx,
		"INSERT INTO credit_balance(account_id, balance, updated_at) VALUES(?,?,?) ON CONFLICT(account_id) DO UPDATE SET balance=excluded.balance",
		accountID, balance, 1); err != nil {
		t.Fatalf("seed balance: %v", err)
	}
	if _, err := st.DB().Write().ExecContext(ctx,
		"INSERT INTO usage_events(request_id, account_id, provider, conversation_key, credits, created_at) VALUES(?,?,?,?,?,?)",
		"req-"+conversationKey, accountID, "trae", conversationKey, spent, 1); err != nil {
		t.Fatalf("seed usage: %v", err)
	}
}

// 旧规则（服务端续聊关闭）：同一会话在绑定账号上累计消耗达到其余额的 RotationCreditShare
// 比例后断开粘性，下次请求重新选号。
func TestLegacyCreditShareBreaksAffinityWhenContinuationOff(t *testing.T) {
	st, router, _ := newAffinityTestRouter(t, RouterOptions{
		AffinityTTL:         config.SecondsPerDay,
		ContinuationMode:    false,
		RotationCreditShare: 0.5,
	})
	ctx := context.Background()
	a1 := bindTestAccount(t, st, "user-credit-share")
	bindTestAccount(t, st, "user-credit-share-2")
	router.BindConversation(ctx, "conv-credit-share", a1)
	seedConversationSpend(t, st, a1, "conv-credit-share", 100, 60)

	if got := router.affinityOrRotate(ctx, "conv-credit-share"); got != "" {
		t.Fatalf("legacy affinity after spending 60%% of balance = %q, want empty", got)
	}
	policy := model.PickPolicy{ConversationKey: "conv-credit-share", Model: "ide-m"}
	if _, err := router.Pick(ctx, policy); err != nil {
		t.Fatalf("Pick after credit-share rotation: %v", err)
	}
}

// 旧规则下消耗未达到占比阈值时仍保持粘性；恰好达到阈值即换号（>= 判定）。
func TestLegacyCreditShareKeepsAffinityBelowThreshold(t *testing.T) {
	st, router, _ := newAffinityTestRouter(t, RouterOptions{
		AffinityTTL:         config.SecondsPerDay,
		ContinuationMode:    false,
		RotationCreditShare: 0.5,
	})
	ctx := context.Background()
	a1 := bindTestAccount(t, st, "user-credit-below")
	router.BindConversation(ctx, "conv-credit-below", a1)
	seedConversationSpend(t, st, a1, "conv-credit-below", 100, 49)
	if got := router.affinityOrRotate(ctx, "conv-credit-below"); got != a1 {
		t.Fatalf("legacy affinity below share threshold = %q, want %q", got, a1)
	}
	if _, err := st.DB().Write().ExecContext(ctx, "UPDATE usage_events SET credits = 50 WHERE request_id = ?", "req-conv-credit-below"); err != nil {
		t.Fatalf("update usage: %v", err)
	}
	if got := router.affinityOrRotate(ctx, "conv-credit-below"); got != "" {
		t.Fatalf("legacy affinity at share threshold = %q, want empty", got)
	}
}

// 服务端续聊开启：即使消耗超过占比阈值也忽略 RotationCreditShare，保持粘性。
func TestCreditShareIgnoredWhenContinuationOn(t *testing.T) {
	st, router, _ := newAffinityTestRouter(t, RouterOptions{
		AffinityTTL:         config.SecondsPerDay,
		ContinuationMode:    true,
		RotationCreditShare: 0.5,
	})
	ctx := context.Background()
	a1 := bindTestAccount(t, st, "user-credit-on")
	bindTestAccount(t, st, "user-credit-on-2")
	router.BindConversation(ctx, "conv-credit-on", a1)
	seedConversationSpend(t, st, a1, "conv-credit-on", 100, 60)

	if got := router.affinityOrRotate(ctx, "conv-credit-on"); got != a1 {
		t.Fatalf("continuation affinity after spending 60%% of balance = %q, want sticky %q", got, a1)
	}
	policy := model.PickPolicy{ConversationKey: "conv-credit-on", Model: "ide-m"}
	rec, err := router.Pick(ctx, policy)
	if err != nil || rec.ID != a1 {
		t.Fatalf("Pick with continuation on = %+v err=%v, want %s", rec, err, a1)
	}
}

// 超过 AffinityTTL 才断开粘性，并清理绑定。
func TestAffinityBreaksAtTTLExpiry(t *testing.T) {
	st, router, clock := newAffinityTestRouter(t, RouterOptions{AffinityTTL: 3600})
	ctx := context.Background()
	a1 := bindTestAccount(t, st, "user-ttl-1")
	router.BindConversation(ctx, "conv-ttl", a1)

	*clock += 3600 - 1
	if got := router.affinityOrRotate(ctx, "conv-ttl"); got != a1 {
		t.Fatalf("affinity just before TTL = %q, want %q", got, a1)
	}
	*clock += 2 // 超过 TTL
	if got := router.affinityOrRotate(ctx, "conv-ttl"); got != "" {
		t.Fatalf("affinity after TTL expiry = %q, want empty", got)
	}
	if _, _, ok := st.ConversationAffinity(ctx, "conv-ttl"); ok {
		t.Fatal("expired affinity should be unbound")
	}
}

// 绑定账号余额 <= 0 时断开粘性。
func TestAffinityBreaksWhenBalanceExhausted(t *testing.T) {
	st, router, _ := newAffinityTestRouter(t, RouterOptions{AffinityTTL: config.SecondsPerDay})
	ctx := context.Background()
	a1 := bindTestAccount(t, st, "user-bal-1")
	router.BindConversation(ctx, "conv-bal", a1)
	if _, err := st.DB().Write().ExecContext(ctx,
		"INSERT INTO credit_balance(account_id, balance, updated_at) VALUES(?,?,?) ON CONFLICT(account_id) DO UPDATE SET balance=excluded.balance",
		a1, 0.0, 1); err != nil {
		t.Fatalf("seed balance: %v", err)
	}
	if got := router.affinityOrRotate(ctx, "conv-bal"); got != "" {
		t.Fatalf("affinity with zero balance = %q, want empty", got)
	}
	if _, err := st.DB().Write().ExecContext(ctx, "UPDATE credit_balance SET balance = 50 WHERE account_id = ?", a1); err != nil {
		t.Fatalf("update balance: %v", err)
	}
	if got := router.affinityOrRotate(ctx, "conv-bal"); got != a1 {
		t.Fatalf("affinity with positive balance = %q, want %q", got, a1)
	}
}

// 单个对话最多绑定 5 个不同账号：到上限后新账号不再形成粘性，已在集合内的账号照常返回。
func TestAffinityCapsDistinctAccountsPerConversation(t *testing.T) {
	st, router, _ := newAffinityTestRouter(t, RouterOptions{AffinityTTL: config.SecondsPerDay})
	ctx := context.Background()
	if got := router.ConversationBoundAccounts(ctx, "conv-cap"); got != 0 {
		t.Fatalf("initial bound accounts = %d, want 0", got)
	}
	var ids []string
	for i := 0; i < 5; i++ {
		ids = append(ids, bindTestAccount(t, st, "user-cap-"+string(rune('a'+i))))
		if i > 0 {
			markAccountUnavailable(t, st, ids[i-1])
		}
		router.BindConversation(ctx, "conv-cap", ids[i])
	}
	if got := router.ConversationBoundAccounts(ctx, "conv-cap"); got != 5 {
		t.Fatalf("bound accounts after 5 binds = %d, want 5", got)
	}
	// 重复绑定已在集合内的账号不计数（原绑定不可用时仍允许改绑）。
	markAccountUnavailable(t, st, ids[4])
	router.BindConversation(ctx, "conv-cap", ids[0])
	if got := router.ConversationBoundAccounts(ctx, "conv-cap"); got != 5 {
		t.Fatalf("rebinding same account changed count to %d, want 5", got)
	}
	// 当前绑定账号在集合内：仍保持粘性。
	if got := router.affinityOrRotate(ctx, "conv-cap"); got != ids[0] {
		t.Fatalf("affinity for in-set account = %q, want %q", got, ids[0])
	}
	// 第 6 个账号：不再形成粘性，也不改写粘性行（避免粘性指向一个不被承认的账号）。
	sixth := bindTestAccount(t, st, "user-cap-sixth")
	markAccountUnavailable(t, st, ids[0])
	router.BindConversation(ctx, "conv-cap", sixth)
	if cur, _, ok := st.ConversationAffinity(ctx, "conv-cap"); !ok || cur != ids[0] {
		t.Fatalf("binding should stay on last recorded account %q, got %q ok=%v", ids[0], cur, ok)
	}
	if st.ConversationHasBoundAccount(ctx, "conv-cap", sixth) {
		t.Fatal("6th account must not be recorded in bound-account history")
	}
	// 请求仍能正常选号。
	if _, err := router.Pick(ctx, model.PickPolicy{ConversationKey: "conv-cap", Model: "ide-m"}); err != nil {
		t.Fatalf("Pick after cap should still succeed: %v", err)
	}
}

// 上限默认 5：未显式配置时也生效。
func TestMaxConversationAccountsDefaultsToFive(t *testing.T) {
	st, router, _ := newAffinityTestRouter(t, RouterOptions{AffinityTTL: config.SecondsPerDay})
	ctx := context.Background()
	var last string
	for i := 0; i < 5; i++ {
		id := bindTestAccount(t, st, "user-def-"+string(rune('a'+i)))
		if last != "" {
			markAccountUnavailable(t, st, last)
		}
		router.BindConversation(ctx, "conv-def", id)
		last = id
	}
	if got := router.ConversationBoundAccounts(ctx, "conv-def"); got != 5 {
		t.Fatalf("bound accounts = %d, want 5", got)
	}
	sixth := bindTestAccount(t, st, "user-def-sixth")
	markAccountUnavailable(t, st, last)
	router.BindConversation(ctx, "conv-def", sixth)
	if st.ConversationHasBoundAccount(ctx, "conv-def", sixth) {
		t.Fatal("default cap 5 not applied: 6th account recorded in bound-account history")
	}
	if cur, _, ok := st.ConversationAffinity(ctx, "conv-def"); !ok || cur != last {
		t.Fatalf("default cap not applied: binding moved to %q ok=%v, want stay %q", cur, ok, last)
	}
}

// markAccountUnavailable 把账号标成不可用（冷却），模拟换号场景；粘在可用账号上时不允许被其他账号抢走。
func markAccountUnavailable(t *testing.T, st *Store, accountID string) {
	t.Helper()
	if _, err := st.DB().Write().ExecContext(context.Background(),
		"UPDATE accounts SET status = 'cooldown', cooldown_until = 0 WHERE id = ?", accountID); err != nil {
		t.Fatalf("mark account unavailable %s: %v", accountID, err)
	}
}
