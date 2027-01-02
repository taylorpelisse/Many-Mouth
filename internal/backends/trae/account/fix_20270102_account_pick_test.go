package account

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/model"
)

func seedPickFixBalance(t *testing.T, st *Store, accountID string, bal float64) {
	t.Helper()
	if _, err := st.DB().Write().ExecContext(context.Background(),
		"INSERT INTO credit_balance(account_id, balance, updated_at) VALUES(?,?,?) ON CONFLICT(account_id) DO UPDATE SET balance=excluded.balance",
		accountID, bal, time.Now().Unix()); err != nil {
		t.Fatalf("seed balance %s: %v", accountID, err)
	}
}

// 并发溢出选到 B 后，B 的成功回调不得改写信道粘性；A 空出来后下一轮仍应回到 A。
func TestAccountPickOverflowDoesNotStealAffinity(t *testing.T) {
	st, router, _ := newAffinityTestRouter(t, RouterOptions{
		AffinityTTL: config.SecondsPerDay, ContinuationMode: true, DefaultConcurrency: 3,
	})
	ctx := context.Background()
	a := bindTestAccount(t, st, "pick-ovf-a")
	b := bindTestAccount(t, st, "pick-ovf-b")
	seedPickFixBalance(t, st, a, 100)
	seedPickFixBalance(t, st, b, 100)
	if _, err := st.DB().Write().ExecContext(ctx, "UPDATE accounts SET concurrency_limit = 1 WHERE id = ?", a); err != nil {
		t.Fatalf("set cap: %v", err)
	}
	conv := "conv-pick-ovf"
	router.BindConversation(ctx, conv, a)
	router.Acquire(ctx, a)
	rec, err := router.Pick(ctx, model.PickPolicy{ConversationKey: conv, Model: "ide-m"})
	if err != nil {
		t.Fatalf("pick overflow: %v", err)
	}
	if rec.ID != b {
		t.Fatalf("overflow pick = %s, want B=%s", rec.ID, b)
	}
	// 模拟溢出请求成功后的成功回调改绑。
	router.BindConversation(ctx, conv, rec.ID)
	if bound, _, _ := st.ConversationAffinity(ctx, conv); bound != a {
		t.Fatalf("affinity after overflow bind = %s, want still A=%s", bound, a)
	}
	router.Release(ctx, a)
	rec2, err := router.Pick(ctx, model.PickPolicy{ConversationKey: conv, Model: "ide-m"})
	if err != nil {
		t.Fatalf("pick after release: %v", err)
	}
	if rec2.ID != a {
		t.Fatalf("pick after A released = %s, want A=%s", rec2.ID, a)
	}
}

// 达到 MaxConversationAccounts 上限后，新账号不得改写粘性行。
func TestAccountPickCapDoesNotWritePhantomBinding(t *testing.T) {
	st, router, _ := newAffinityTestRouter(t, RouterOptions{
		AffinityTTL: config.SecondsPerDay, ContinuationMode: true,
		MaxConversationAccounts: 5, DefaultConcurrency: 3,
	})
	ctx := context.Background()
	var accts []string
	for i := 0; i < 7; i++ {
		accts = append(accts, bindTestAccount(t, st, fmt.Sprintf("pick-max-%d", i)))
		seedPickFixBalance(t, st, accts[i], 100)
	}
	conv := "conv-pick-max"
	for i := 0; i < 5; i++ {
		if i > 0 {
			markAccountUnavailable(t, st, accts[i-1])
		}
		router.BindConversation(ctx, conv, accts[i])
	}
	if got := router.ConversationBoundAccounts(ctx, conv); got != 5 {
		t.Fatalf("bound accounts = %d, want 5", got)
	}
	markAccountUnavailable(t, st, accts[4])
	router.BindConversation(ctx, conv, accts[5])
	if bound, _, _ := st.ConversationAffinity(ctx, conv); bound != accts[4] {
		t.Fatalf("6th account overwrote binding: got %s, want stay %s", bound, accts[4])
	}
	if st.ConversationHasBoundAccount(ctx, conv, accts[5]) {
		t.Fatal("6th account must not enter bound-account history")
	}
}

// PickAndAcquire 原子占用：并发需求不超过总容量时不应超卖任何账号。
func TestAccountPickAndAcquireNoOversubscription(t *testing.T) {
	st := round4Store(t)
	ctx := context.Background()
	var accts []string
	for i := 0; i < 3; i++ {
		id := bindTestAccount(t, st, fmt.Sprintf("pick-burst-%d", i))
		seedPickFixBalance(t, st, id, 100)
		accts = append(accts, id)
	}
	router := NewRouter(st, RouterOptions{
		AffinityTTL: config.SecondsPerDay, ContinuationMode: true, DefaultConcurrency: 3,
	})
	defer router.Close()
	const N = 9
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < N; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if _, err := router.PickAndAcquire(ctx, model.PickPolicy{Model: "ide-m"}); err != nil {
				t.Errorf("PickAndAcquire: %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()
	for _, id := range accts {
		if n := router.Inflight(ctx, id); n != 3 {
			t.Fatalf("inflight[%s] = %d, want 3 (no oversubscription, no idle slot)", id, n)
		}
	}
}

// 全满兜底按容量比例选最不拥挤的账号，而不是原始 inflight 最小的账号。
func TestAccountPickAllFullFallbackUsesRatio(t *testing.T) {
	st, router, _ := newAffinityTestRouter(t, RouterOptions{
		AffinityTTL: config.SecondsPerDay, ContinuationMode: true, DefaultConcurrency: 3,
	})
	ctx := context.Background()
	a := bindTestAccount(t, st, "pick-full-a")
	b := bindTestAccount(t, st, "pick-full-b")
	seedPickFixBalance(t, st, a, 100)
	seedPickFixBalance(t, st, b, 100)
	if _, err := st.DB().Write().ExecContext(ctx, "UPDATE accounts SET concurrency_limit = 1 WHERE id = ?", a); err != nil {
		t.Fatalf("cap a: %v", err)
	}
	if _, err := st.DB().Write().ExecContext(ctx, "UPDATE accounts SET concurrency_limit = 10 WHERE id = ?", b); err != nil {
		t.Fatalf("cap b: %v", err)
	}
	for i := 0; i < 3; i++ {
		router.Acquire(ctx, a) // 3/1，超载 3 倍
	}
	for i := 0; i < 10; i++ {
		router.Acquire(ctx, b) // 10/10，正好满载
	}
	rec, err := router.Pick(ctx, model.PickPolicy{Model: "ide-m"})
	if err != nil {
		t.Fatalf("pick: %v", err)
	}
	if rec.ID != b {
		t.Fatalf("all-full fallback = %s, want B=%s (least overloaded by ratio)", rec.ID, b)
	}
}
