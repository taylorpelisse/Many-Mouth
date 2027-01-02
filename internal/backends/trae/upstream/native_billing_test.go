package upstream

import (
	"context"
	"math"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

type billingInjectResult struct {
	requestID string
	cached    int
	credits   float64
	estimated bool
}

func TestNativeBillingBeforeDoesNotBlockOnFetch(t *testing.T) {
	started := make(chan struct{}, 4)
	release := make(chan struct{})
	injected := make(chan billingInjectResult, 8)
	fetch := func(ctx context.Context, token, sessionID string) (map[string]float64, bool) {
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
		return map[string]float64{"input_tokens": 150, "cached_tokens": 30, "credits": 3}, true
	}
	tracker := NewNativeBillingTracker(fetch, func(requestID string, cachedTokens int, credits float64, estimated bool, _ int) {
		injected <- billingInjectResult{requestID: requestID, cached: cachedTokens, credits: credits, estimated: estimated}
	}, nil)
	tracker.pollInterval = 10 * time.Millisecond
	tracker.pollTimeout = 2 * time.Second
	defer tracker.Close()
	ctx := context.Background()
	tracker.Before(ctx, "sess", "tok", "req-1", "acct", "model")
	tracker.After(ctx, "sess", "req-1", 100, 100, 0, 10, 0)
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("background fetch did not start")
	}

	done := make(chan struct{})
	go func() {
		tracker.Before(ctx, "sess", "tok", "req-2", "acct", "model")
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(150 * time.Millisecond):
		t.Fatal("Before blocked on upstream fetch")
	}

	close(release)
	// req-2 尚未 After，本轮 fetch 不得结算，避免旧轮吃掉新轮输入。
	select {
	case got := <-injected:
		t.Fatalf("unexpected settlement while req-2 unrecorded: %+v", got)
	case <-time.After(60 * time.Millisecond):
	}

	tracker.After(ctx, "sess", "req-2", 50, 50, 0, 5, 0)
	got := map[string]billingInjectResult{}
	for len(got) < 2 {
		select {
		case item := <-injected:
			got[item.requestID] = item
		case <-time.After(time.Second):
			t.Fatalf("combined settlement injected = %+v, want req-1 and req-2", got)
		}
	}
	if got["req-1"].credits != 2 || got["req-2"].credits != 1 || got["req-1"].cached != 20 || got["req-2"].cached != 10 {
		t.Fatalf("injections = %+v, want req-1 20/2 and req-2 10/1", got)
	}
	select {
	case extra := <-injected:
		t.Fatalf("unexpected extra injection: %+v", extra)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestNativeBillingTwoRoundsSettleOnce(t *testing.T) {
	injected := make(chan billingInjectResult, 8)
	fetch := func(ctx context.Context, token, sessionID string) (map[string]float64, bool) {
		return map[string]float64{"input_tokens": 150, "cached_tokens": 30, "credits": 2}, true
	}
	tracker := NewNativeBillingTracker(fetch, func(requestID string, cachedTokens int, credits float64, estimated bool, _ int) {
		injected <- billingInjectResult{requestID: requestID, cached: cachedTokens, credits: credits, estimated: estimated}
	}, nil)
	tracker.pollInterval = 5 * time.Millisecond
	tracker.pollTimeout = 2 * time.Second
	defer tracker.Close()
	ctx := context.Background()
	tracker.Before(ctx, "sess", "tok", "req-1", "acct", "model")
	tracker.After(ctx, "sess", "req-1", 100, 100, 0, 10, 0)
	tracker.Before(ctx, "sess", "tok", "req-2", "acct", "model")
	tracker.After(ctx, "sess", "req-2", 50, 50, 0, 5, 0)
	seen := map[string]int{}
	deadline := time.After(time.Second)
	for len(seen) < 2 {
		select {
		case got := <-injected:
			seen[got.requestID]++
			if got.estimated {
				t.Fatalf("unexpected estimated injection: %+v", got)
			}
		case <-deadline:
			t.Fatalf("injections = %+v, want both rounds", seen)
		}
	}
	select {
	case extra := <-injected:
		t.Fatalf("duplicate injection: %+v", extra)
	case <-time.After(80 * time.Millisecond):
	}
	if seen["req-1"] != 1 || seen["req-2"] != 1 {
		t.Fatalf("injection counts = %+v, want each round once", seen)
	}
}

func TestNativeBillingEstimateThenRealRoundNotDoubleCount(t *testing.T) {
	injected := make(chan billingInjectResult, 8)
	var realReady atomic.Bool
	fetch := func(ctx context.Context, token, sessionID string) (map[string]float64, bool) {
		if !realReady.Load() {
			return nil, false
		}
		return map[string]float64{"input_tokens": 150, "cached_tokens": 30, "credits": 2}, true
	}
	estimate := func(accountID string, promptTokens int, model string, completionTokens, cachedTokens int) (int, float64) {
		return 7, 0.25
	}
	tracker := NewNativeBillingTracker(fetch, func(requestID string, cachedTokens int, credits float64, estimated bool, _ int) {
		injected <- billingInjectResult{requestID: requestID, cached: cachedTokens, credits: credits, estimated: estimated}
	}, estimate)
	tracker.pollInterval = 5 * time.Millisecond
	tracker.pollTimeout = 25 * time.Millisecond
	defer tracker.Close()
	ctx := context.Background()
	tracker.Before(ctx, "sess", "tok", "req-est", "acct", "model")
	tracker.After(ctx, "sess", "req-est", 100, 100, 0, 10, 0)
	select {
	case got := <-injected:
		if got.requestID != "req-est" || got.cached != 7 || got.credits != 0.25 || !got.estimated {
			t.Fatalf("estimate injection = %+v, want req-est 7/0.25 estimated", got)
		}
	case <-time.After(time.Second):
		t.Fatal("estimate fallback did not inject")
	}

	realReady.Store(true)
	tracker.Before(ctx, "sess", "tok", "req-real", "acct", "model")
	tracker.After(ctx, "sess", "req-real", 50, 50, 0, 5, 0)
	select {
	case got := <-injected:
		if got.requestID != "req-real" || got.estimated {
			t.Fatalf("real injection = %+v, want req-real non-estimated", got)
		}
		if got.credits != 1.75 || got.cached != 23 {
			t.Fatalf("real injection = %+v, want credits 1.75 cached 23 after offsets", got)
		}
	case <-time.After(time.Second):
		t.Fatal("real round did not settle")
	}
	select {
	case extra := <-injected:
		t.Fatalf("estimated round was billed again: %+v", extra)
	case <-time.After(80 * time.Millisecond):
	}
}

func TestNativeBillingCloseCancelsFetchAndIgnoresLateCalls(t *testing.T) {
	started := make(chan struct{})
	fetch := func(ctx context.Context, token, sessionID string) (map[string]float64, bool) {
		close(started)
		<-ctx.Done()
		return nil, false
	}
	tracker := NewNativeBillingTracker(fetch, nil, nil)
	tracker.pollInterval = 5 * time.Millisecond
	tracker.pollTimeout = 2 * time.Second
	ctx := context.Background()
	tracker.Before(ctx, "sess", "tok", "req-1", "acct", "model")
	tracker.After(ctx, "sess", "req-1", 100, 100, 0, 10, 0)
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("fetch did not start")
	}
	done := make(chan struct{})
	go func() {
		tracker.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Close did not cancel in-flight fetch and wait")
	}
	// Close 后再登记不应重新创建状态或启动 worker。
	tracker.Before(ctx, "sess", "tok", "req-2", "acct", "model")
	tracker.After(ctx, "sess", "req-2", 10, 10, 0, 1, 0)
	tracker.mu.Lock()
	if len(tracker.states) != 0 {
		t.Fatalf("states after Close = %d, want 0", len(tracker.states))
	}
	tracker.mu.Unlock()
}

func TestNativeBillingSingleWorkerPerSession(t *testing.T) {
	var active, maxActive, calls atomic.Int32
	fetch := func(ctx context.Context, token, sessionID string) (map[string]float64, bool) {
		calls.Add(1)
		cur := active.Add(1)
		for {
			old := maxActive.Load()
			if cur <= old || maxActive.CompareAndSwap(old, cur) {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
		active.Add(-1)
		return nil, false
	}
	tracker := NewNativeBillingTracker(fetch, nil, nil)
	tracker.pollInterval = 5 * time.Millisecond
	tracker.pollTimeout = 5 * time.Second
	defer tracker.Close()
	ctx := context.Background()
	for i := 0; i < 20; i++ {
		req := "req-" + strconv.Itoa(i)
		tracker.Before(ctx, "sess", "tok", req, "acct", "model")
		tracker.After(ctx, "sess", req, 100, 100, 0, 1, 0)
	}
	deadline := time.Now().Add(time.Second)
	for calls.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if calls.Load() < 2 {
		t.Fatalf("fetch calls = %d, want >= 2", calls.Load())
	}
	if max := maxActive.Load(); max > 1 {
		t.Fatalf("concurrent fetches for one session = %d, want <= 1", max)
	}
}

func waitBillingIdle(t *testing.T, tracker *NativeBillingTracker, sessionID string) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		tracker.mu.Lock()
		st := tracker.states[sessionID]
		idle := st == nil || !st.polling
		tracker.mu.Unlock()
		if idle {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("billing worker for %s did not exit", sessionID)
}

func TestNativeBillingSameSessionSecondRoundAfterIdleRecordsDeltaOnly(t *testing.T) {
	injected := make(chan billingInjectResult, 8)
	var secondPhase atomic.Bool
	fetch := func(ctx context.Context, token, sessionID string) (map[string]float64, bool) {
		if secondPhase.Load() {
			return map[string]float64{"input_tokens": 250, "cached_tokens": 50, "credits": 4}, true
		}
		return map[string]float64{"input_tokens": 150, "cached_tokens": 30, "credits": 2}, true
	}
	tracker := NewNativeBillingTracker(fetch, func(requestID string, cachedTokens int, credits float64, estimated bool, _ int) {
		injected <- billingInjectResult{requestID: requestID, cached: cachedTokens, credits: credits, estimated: estimated}
	}, nil)
	tracker.pollInterval = 5 * time.Millisecond
	tracker.pollTimeout = 2 * time.Second
	defer tracker.Close()
	ctx := context.Background()
	tracker.Before(ctx, "sess", "tok", "req-1", "acct", "model")
	tracker.After(ctx, "sess", "req-1", 100, 100, 0, 10, 0)
	select {
	case got := <-injected:
		if got.requestID != "req-1" || got.estimated || got.cached != 20 || got.credits != 2 {
			t.Fatalf("first injection = %+v, want req-1 cached 20 credits 2", got)
		}
	case <-time.After(time.Second):
		t.Fatal("first round did not settle")
	}
	// 等待 worker 退出（空闲）：此时状态与 floor 必须保留。
	waitBillingIdle(t, tracker, "sess")
	tracker.mu.Lock()
	st := tracker.states["sess"]
	if st == nil {
		tracker.mu.Unlock()
		t.Fatal("billing state deleted after settlement; floor would be lost")
	}
	if got := st.floor["input_tokens"]; got != 150 {
		tracker.mu.Unlock()
		t.Fatalf("floor input_tokens = %v, want 150", got)
	}
	tracker.mu.Unlock()

	secondPhase.Store(true)
	tracker.Before(ctx, "sess", "tok", "req-2", "acct", "model")
	tracker.After(ctx, "sess", "req-2", 50, 50, 0, 5, 0)
	select {
	case got := <-injected:
		if got.requestID != "req-2" || got.estimated {
			t.Fatalf("second injection = %+v, want req-2 real", got)
		}
		if got.credits != 2 || got.cached != 10 {
			t.Fatalf("second injection = %+v, want delta-only credits 2 cached 10", got)
		}
	case <-time.After(time.Second):
		t.Fatal("second round did not settle")
	}
	select {
	case extra := <-injected:
		t.Fatalf("duplicate injection: %+v", extra)
	case <-time.After(60 * time.Millisecond):
	}
}

func TestNativeBillingIdleStateTTLCleanup(t *testing.T) {
	injected := make(chan billingInjectResult, 8)
	fetch := func(ctx context.Context, token, sessionID string) (map[string]float64, bool) {
		if sessionID == "est" {
			return nil, false
		}
		return map[string]float64{"input_tokens": 150, "cached_tokens": 30, "credits": 2}, true
	}
	estimate := func(accountID string, promptTokens int, model string, completionTokens, cachedTokens int) (int, float64) {
		return 1, 0.1
	}
	tracker := NewNativeBillingTracker(fetch, func(requestID string, cachedTokens int, credits float64, estimated bool, _ int) {
		injected <- billingInjectResult{requestID: requestID, cached: cachedTokens, credits: credits, estimated: estimated}
	}, estimate)
	tracker.idleTTL = 25 * time.Millisecond
	tracker.pollInterval = 5 * time.Millisecond
	tracker.pollTimeout = 25 * time.Millisecond
	defer tracker.Close()
	ctx := context.Background()

	// 1) 已结算空闲会话：TTL 到期后由后续操作触发回收。
	tracker.Before(ctx, "idle", "tok", "req-idle", "acct", "model")
	tracker.After(ctx, "idle", "req-idle", 100, 100, 0, 10, 0)
	select {
	case <-injected:
	case <-time.After(time.Second):
		t.Fatal("idle round did not settle")
	}
	waitBillingIdle(t, tracker, "idle")

	// 2) 活跃在途会话：即使 updatedAt 很旧也不能被清理。
	tracker.Before(ctx, "active", "tok", "req-active", "acct", "model")
	tracker.mu.Lock()
	if tracker.states["active"] == nil {
		tracker.mu.Unlock()
		t.Fatal("missing active state")
	}
	tracker.states["active"].updatedAt = time.Now().Add(-time.Hour)
	tracker.mu.Unlock()

	// 3) 估算兜底产生的偏移状态（无轮次、无 worker）也按 TTL 回收。
	tracker.Before(ctx, "est", "tok", "req-est", "acct", "model")
	tracker.After(ctx, "est", "req-est", 100, 100, 0, 10, 0)
	select {
	case got := <-injected:
		if !got.estimated {
			t.Fatalf("est injection = %+v, want estimated", got)
		}
	case <-time.After(time.Second):
		t.Fatal("estimate fallback did not inject")
	}
	waitBillingIdle(t, tracker, "est")

	time.Sleep(40 * time.Millisecond)
	tracker.Before(ctx, "trigger", "tok", "req-trigger", "acct", "model")
	tracker.mu.Lock()
	_, idleExists := tracker.states["idle"]
	_, activeExists := tracker.states["active"]
	_, estExists := tracker.states["est"]
	tracker.mu.Unlock()
	if idleExists {
		t.Fatal("expired idle state was not pruned")
	}
	if estExists {
		t.Fatal("expired estimated-offset state was not pruned")
	}
	if !activeExists {
		t.Fatal("active in-flight state must not be pruned")
	}
}

func TestNativeBillingConcurrentBeforePreservesInflightRounds(t *testing.T) {
	injected := make(chan billingInjectResult, 8)
	fetch := func(ctx context.Context, token, sessionID string) (map[string]float64, bool) {
		return map[string]float64{"input_tokens": 150, "cached_tokens": 30, "credits": 3}, true
	}
	tracker := NewNativeBillingTracker(fetch, func(requestID string, cachedTokens int, credits float64, estimated bool, _ int) {
		injected <- billingInjectResult{requestID: requestID, cached: cachedTokens, credits: credits, estimated: estimated}
	}, nil)
	tracker.pollInterval = 5 * time.Millisecond
	tracker.pollTimeout = 2 * time.Second
	defer tracker.Close()
	ctx := context.Background()
	tracker.Before(ctx, "sess", "tok", "req-a", "acct", "model")
	tracker.Before(ctx, "sess", "tok", "req-b", "acct", "model")
	tracker.mu.Lock()
	rounds := len(tracker.states["sess"].rounds)
	tracker.mu.Unlock()
	if rounds != 2 {
		t.Fatalf("in-flight rounds = %d, want 2", rounds)
	}

	// After 交错：req-b 尚未 After 前不得单独结算 req-a。
	tracker.After(ctx, "sess", "req-a", 100, 100, 0, 10, 0)
	time.Sleep(40 * time.Millisecond)
	select {
	case got := <-injected:
		t.Fatalf("unexpected settlement while concurrent req-b unrecorded: %+v", got)
	default:
	}
	tracker.After(ctx, "sess", "req-b", 50, 50, 0, 5, 0)
	got := map[string]billingInjectResult{}
	deadline := time.After(time.Second)
	for len(got) < 2 {
		select {
		case item := <-injected:
			got[item.requestID] = item
		case <-deadline:
			t.Fatalf("injections = %+v, want both rounds", got)
		}
	}
	if got["req-a"].credits != 2 || got["req-b"].credits != 1 || got["req-a"].cached != 20 || got["req-b"].cached != 10 {
		t.Fatalf("injections = %+v, want req-a 20/2 req-b 10/1", got)
	}
	select {
	case extra := <-injected:
		t.Fatalf("duplicate injection: %+v", extra)
	case <-time.After(60 * time.Millisecond):
	}
}

func TestNativeBillingBeforeReplacesDuplicateAndStalePlaceholders(t *testing.T) {
	tracker := NewNativeBillingTracker(func(ctx context.Context, token, sessionID string) (map[string]float64, bool) {
		return nil, false
	}, nil, nil)
	defer tracker.Close()
	ctx := context.Background()
	tracker.Before(ctx, "sess", "tok", "req-same", "acct", "model")
	tracker.Before(ctx, "sess", "tok", "req-same", "acct", "model")
	tracker.mu.Lock()
	if got := len(tracker.states["sess"].rounds); got != 1 {
		tracker.mu.Unlock()
		t.Fatalf("rounds after duplicate Before = %d, want 1", got)
	}
	tracker.mu.Unlock()

	tracker.Before(ctx, "sess", "tok", "req-old", "acct", "model")
	tracker.mu.Lock()
	for _, r := range tracker.states["sess"].rounds {
		if r.RequestID == "req-old" {
			r.registeredAt = time.Now().Add(-2 * nativeBillingStaleRoundAge)
		}
	}
	tracker.mu.Unlock()
	tracker.Before(ctx, "sess", "tok", "req-keep", "acct", "model")
	tracker.mu.Lock()
	st := tracker.states["sess"]
	ids := map[string]bool{}
	for _, r := range st.rounds {
		ids[r.RequestID] = true
	}
	tracker.mu.Unlock()
	if ids["req-old"] {
		t.Fatal("stale placeholder should be pruned on next Before")
	}
	if !ids["req-same"] || !ids["req-keep"] {
		t.Fatalf("remaining rounds = %#v, want req-same and req-keep", ids)
	}
}

func TestNativeBillingEstimateFallbackAfterWindow(t *testing.T) {
	injected := make(chan billingInjectResult, 2)
	var estimateCalls atomic.Int32
	fetch := func(ctx context.Context, token, sessionID string) (map[string]float64, bool) {
		return nil, false
	}
	estimate := func(accountID string, promptTokens int, model string, completionTokens, cachedTokens int) (int, float64) {
		estimateCalls.Add(1)
		return 7, 0.25
	}
	tracker := NewNativeBillingTracker(fetch, func(requestID string, cachedTokens int, credits float64, estimated bool, _ int) {
		injected <- billingInjectResult{requestID: requestID, cached: cachedTokens, credits: credits, estimated: estimated}
	}, estimate)
	tracker.pollInterval = 5 * time.Millisecond
	tracker.pollTimeout = 30 * time.Millisecond
	defer tracker.Close()
	ctx := context.Background()
	tracker.Before(ctx, "sess", "tok", "req-est", "acct", "model")
	tracker.After(ctx, "sess", "req-est", 100, 80, 0, 10, 0)
	select {
	case got := <-injected:
		if got.requestID != "req-est" || got.cached != 7 || got.credits != 0.25 || !got.estimated {
			t.Fatalf("injection = %+v, want estimated req-est 7/0.25", got)
		}
	case <-time.After(time.Second):
		t.Fatal("estimate fallback did not inject")
	}
	if estimateCalls.Load() != 1 {
		t.Fatalf("estimate calls = %d, want 1", estimateCalls.Load())
	}
}

func TestNativeBillingIdleTTLConfigurationKeepsFloorWithinTTL(t *testing.T) {
	injected := make(chan billingInjectResult, 8)
	fetch := func(ctx context.Context, token, sessionID string) (map[string]float64, bool) {
		return map[string]float64{"input_tokens": 150, "cached_tokens": 30, "credits": 2}, true
	}
	tracker := NewNativeBillingTracker(fetch, func(requestID string, cachedTokens int, credits float64, estimated bool, _ int) {
		injected <- billingInjectResult{requestID: requestID, cached: cachedTokens, credits: credits, estimated: estimated}
	}, nil)
	tracker.pollInterval = 5 * time.Millisecond
	tracker.pollTimeout = 2 * time.Second
	defer tracker.Close()
	tracker.SetIdleTTL(time.Hour)
	if got := tracker.IdleTTL(); got != time.Hour {
		t.Fatalf("idleTTL = %v, want 1h", got)
	}
	tracker.SetIdleTTL(0)
	if got := tracker.IdleTTL(); got != defaultNativeBillingIdleTTL || got < 24*time.Hour {
		t.Fatalf("default idleTTL = %v, want safe default >= 24h", got)
	}
	tracker.SetIdleTTL(time.Hour)
	ctx := context.Background()
	tracker.Before(ctx, "sess", "tok", "req-1", "acct", "model")
	tracker.After(ctx, "sess", "req-1", 100, 100, 0, 10, 0)
	select {
	case got := <-injected:
		if got.requestID != "req-1" || got.credits != 2 || got.cached != 20 {
			t.Fatalf("first injection = %+v, want req-1 20/2", got)
		}
	case <-time.After(time.Second):
		t.Fatal("first round did not settle")
	}
	waitBillingIdle(t, tracker, "sess")
	tracker.mu.Lock()
	st := tracker.states["sess"]
	if st == nil {
		tracker.mu.Unlock()
		t.Fatal("missing billing state")
	}
	// 45 分钟前空闲：超过旧 30m 默认值，但在配置的 1h TTL 内，floor 必须保留。
	st.updatedAt = time.Now().Add(-45 * time.Minute)
	tracker.mu.Unlock()
	tracker.Before(ctx, "trigger", "tok", "req-trigger", "acct", "model")
	tracker.mu.Lock()
	st = tracker.states["sess"]
	if st == nil || st.floor["input_tokens"] != 150 {
		tracker.mu.Unlock()
		t.Fatalf("state/floor lost inside configured TTL: %+v", st)
	}
	tracker.mu.Unlock()
	// 超过配置 TTL 后由下一次 Before 回收，验证 SetIdleTTL 真正生效。
	tracker.mu.Lock()
	tracker.states["sess"].updatedAt = time.Now().Add(-2 * time.Hour)
	tracker.mu.Unlock()
	tracker.Before(ctx, "trigger2", "tok", "req-trigger2", "acct", "model")
	tracker.mu.Lock()
	_, stillThere := tracker.states["sess"]
	tracker.mu.Unlock()
	if stillThere {
		t.Fatal("expired billing state was not pruned after configured TTL")
	}
}

func TestNativeBillingFetchCutoffKeepsNewRoundDuringFetch(t *testing.T) {
	injected := make(chan billingInjectResult, 8)
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	var calls atomic.Int32
	fetch := func(ctx context.Context, token, sessionID string) (map[string]float64, bool) {
		if calls.Add(1) == 1 {
			started <- struct{}{}
			<-release
			return map[string]float64{"input_tokens": 150, "cached_tokens": 30, "credits": 3}, true
		}
		return map[string]float64{"input_tokens": 200, "cached_tokens": 40, "credits": 4}, true
	}
	tracker := NewNativeBillingTracker(fetch, func(requestID string, cachedTokens int, credits float64, estimated bool, _ int) {
		injected <- billingInjectResult{requestID: requestID, cached: cachedTokens, credits: credits, estimated: estimated}
	}, nil)
	tracker.pollInterval = 5 * time.Millisecond
	tracker.pollTimeout = 2 * time.Second
	defer tracker.Close()
	ctx := context.Background()
	tracker.Before(ctx, "sess", "tok", "req-1", "acct", "model")
	tracker.After(ctx, "sess", "req-1", 100, 100, 0, 10, 0)
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("background fetch did not start")
	}
	// fetch 阻塞期间新登记并 After 第二轮；本轮 fetch 快照必须被放弃，下一轮合并结算 R1/R2。
	tracker.Before(ctx, "sess", "tok", "req-2", "acct", "model")
	tracker.After(ctx, "sess", "req-2", 50, 50, 0, 5, 0)
	close(release)
	var got []billingInjectResult
	deadline := time.After(2 * time.Second)
	for len(got) < 2 {
		select {
		case item := <-injected:
			got = append(got, item)
		case <-deadline:
			t.Fatalf("injections = %+v, want req-1 then req-2", got)
		}
	}
	if got[0].requestID != "req-1" || got[0].cached != 20 || math.Abs(got[0].credits-2.6667) > 1e-4 {
		t.Fatalf("first injection = %+v, want req-1 20/2.6667 from combined totals", got[0])
	}
	if got[1].requestID != "req-2" || got[1].cached != 10 || math.Abs(got[1].credits-1.3333) > 1e-4 {
		t.Fatalf("second injection = %+v, want req-2 10/1.3333 from combined totals", got[1])
	}
	if calls.Load() < 2 {
		t.Fatalf("fetch calls = %d, want >= 2", calls.Load())
	}
	select {
	case extra := <-injected:
		t.Fatalf("unexpected extra injection: %+v", extra)
	case <-time.After(60 * time.Millisecond):
	}
}

func TestNativeBillingFetchCutoffTotalsAlreadyIncludeNewRound(t *testing.T) {
	injected := make(chan billingInjectResult, 8)
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	var calls atomic.Int32
	totals := map[string]float64{"input_tokens": 200, "cached_tokens": 40, "credits": 4}
	fetch := func(ctx context.Context, token, sessionID string) (map[string]float64, bool) {
		if calls.Add(1) == 1 {
			started <- struct{}{}
			<-release
		}
		return totals, true
	}
	tracker := NewNativeBillingTracker(fetch, func(requestID string, cachedTokens int, credits float64, estimated bool, _ int) {
		injected <- billingInjectResult{requestID: requestID, cached: cachedTokens, credits: credits, estimated: estimated}
	}, nil)
	tracker.pollInterval = 5 * time.Millisecond
	tracker.pollTimeout = 2 * time.Second
	defer tracker.Close()
	ctx := context.Background()
	tracker.Before(ctx, "sess", "tok", "req-1", "acct", "model")
	tracker.After(ctx, "sess", "req-1", 100, 100, 0, 10, 0)
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("background fetch did not start")
	}
	// fetch 阻塞期间 R2 完成；首个 fetch 返回的 totals 已经包含 R1+R2。
	tracker.Before(ctx, "sess", "tok", "req-2", "acct", "model")
	tracker.After(ctx, "sess", "req-2", 50, 50, 0, 5, 0)
	close(release)
	got := map[string]billingInjectResult{}
	totalCredits := 0.0
	deadline := time.After(2 * time.Second)
	for len(got) < 2 {
		select {
		case item := <-injected:
			if item.estimated {
				t.Fatalf("unexpected estimated injection: %+v", item)
			}
			got[item.requestID] = item
			totalCredits += item.credits
		case <-deadline:
			t.Fatalf("injections = %+v, want both rounds settled once", got)
		}
	}
	if math.Abs(totalCredits-4) > 1e-6 {
		t.Fatalf("total credits = %v, want totals delta 4", totalCredits)
	}
	if got["req-1"].cached != 20 || math.Abs(got["req-1"].credits-2.6667) > 1e-4 {
		t.Fatalf("req-1 injection = %+v, want cached 20 credits 2.6667", got["req-1"])
	}
	if got["req-2"].cached != 10 || math.Abs(got["req-2"].credits-1.3333) > 1e-4 {
		t.Fatalf("req-2 injection = %+v, want cached 10 credits 1.3333", got["req-2"])
	}
	if calls.Load() < 2 {
		t.Fatalf("fetch calls = %d, want >= 2", calls.Load())
	}
	tracker.mu.Lock()
	st := tracker.states["sess"]
	floor, rounds := 0.0, -1
	if st != nil {
		floor, rounds = st.floor["input_tokens"], len(st.rounds)
	}
	tracker.mu.Unlock()
	if floor != 200 || rounds != 0 {
		t.Fatalf("floor = %v rounds = %d, want floor 200 and no leftover rounds", floor, rounds)
	}
	select {
	case extra := <-injected:
		t.Fatalf("unexpected extra injection: %+v", extra)
	case <-time.After(60 * time.Millisecond):
	}
}
