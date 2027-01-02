package trae

import (
	"context"
	"testing"
	"time"
)

const (
	testInferCost = 0.06
	testInferA    = 1021.1043
	testInferB    = 28.1149
	testInferC    = 153.8664
)

func TestInferCachedFromCreditsMatchesProbe(t *testing.T) {
	cases := []struct {
		name       string
		prompt     int
		completion int
		credits    float64
		wantCached int
	}{
		// 2026-12-31 本地实测三笔账单，用 5 位小数积分反推的命中量。
		{"fixed prefix hit", 10559, 56, 0.35080, 4979},
		{"repeat prompt hit", 10559, 30, 0.03160, 10332},
		{"share prefix hit", 6554, 53, 0.02960, 6251},
	}
	for _, tc := range cases {
		got, clean, ok := inferCachedFromCredits(testInferCost, testInferA, testInferB, testInferC, []int{tc.prompt}, []int{tc.completion}, tc.credits)
		if !ok || !clean || len(got) != 1 {
			t.Fatalf("%s: ok=%v clean=%v got=%v", tc.name, ok, clean, got)
		}
		if diff := got[0] - tc.wantCached; diff < -2 || diff > 2 {
			t.Fatalf("%s: cached=%d, want ~%d", tc.name, got[0], tc.wantCached)
		}
	}
}

func TestInferCachedFromCreditsClampsAndRejects(t *testing.T) {
	// 积分不低于全未命中价（0.006219）：没有缓存折扣，命中量为 0，且标记为非干净样本。
	got, clean, ok := inferCachedFromCredits(testInferCost, testInferA, testInferB, testInferC, []int{100}, []int{10}, 1)
	if !ok || clean || len(got) != 1 || got[0] != 0 {
		t.Fatalf("no discount: ok=%v clean=%v got=%v, want clean=false 0", ok, clean, got)
	}
	// 积分极低：命中占比超过 1，按满命中截断，同样不作为缓存率先验。
	got, clean, ok = inferCachedFromCredits(testInferCost, testInferA, testInferB, testInferC, []int{100}, []int{10}, 0.0001)
	if !ok || clean || len(got) != 1 || got[0] != 100 {
		t.Fatalf("full hit: ok=%v clean=%v got=%v, want clean=false 100", ok, clean, got)
	}
	// 缺价格或系数异常时不反推。
	if _, _, ok := inferCachedFromCredits(0, testInferA, testInferB, testInferC, []int{100}, nil, 0.1); ok {
		t.Fatal("cost=0 must not infer")
	}
	if _, _, ok := inferCachedFromCredits(testInferCost, 20, 30, 100, []int{100}, nil, 0.1); ok {
		t.Fatal("b>=a must not infer")
	}
}

func TestInferCachedFromCreditsSplitsMultiRound(t *testing.T) {
	// 两轮合并结算：同会话只用同一个命中占比，分摊到每轮各自的 prompt。
	got, clean, ok := inferCachedFromCredits(testInferCost, testInferA, testInferB, testInferC,
		[]int{10559, 10559}, []int{56, 30}, 0.35080+0.03160)
	if !ok || !clean || len(got) != 2 {
		t.Fatalf("ok=%v clean=%v got=%v", ok, clean, got)
	}
	for _, n := range got {
		if diff := n - 7655; diff < -2 || diff > 2 {
			t.Fatalf("multi-round cached=%v, want ~7655", got)
		}
	}
}

func TestAttachBillingStoresCachedInferredFlag(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().Unix()
	for _, reqID := range []string{"req-inferred", "req-estimated"} {
		if _, err := db.Write().ExecContext(ctx,
			"INSERT INTO usage_events(request_id, account_id, prompt_tokens, cached_tokens, credits, billing_ok, billing_type, cached_inferred, created_at) VALUES(?,?,?,?,?,?,?,?,?)",
			reqID, "", 1000, 0, 0, 0, "unknown", 0, now); err != nil {
			t.Fatalf("seed %s: %v", reqID, err)
		}
	}
	if err := attachBillingWithHook(db, nil, "req-inferred", 300, 0.25, false, 2); err != nil {
		t.Fatalf("attach inferred: %v", err)
	}
	if err := attachBillingWithHook(db, nil, "req-estimated", 300, 0.25, true, 2); err != nil {
		t.Fatalf("attach estimated: %v", err)
	}
	read := func(reqID string) (cachedInferred, billingOK int, billingType string) {
		t.Helper()
		if err := db.Read().QueryRowContext(ctx,
			"SELECT cached_inferred, billing_ok, billing_type FROM usage_events WHERE request_id = ?", reqID,
		).Scan(&cachedInferred, &billingOK, &billingType); err != nil {
			t.Fatalf("read %s: %v", reqID, err)
		}
		return
	}
	if inferred, billingOK, billingType := read("req-inferred"); inferred != 2 || billingOK != 1 || billingType != "bill" {
		t.Fatalf("inferred row = cached_inferred %d billing_ok %d billing_type %q, want 2/1/bill", inferred, billingOK, billingType)
	}
	if inferred, billingOK, billingType := read("req-estimated"); inferred != 0 || billingOK != 0 || billingType != "estimated" {
		t.Fatalf("estimated row = cached_inferred %d billing_ok %d billing_type %q, want 0/0/estimated", inferred, billingOK, billingType)
	}
}
