package upstream

import (
	"context"
	"testing"
	"time"
)

func TestNativeBillingInfersCachedWhenBillOmitsIt(t *testing.T) {
	injected := make(chan billingInjectResult, 4)
	fetch := func(ctx context.Context, token, sessionID string) (map[string]float64, bool) {
		return map[string]float64{"input_tokens": 100, "cached_tokens": 0, "credits": 0.35}, true
	}
	tracker := NewNativeBillingTracker(fetch, func(requestID string, cachedTokens int, credits float64, estimated bool, _ int) {
		injected <- billingInjectResult{requestID: requestID, cached: cachedTokens, credits: credits, estimated: estimated}
	}, nil)
	var (
		inferCalls int
		gotPrompts []int
		gotComps   []int
		gotCredits float64
	)
	tracker.SetCachedInfer(func(accountID, model string, prompts, completions []int, credits float64) ([]int, bool, bool) {
		inferCalls++
		gotPrompts = append([]int(nil), prompts...)
		gotComps = append([]int(nil), completions...)
		gotCredits = credits
		return []int{60}, true, true
	})
	tracker.pollInterval = 5 * time.Millisecond
	tracker.pollTimeout = 2 * time.Second
	defer tracker.Close()
	ctx := context.Background()
	tracker.Before(ctx, "sess", "tok", "req-1", "acct", "model")
	tracker.After(ctx, "sess", "req-1", 100, 100, 0, 10, 0)
	select {
	case got := <-injected:
		if got.cached != 60 || got.estimated || got.credits != 0.35 {
			t.Fatalf("injection = %+v, want cached=60 credits=0.35", got)
		}
	case <-time.After(time.Second):
		t.Fatal("no injection")
	}
	if inferCalls != 1 || len(gotPrompts) != 1 || gotPrompts[0] != 100 || len(gotComps) != 1 || gotComps[0] != 10 || gotCredits != 0.35 {
		t.Fatalf("infer calls=%d prompts=%v completions=%v credits=%v", inferCalls, gotPrompts, gotComps, gotCredits)
	}
}

func TestNativeBillingKeepsReportedCachedWithoutInfer(t *testing.T) {
	injected := make(chan billingInjectResult, 4)
	fetch := func(ctx context.Context, token, sessionID string) (map[string]float64, bool) {
		return map[string]float64{"input_tokens": 150, "cached_tokens": 30, "credits": 2}, true
	}
	tracker := NewNativeBillingTracker(fetch, func(requestID string, cachedTokens int, credits float64, estimated bool, _ int) {
		injected <- billingInjectResult{requestID: requestID, cached: cachedTokens, credits: credits, estimated: estimated}
	}, nil)
	tracker.SetCachedInfer(func(accountID, model string, prompts, completions []int, credits float64) ([]int, bool, bool) {
		t.Error("infer must not run when bill reports cached tokens")
		return []int{1}, false, true
	})
	tracker.pollInterval = 5 * time.Millisecond
	tracker.pollTimeout = 2 * time.Second
	defer tracker.Close()
	ctx := context.Background()
	tracker.Before(ctx, "sess", "tok", "req-1", "acct", "model")
	tracker.After(ctx, "sess", "req-1", 100, 100, 0, 10, 0)
	select {
	case got := <-injected:
		if got.cached != 20 {
			t.Fatalf("cached = %d, want 20 from reported ratio", got.cached)
		}
	case <-time.After(time.Second):
		t.Fatal("no injection")
	}
}

func TestNativeBillingMarksCachedInferSource(t *testing.T) {
	cases := []struct {
		name     string
		clean    bool
		wantFlag int
	}{
		{"high precision clean", true, 2},
		{"standard or clamped", false, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			type row struct {
				cached int
				flag   int
			}
			injected := make(chan row, 1)
			fetch := func(ctx context.Context, token, sessionID string) (map[string]float64, bool) {
				return map[string]float64{"input_tokens": 100, "cached_tokens": 0, "credits": 0.35}, true
			}
			tracker := NewNativeBillingTracker(fetch, func(requestID string, cachedTokens int, credits float64, estimated bool, flag int) {
				injected <- row{cached: cachedTokens, flag: flag}
			}, nil)
			tracker.SetCachedInfer(func(accountID, model string, prompts, completions []int, credits float64) ([]int, bool, bool) {
				return []int{60}, tc.clean, true
			})
			tracker.pollInterval = 5 * time.Millisecond
			tracker.pollTimeout = 2 * time.Second
			defer tracker.Close()
			ctx := context.Background()
			tracker.Before(ctx, "sess", "tok", "req-1", "acct", "model")
			tracker.After(ctx, "sess", "req-1", 100, 100, 0, 10, 0)
			select {
			case got := <-injected:
				if got.flag != tc.wantFlag {
					t.Fatalf("cached_inferred = %d, want %d", got.flag, tc.wantFlag)
				}
			case <-time.After(time.Second):
				t.Fatal("no injection")
			}
		})
	}
}
