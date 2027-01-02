package gateway

import (
	"net/http"
	"testing"
	"time"

	"github.com/many-mouth/many-mouth/internal/core/model"
)

func TestRecordStreamUsageUsesUpstreamCreditsAsBill(t *testing.T) {
	db := newTestDB(t)
	g := New(testConfig(), db, nil, nil)
	credits := 1.25
	req := &model.ChatRequest{RequestID: "req-buddy-bill", Provider: "buddy", Model: "deepseek-v4.1-flash", Stream: true}
	usage := &model.Usage{
		PromptTokens: 100, CompletionTokens: 20, TotalTokens: 120, CachedTokens: 60, Credits: &credits,
	}
	g.recordStreamUsage(req, chatOptions{endpoint: "/v1/chat/completions"}, &Auth{}, "acc-b1",
		http.StatusOK, usage, 100, 10, time.Now().Add(-time.Second), "", 0, true, 10, false, false, false)
	g.Close()

	var storedCredits float64
	var billingOK int
	var billingType string
	var cachedTokens int
	if err := db.Read().QueryRow(
		"SELECT credits, billing_ok, billing_type, cached_tokens FROM usage_events WHERE request_id = ?", "req-buddy-bill",
	).Scan(&storedCredits, &billingOK, &billingType, &cachedTokens); err != nil {
		t.Fatalf("query usage_events: %v", err)
	}
	if storedCredits != credits || billingOK != 1 || billingType != "bill" || cachedTokens != 60 {
		t.Fatalf("event credits=%v billing_ok=%d billing_type=%q cached=%d", storedCredits, billingOK, billingType, cachedTokens)
	}

	day := time.Now().Format("2006-01-02")
	var dailyCredits, billedCached, billedPrompt, billedCount float64
	if err := db.Read().QueryRow(
		"SELECT credits, billed_cached, billed_prompt, billed_count FROM usage_daily WHERE day = ? AND provider = 'buddy'", day,
	).Scan(&dailyCredits, &billedCached, &billedPrompt, &billedCount); err != nil {
		t.Fatalf("query usage_daily: %v", err)
	}
	if dailyCredits != credits || billedCached != 60 || billedPrompt != 100 || billedCount != 1 {
		t.Fatalf("daily credits=%v billed_cached=%v billed_prompt=%v billed_count=%v", dailyCredits, billedCached, billedPrompt, billedCount)
	}

	var spent float64
	if err := db.Read().QueryRow(
		"SELECT spent FROM credit_snapshots WHERE provider = 'buddy' AND account_id = 'acc-b1'",
	).Scan(&spent); err != nil {
		t.Fatalf("query credit_snapshots: %v", err)
	}
	if spent != credits {
		t.Fatalf("credit snapshot spent = %v, want %v", spent, credits)
	}
}
