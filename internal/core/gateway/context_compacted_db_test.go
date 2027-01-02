package gateway

import (
	"testing"
	"time"

	"github.com/many-mouth/many-mouth/internal/core/model"
)

func TestRecordStreamUsagePersistsContextCompacted(t *testing.T) {
	db := newTestDB(t)
	g := New(testConfig(), db, nil, nil)
	req := &model.ChatRequest{RequestID: "req-ctx-flag", Model: "ide-m1"}
	opts := chatOptions{responseModel: "ide-m1", endpoint: "/v1/chat/completions", transport: "native", contextWindow: 1000000}
	auth := &Auth{}
	usage := &model.Usage{PromptTokens: 110983, CompletionTokens: 20, TotalTokens: 111003}

	g.recordStreamUsage(req, opts, auth, "acc-ctx", 200, usage, 110983, 10, time.Now(), "", 0, true, 2, true, false, false)
	req2 := &model.ChatRequest{RequestID: "req-ctx-normal", Model: "ide-m1"}
	g.recordStreamUsage(req2, opts, auth, "acc-ctx", 200, &model.Usage{PromptTokens: 694154, CompletionTokens: 10, TotalTokens: 694164}, 694154, 10, time.Now(), "", 0, true, 2, false, false, false)
	g.Close()

	var compacted, normal int
	if err := db.Read().QueryRow("SELECT context_compacted FROM usage_events WHERE request_id = ?", "req-ctx-flag").Scan(&compacted); err != nil {
		t.Fatalf("query compacted row: %v", err)
	}
	if err := db.Read().QueryRow("SELECT context_compacted FROM usage_events WHERE request_id = ?", "req-ctx-normal").Scan(&normal); err != nil {
		t.Fatalf("query normal row: %v", err)
	}
	if compacted != 1 || normal != 0 {
		t.Fatalf("context_compacted = %d / %d, want 1 / 0", compacted, normal)
	}
}

func TestRecordStreamUsagePersistsContextStates(t *testing.T) {
	db := newTestDB(t)
	g := New(testConfig(), db, nil, nil)
	opts := chatOptions{responseModel: "ide-m1", endpoint: "/v1/chat/completions", transport: "native", contextWindow: 1000000}
	auth := &Auth{}
	usage := &model.Usage{PromptTokens: 110983, CompletionTokens: 20, TotalTokens: 111003}

	// 上游压缩：context_compacted=1, context_gateway_compacted=0, context_trimmed=0
	reqUp := &model.ChatRequest{RequestID: "req-ctx-upstream", Model: "ide-m1"}
	g.recordStreamUsage(reqUp, opts, auth, "acc-ctx", 200, usage, 110983, 10, time.Now(), "", 0, true, 2, true, false, false)
	// 网关压缩：context_compacted=1, context_gateway_compacted=1, context_trimmed=0
	reqGw := &model.ChatRequest{RequestID: "req-ctx-gateway", Model: "ide-m1"}
	g.recordStreamUsage(reqGw, opts, auth, "acc-ctx", 200, usage, 110983, 10, time.Now(), "", 0, true, 2, true, true, false)
	// 网关裁切：context_compacted=0, context_gateway_compacted=0, context_trimmed=1
	reqTrim := &model.ChatRequest{RequestID: "req-ctx-trim", Model: "ide-m1"}
	g.recordStreamUsage(reqTrim, opts, auth, "acc-ctx", 200, usage, 110983, 10, time.Now(), "", 0, true, 2, false, false, true)
	g.Close()

	cases := []struct {
		rid                         string
		compacted, gateway, trimmed int
	}{
		{"req-ctx-upstream", 1, 0, 0},
		{"req-ctx-gateway", 1, 1, 0},
		{"req-ctx-trim", 0, 0, 1},
	}
	for _, tc := range cases {
		var compacted, gateway, trimmed int
		if err := db.Read().QueryRow(
			"SELECT context_compacted, context_gateway_compacted, context_trimmed FROM usage_events WHERE request_id = ?", tc.rid,
		).Scan(&compacted, &gateway, &trimmed); err != nil {
			t.Fatalf("query %s: %v", tc.rid, err)
		}
		if compacted != tc.compacted || gateway != tc.gateway || trimmed != tc.trimmed {
			t.Fatalf("%s = compacted %d / gateway %d / trimmed %d, want %d / %d / %d",
				tc.rid, compacted, gateway, trimmed, tc.compacted, tc.gateway, tc.trimmed)
		}
	}
}
