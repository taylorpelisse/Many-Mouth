package admin

import (
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/many-mouth/many-mouth/internal/core/config"
)

func TestAdminLogsReturnsContextCompacted(t *testing.T) {
	db := adminTestDB(t)
	a := &Admin{cfg: &config.Config{}, db: db}
	now := time.Now().Unix()
	if _, err := db.Write().Exec("INSERT INTO usage_events(request_id, model, prompt_tokens, context_window, context_compacted, context_gateway_compacted, context_trimmed, status, created_at) VALUES(?,?,?,?,?,?,?,?,?)",
		"req-cc-1", "ide-m1", 110983, 1000000, 1, 0, 0, 200, now); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Write().Exec("INSERT INTO usage_events(request_id, model, prompt_tokens, context_window, context_compacted, context_gateway_compacted, context_trimmed, status, created_at) VALUES(?,?,?,?,?,?,?,?,?)",
		"req-cc-2", "ide-m1", 110983, 1000000, 1, 1, 0, 200, now); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Write().Exec("INSERT INTO usage_events(request_id, model, prompt_tokens, context_window, context_compacted, context_gateway_compacted, context_trimmed, status, created_at) VALUES(?,?,?,?,?,?,?,?,?)",
		"req-cc-3", "ide-m1", 110983, 1000000, 0, 0, 1, 200, now); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Write().Exec("INSERT INTO usage_events(request_id, model, prompt_tokens, context_window, status, created_at) VALUES(?,?,?,?,?,?)",
		"req-cc-0", "ide-m1", 694154, 1000000, 200, now); err != nil {
		t.Fatal(err)
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/admin/trae/logs?range=1d&limit=50", nil)
	a.handleLogs(rec, req)
	if rec.Code != 200 {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var body struct {
		Items []map[string]any `json:"items"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("json: %v", err)
	}
	want := map[string][3]bool{
		"req-cc-0": {false, false, false},
		"req-cc-1": {true, false, false},
		"req-cc-2": {true, true, false},
		"req-cc-3": {false, false, true},
	}
	seen := map[string]bool{}
	for _, it := range body.Items {
		rid, _ := it["request_id"].(string)
		exp, ok := want[rid]
		if !ok {
			continue
		}
		seen[rid] = true
		compacted, _ := it["context_compacted"].(bool)
		gateway, _ := it["context_gateway_compacted"].(bool)
		trimmed, _ := it["context_trimmed"].(bool)
		if compacted != exp[0] || gateway != exp[1] || trimmed != exp[2] {
			t.Fatalf("%s = compacted %v / gateway %v / trimmed %v, want %v / %v / %v",
				rid, compacted, gateway, trimmed, exp[0], exp[1], exp[2])
		}
	}
	for rid := range want {
		if !seen[rid] {
			t.Fatalf("expected log row %s in response, seen=%v items=%d", rid, seen, len(body.Items))
		}
	}
}
