package adminapi

import (
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
	"time"
)

// relayTestLogs 请求 /logs 并返回按 id 倒序排列的 request_id 列表与 total。
func relayTestLogs(t *testing.T, h http.Handler, providerID, query string) ([]string, []map[string]any, float64) {
	t.Helper()
	out := relayTestGet(t, h, "/logs?"+query)
	items := relayTestArray(t, out, "items")
	ids := make([]string, 0, len(items))
	for _, item := range items {
		if got := relayTestValue(t, item, "provider"); got != providerID {
			t.Fatalf("/logs?%s item provider = %v, want %q", query, got, providerID)
		}
		ids = append(ids, relayTestValue(t, item, "request_id").(string))
	}
	return ids, items, relayTestNumber(t, out, "total")
}

func relayTestIDsEqual(t *testing.T, query string, got []string, want ...string) {
	t.Helper()
	sorted := append([]string(nil), got...)
	sort.Strings(sorted)
	sort.Strings(want)
	if strings.Join(sorted, ",") != strings.Join(want, ",") {
		t.Fatalf("/logs?%s returned %v, want %v", query, got, want)
	}
}

func TestRelayLogsFiltersBySourceIPAndChargeType(t *testing.T) {
	db := newRelayTestDB(t)
	recent := time.Now().Add(-time.Minute)
	insertRelayEvents(t, db,
		relayTestEvent{id: "t1", provider: "buddy", endpoint: "/v1/chat/completions", ip: "10.0.0.1", key: "k1", status: 200, at: recent},
		relayTestEvent{id: "t2", provider: "buddy", endpoint: "/v1/responses", ip: "10.0.0.10", key: "k2", status: 500, at: recent},
		relayTestEvent{id: "i1", provider: "buddy", endpoint: "/v1/images/generations", ip: "10.0.0.1", key: "k1", status: 200, at: recent},
		relayTestEvent{id: "v1", provider: "buddy", endpoint: "/v1/videos/generations", ip: "10.0.0.2", key: "k1", status: 200, at: recent},
		// 大写的 Images 不算图片扣费：判定区分大小写。
		relayTestEvent{id: "t3", provider: "buddy", endpoint: "/v1/Images", ip: "10.0.0.3", key: "k1", status: 200, at: recent},
		// 同时含 images 与 videos 时按图片计，与每行 charge_type 一致。
		relayTestEvent{id: "i2", provider: "buddy", endpoint: "/v1/images/videos", ip: "10.0.0.4", key: "k1", status: 200, at: recent},
		relayTestEvent{id: "x1", provider: "xhx", endpoint: "/v1/images/generations", ip: "10.0.0.1", key: "k1", status: 200, at: recent},
		relayTestEvent{id: "old", provider: "buddy", endpoint: "/v1/chat/completions", ip: "10.0.0.1", key: "k1", status: 200, at: recent.AddDate(0, 0, -3)},
	)
	h := NewRelayHandler(&fakeRelayProvider{id: "buddy"}, Deps{DB: db})

	for _, tc := range []struct {
		query string
		want  []string
	}{
		{query: "", want: []string{"i2", "t3", "v1", "i1", "t2", "t1"}},
		// 来源 IP 模糊匹配：与 trae 日志一致，10.0.0.1 也会命中 10.0.0.10。
		{query: "ip=10.0.0.1", want: []string{"t2", "i1", "t1"}},
		{query: "ip=10.0.0.10", want: []string{"t2"}},
		{query: "ip=10.0.0.99", want: nil},
		{query: "charge_type=text", want: []string{"t3", "t2", "t1"}},
		{query: "charge_type=image", want: []string{"i2", "i1"}},
		{query: "charge_type=video", want: []string{"v1"}},
		{query: "charge_type=TEXT", want: []string{"t3", "t2", "t1"}},
		// 无法识别的扣费类型不筛选。
		{query: "charge_type=unknown", want: []string{"i2", "t3", "v1", "i1", "t2", "t1"}},
		// 与原有筛选条件可以叠加。
		{query: "ip=10.0.0.1&charge_type=text", want: []string{"t2", "t1"}},
		{query: "ip=10.0.0.1&charge_type=image", want: []string{"i1"}},
		{query: "charge_type=text&errors=true", want: []string{"t2"}},
		{query: "charge_type=text&success=true", want: []string{"t3", "t1"}},
		{query: "charge_type=image&errors=true", want: nil},
		{query: "key=k2&charge_type=text", want: []string{"t2"}},
		{query: "key=k1&charge_type=image", want: []string{"i2", "i1"}},
		{query: "request_id=i1", want: []string{"i1"}},
		{query: "model=fake&charge_type=video", want: []string{"v1"}},
		{query: "model=no-such-model", want: nil},
		{query: "range=7d&ip=10.0.0.1", want: []string{"old", "t2", "i1", "t1"}},
	} {
		ids, items, total := relayTestLogs(t, h, "buddy", tc.query)
		relayTestIDsEqual(t, tc.query, ids, tc.want...)
		if total != float64(len(tc.want)) || len(items) != len(tc.want) {
			t.Fatalf("/logs?%s total=%v items=%d, want %d", tc.query, total, len(items), len(tc.want))
		}
	}

	// 返回顺序为 id 倒序；分页与筛选共用同一组条件，total 是筛选后的总数。
	ids, _, total := relayTestLogs(t, h, "buddy", "charge_type=text&limit=2&offset=1")
	relayTestIDsEqual(t, "page", ids, "t2", "t1")
	if strings.Join(ids, ",") != "t2,t1" || total != 3 {
		t.Fatalf("text page 2 = %v total=%v, want [t2 t1] total 3", ids, total)
	}
	ids, _, _ = relayTestLogs(t, h, "buddy", "")
	if strings.Join(ids, ",") != "i2,t3,v1,i1,t2,t1" {
		t.Fatalf("default order = %v", ids)
	}
	out := relayTestGet(t, h, "/logs?charge_type=image&limit=5000")
	if got := relayTestValue(t, out, "limit"); got != float64(200) {
		t.Fatalf("limit = %v, want the 200 cap", got)
	}
}

func TestRelayLogsItemsCarryContextCompacted(t *testing.T) {
	db := newRelayTestDB(t)
	insertRelayEvents(t, db, relayTestEvent{id: "r1", provider: "buddy", endpoint: "/v1/chat/completions", ip: "10.0.0.1", status: 200, at: time.Now()})
	out := relayTestGet(t, NewRelayHandler(&fakeRelayProvider{id: "buddy"}, Deps{DB: db}), "/logs")
	items := relayTestArray(t, out, "items")
	if len(items) != 1 {
		t.Fatalf("items = %v, want one row", items)
	}
	// 前端会读取 context_compacted；中转后端不记录上下文压缩，固定返回 false。
	if got, ok := relayTestValue(t, items[0], "context_compacted").(bool); !ok || got {
		t.Fatalf("context_compacted = %#v, want false", relayTestValue(t, items[0], "context_compacted"))
	}
	for _, key := range []string{"ip", "account_label", "model", "endpoint", "charge_type", "billing_type", "transport", "tools_used", "truncated", "provider", "context_gateway_compacted", "context_trimmed"} {
		relayTestValue(t, items[0], key)
	}
	if got := relayTestValue(t, items[0], "charge_type"); got != "text" {
		t.Fatalf("charge_type = %v, want text", got)
	}
}

func TestRelayChargeTypeFilterMatchesRowClassification(t *testing.T) {
	db := newRelayTestDB(t)
	endpoints := []string{
		"", "/v1/chat/completions", "/v1/responses", "/v1/images/generations", "/v1/videos/generations",
		"/v1/Images", "/v1/IMAGES/x", "/v1/images/videos", "/v1/videos/images", "/v1/subvideos", "/img", "/v1/image",
	}
	events := make([]relayTestEvent, 0, len(endpoints))
	for i, endpoint := range endpoints {
		events = append(events, relayTestEvent{
			id: "e" + strings.Repeat("x", i+1), provider: "buddy", endpoint: endpoint, status: 200, at: time.Now(),
		})
	}
	insertRelayEvents(t, db, events...)
	h := NewRelayHandler(&fakeRelayProvider{id: "buddy"}, Deps{DB: db})

	var covered []string
	for _, chargeType := range []string{"text", "image", "video"} {
		var want []string
		for i, endpoint := range endpoints {
			// 预期来自每行 charge_type 所用的判定函数。
			if relayChargeType(endpoint) == chargeType {
				want = append(want, events[i].id)
			}
		}
		ids, items, total := relayTestLogs(t, h, "buddy", "charge_type="+chargeType)
		relayTestIDsEqual(t, "charge_type="+chargeType, ids, want...)
		if total != float64(len(want)) {
			t.Fatalf("charge_type=%s total=%v, want %d", chargeType, total, len(want))
		}
		for _, item := range items {
			if got := relayTestValue(t, item, "charge_type"); got != chargeType {
				t.Fatalf("charge_type=%s returned a row classified as %v", chargeType, got)
			}
		}
		covered = append(covered, ids...)
	}
	// 三种类型互不重叠，且合起来覆盖全部记录。
	relayTestIDsEqual(t, "union", covered, func() []string {
		ids := make([]string, 0, len(events))
		for _, ev := range events {
			ids = append(ids, ev.id)
		}
		return ids
	}()...)
	if len(covered) != len(events) {
		t.Fatalf("filters returned %d rows in total, want %d", len(covered), len(events))
	}
}

func TestRelayLogsMethodsAndEmptyDatabase(t *testing.T) {
	h := NewRelayHandler(&fakeRelayProvider{id: "buddy"}, Deps{DB: newRelayTestDB(t)})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/logs", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /logs status=%d, want 405", rec.Code)
	}
	if ids, _, total := relayTestLogs(t, h, "buddy", ""); len(ids) != 0 || total != 0 {
		t.Fatalf("empty database returned %v total=%v", ids, total)
	}
	// 没有数据库时返回 500，而不是崩溃。
	rec = httptest.NewRecorder()
	NewRelayHandler(&fakeRelayProvider{id: "buddy"}, Deps{}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/logs", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("GET /logs without database status=%d, want 500", rec.Code)
	}
}
