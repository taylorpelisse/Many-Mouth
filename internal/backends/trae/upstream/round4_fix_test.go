package upstream

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/model"
)

func TestNormalizeToolArgumentsEnumAndInteger(t *testing.T) {
	schema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"level": map[string]any{"type": "string", "enum": []any{"High", "Low"}},
			"count": map[string]any{"type": "integer"},
		},
	}
	args, err := NormalizeToolArguments("F", map[string]any{"level": "high", "count": 3.0}, schema, true)
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if args["level"] != "High" {
		t.Fatalf("enum = %#v, want High", args["level"])
	}
	if args["count"] != 3 {
		t.Fatalf("integer = %#v, want 3", args["count"])
	}
	args, err = NormalizeToolArguments("F", map[string]any{"count": 3.7}, schema, true)
	if err != nil {
		t.Fatalf("normalize non-integer: %v", err)
	}
	if args["count"] != 3.7 {
		t.Fatalf("non-integer float must be kept raw, got %#v", args["count"])
	}
	args, err = NormalizeToolArguments("F", map[string]any{"count": "5"}, schema, true)
	if err != nil || args["count"] != 5 {
		t.Fatalf("integer string = %#v err=%v, want 5", args["count"], err)
	}
}

func TestOrderedJSONPreservesBigInteger(t *testing.T) {
	obj, _, ok := parseOrderedJSONObject([]byte(`{"id":9007199254740993,"n":3}`))
	if !ok || obj == nil {
		t.Fatal("parse failed")
	}
	id, ok := obj["id"].(json.Number)
	if !ok || id.String() != "9007199254740993" {
		t.Fatalf("id = %#v, want json.Number 9007199254740993", obj["id"])
	}
	raw, err := json.Marshal(obj)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if string(raw) != `{"id":9007199254740993,"n":3}` {
		t.Fatalf("marshaled = %s", raw)
	}
}

func TestV5InvokeFallsBackToNextHost(t *testing.T) {
	var firstHits, secondHits atomic.Int32
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		firstHits.Add(1)
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte("not found"))
	}))
	defer first.Close()
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		secondHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"code":0,"tool_result":{"ok":true}}`))
	}))
	defer second.Close()
	cfg := &config.Config{ModelGateway: first.URL, UsageAPIHost: second.URL}
	ep := Endpoints{ModelGateway: first.URL}
	resp, err := V5Invoke(context.Background(), second.Client(), cfg, ep, "tok", "user", account.DeviceProfile{DeviceID: "dev"}, map[string]any{"tool_name": "ToolSearch"})
	if err != nil {
		t.Fatalf("V5Invoke: %v", err)
	}
	if _, ok := resp["tool_result"].(map[string]any); !ok {
		t.Fatalf("tool_result missing: %#v", resp)
	}
	if firstHits.Load() != 1 || secondHits.Load() != 1 {
		t.Fatalf("hits = %d/%d, want 1/1", firstHits.Load(), secondHits.Load())
	}
}

func TestV5StopFallsBackToNextHost(t *testing.T) {
	var firstHits, secondHits atomic.Int32
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		firstHits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("boom"))
	}))
	defer first.Close()
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		secondHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"code":0}`))
	}))
	defer second.Close()
	cfg := &config.Config{ModelGateway: first.URL, UsageAPIHost: second.URL}
	ep := Endpoints{ModelGateway: first.URL}
	if !V5Stop(context.Background(), second.Client(), cfg, ep, "tok", "user", account.DeviceProfile{DeviceID: "dev"}, "ctx-1", "cancel") {
		t.Fatal("V5Stop should succeed on second host")
	}
	if firstHits.Load() != 1 || secondHits.Load() != 1 {
		t.Fatalf("hits = %d/%d, want 1/1", firstHits.Load(), secondHits.Load())
	}
}

func TestTranslatorModelOutputErrorsNotAccountFault(t *testing.T) {
	for _, tc := range []struct {
		name string
		tr   *Translator
		code string
	}{
		{"tool_required", &Translator{ToolsExpected: true, ToolsRequired: true}, "tool_required"},
		{"reasoning_only", &Translator{ToolsExpected: true, ReasoningAsContent: true}, "reasoning_only"},
		{"empty_response", &Translator{ToolsExpected: true}, "empty_response"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var events []model.ChatEvent
			if tc.code == "reasoning_only" {
				events = append(events, tc.tr.FeedEvent("reasoning_delta", map[string]any{"delta": "thinking"})...)
			}
			events = append(events, tc.tr.FeedEvent("done", map[string]any{})...)
			events = append(events, tc.tr.Finalize()...)
			var errEv *model.ChatEvent
			for _, ev := range events {
				if ev.Type == model.EventError {
					e := ev
					errEv = &e
				}
			}
			if errEv == nil || errEv.Err == nil || errEv.Err.Code != tc.code {
				t.Fatalf("error event = %+v, want code %s", errEv, tc.code)
			}
			if errEv.Err.AccountFault == nil || *errEv.Err.AccountFault {
				t.Fatalf("code %s AccountFault = %v, want false", tc.code, errEv.Err.AccountFault)
			}
		})
	}
}

func TestTextHistoryRatiosPrunedAndCapped(t *testing.T) {
	textHistoryRatios.Lock()
	textHistoryRatios.items = map[string]textHistoryRatioEntry{}
	textHistoryRatios.Unlock()
	t.Cleanup(func() {
		textHistoryRatios.Lock()
		textHistoryRatios.items = map[string]textHistoryRatioEntry{}
		textHistoryRatios.Unlock()
	})
	textHistoryRatios.Lock()
	textHistoryRatios.items["expired"] = textHistoryRatioEntry{ratio: 2, updated: time.Now().Add(-2 * textHistoryRatioTTL)}
	textHistoryRatios.Unlock()
	RememberTextHistoryRatio("fresh", 8, 2)
	textHistoryRatios.Lock()
	if _, ok := textHistoryRatios.items["expired"]; ok {
		t.Fatal("expired ratio entry was not pruned")
	}
	textHistoryRatios.Unlock()
	for i := 0; i < maxTextHistoryRatios+20; i++ {
		RememberTextHistoryRatio("k"+time.Now().Format("150405.000000000")+"-"+itoaSmall(i), 8, 2)
	}
	textHistoryRatios.Lock()
	if len(textHistoryRatios.items) > maxTextHistoryRatios {
		t.Fatalf("ratio cache size = %d, want <= %d", len(textHistoryRatios.items), maxTextHistoryRatios)
	}
	textHistoryRatios.Unlock()
}

func itoaSmall(n int) string {
	if n == 0 {
		return "0"
	}
	buf := [20]byte{}
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

type fakeCatalogStore struct {
	snapshots map[string]CatalogSnapshot
}

func (f *fakeCatalogStore) LoadCatalog(ctx context.Context) (map[string]CatalogSnapshot, error) {
	out := map[string]CatalogSnapshot{}
	for k, v := range f.snapshots {
		out[k] = v
	}
	return out, nil
}

func (f *fakeCatalogStore) SaveCatalog(ctx context.Context, scope string, payload map[string]any, fetchedAt int64, accountID string) error {
	f.snapshots[scope] = CatalogSnapshot{FetchedAt: fetchedAt, Payload: payload, AccountID: accountID}
	return nil
}

func (f *fakeCatalogStore) ClearCatalog(ctx context.Context) error {
	f.snapshots = map[string]CatalogSnapshot{}
	return nil
}

func TestCatalogCacheSyncFromDB(t *testing.T) {
	store := &fakeCatalogStore{snapshots: map[string]CatalogSnapshot{
		IDEScope: {FetchedAt: 100, Payload: map[string]any{"groups": map[string]any{"old": true}}, AccountID: "a1"},
	}}
	cache := NewCatalogCache(store, 86400)
	if got := cache.Get(IDEScope); got == nil {
		t.Fatal("initial snapshot missing")
	}
	store.snapshots[IDEScope] = CatalogSnapshot{FetchedAt: 200, Payload: map[string]any{"groups": map[string]any{"new": true}}, AccountID: "a2"}
	cache.SyncFromDB()
	payload := cache.Get(IDEScope)
	groups, _ := payload["groups"].(map[string]any)
	if _, ok := groups["new"]; !ok {
		t.Fatalf("cache not synced from db: %#v", payload)
	}
	if cache.FetchedAt(IDEScope) != 200 {
		t.Fatalf("fetched_at = %d, want 200", cache.FetchedAt(IDEScope))
	}
	store.snapshots = map[string]CatalogSnapshot{}
	cache.SyncFromDB()
	if cache.Get(IDEScope) != nil || cache.Fresh(IDEScope) {
		t.Fatal("cache should be cleared after remote invalidation")
	}
}

func TestNativeCallsPreservesBigIntegerArguments(t *testing.T) {
	tr := &Translator{ToolsExpected: true}
	events := tr.FeedEvent("tool_call", map[string]any{
		"tool_calls": []any{map[string]any{
			"id":       "c1",
			"function": map[string]any{"name": "f", "arguments": `{"id":9007199254740993}`},
		}},
	})
	if len(events) != 1 || events[0].ToolCall == nil {
		t.Fatalf("events = %#v, want one tool call delta", events)
	}
	if got := events[0].ToolCall.Arguments; got != `{"id":9007199254740993}` {
		t.Fatalf("arguments = %q, want big integer preserved", got)
	}
}

func TestV5ErrorEventPreservesHTTPStatus(t *testing.T) {
	for _, status := range []int{401, 403, 429} {
		ev := v5ErrorEvent(&UpstreamError{Message: "native HTTP error", Status: status, AccountFault: true}, false)
		data, _ := ev["data"].(map[string]any)
		if got := data["status"]; got != status {
			t.Fatalf("status = %#v, want %d", got, status)
		}
		if data["account_fault"] != true {
			t.Fatalf("account_fault = %#v, want true", data["account_fault"])
		}
	}
}

func TestResolveModelPrefersMaxAcrossMatchingEntries(t *testing.T) {
	catalog := map[string]any{
		"groups": map[string]any{
			"ide": map[string]any{
				"models": []any{
					map[string]any{
						"config_name": "m", "display_name": "M",
						"provider_models": []any{"m__dev"},
					},
					map[string]any{
						"config_name": "m", "display_name": "M",
						"provider_models": []any{"m__dev", "m__max"},
					},
				},
			},
		},
	}
	resolved := ResolveModel(catalog, "ide-m__max", false, "")
	if resolved == nil || resolved.ModelName != "m__max" {
		t.Fatalf("resolved = %+v, want __max from later candidate", resolved)
	}
}

func TestNormalizeToolArgumentsPreservesBigIntegerText(t *testing.T) {
	schema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"n": map[string]any{"type": "number"},
			"s": map[string]any{"type": "string"},
			"i": map[string]any{"type": "integer"},
		},
	}
	args, err := NormalizeToolArguments("F", `{"n":9007199254740993,"s":9007199254740993,"i":9007199254740993}`, schema, true)
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if n, ok := args["n"].(json.Number); !ok || n.String() != "9007199254740993" {
		t.Fatalf("number = %#v, want exact json.Number", args["n"])
	}
	if args["s"] != "9007199254740993" {
		t.Fatalf("string = %#v, want exact integer text", args["s"])
	}
	raw, _ := json.Marshal(args)
	if !strings.Contains(string(raw), `"i":9007199254740993`) {
		t.Fatalf("marshaled args lost integer precision: %s", raw)
	}
}

func TestTextBridgeToolCallPreservesBigInteger(t *testing.T) {
	f := NewToolBlockFilter(true)
	_, calls := f.Feed(`<tool_call>{"name":"F","arguments":{"id":9007199254740993}}</tool_call>`, true)
	if len(calls) != 1 {
		t.Fatalf("calls = %+v", calls)
	}
	id, ok := calls[0].Arguments["id"].(json.Number)
	if !ok || id.String() != "9007199254740993" {
		t.Fatalf("id = %#v, want preserved json.Number", calls[0].Arguments["id"])
	}
}

func TestV5ErrorEventMarksDeterministicFallback(t *testing.T) {
	ev := v5ErrorEvent(&NativeUnavailable{Message: "bad request", Deterministic: true}, false)
	data, _ := ev["data"].(map[string]any)
	if data["fallback"] != true || data["deterministic"] != true {
		t.Fatalf("error data = %#v, want fallback deterministic", data)
	}
}

func TestV5AdaptCleansRequestIDRegistry(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("event: request_completion\ndata: {\"status\":\"completed\",\"finish_reason\":\"stop\"}\n\n"))
	}))
	defer server.Close()
	cfg := &config.Config{ModelGateway: server.URL, UsageAPIHost: server.URL}
	ep := Endpoints{ModelGateway: server.URL}
	turn := &NativeTurn{ConversationID: "conv-clean", Protocol: "v5", UserMessageID: "m1", RequestSeq: 1}
	body := map[string]any{"input": map[string]any{"user_message": map[string]any{"messages": []any{}}}}
	ch := V5AdaptFull(context.Background(), server.Client(), cfg, ep, "token", "user", account.DeviceProfile{DeviceID: "dev"}, turn, body, map[string]string{}, 0, V5AdaptOptions{})
	for range ch {
	}
	count := 0
	nativeRequestIDs.Range(func(_, _ any) bool {
		count++
		return true
	})
	if count != 0 {
		t.Fatalf("nativeRequestIDs leaked %d entries", count)
	}
}

func TestWithNativeRequestIDKeepsRequestScope(t *testing.T) {
	ctx := WithNativeRequestID(context.Background(), "req-scope-1")
	if got := nativeRequestIDFromContext(ctx); got != "req-scope-1" {
		t.Fatalf("request id = %q, want req-scope-1", got)
	}
	if got := NativeLastRequestID(ctx); got != "" {
		t.Fatalf("empty registry = %q, want empty", got)
	}
}

func TestNativeStreamPreReadStallNonBlocking(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "event: model_config\ndata: {\"model\":\"m1\"}\n\n")
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer func() { close(release); server.Close() }()
	cfg := &config.Config{ModelGateway: server.URL, UsageAPIHost: server.URL}
	ep := Endpoints{ModelGateway: server.URL}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	type streamResult struct {
		ch      <-chan NativeSSEEvent
		closeFn func()
		err     error
	}
	done := make(chan streamResult, 1)
	go func() {
		ch, closeFn, err := NativeStream(ctx, server.Client(), cfg, ep, "tok", "user", account.DeviceProfile{DeviceID: "dev"}, map[string]any{"x": 1}, NativeCreatePath, 0)
		done <- streamResult{ch: ch, closeFn: closeFn, err: err}
	}()
	var res streamResult
	select {
	case res = <-done:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("NativeStream blocked in pre-read on metadata stall")
	}
	if res.err != nil || res.ch == nil || res.closeFn == nil {
		t.Fatalf("NativeStream result = %+v, want live stream", res)
	}
	cancel()
	res.closeFn()
	select {
	case _, ok := <-res.ch:
		for ok {
			_, ok = <-res.ch
		}
	case <-time.After(time.Second):
		t.Fatal("stream did not close after cancel")
	}
}

func TestNativeStreamRetries4011AfterDelay(t *testing.T) {
	oldDelay := nativeRateLimitRetryDelay
	nativeRateLimitRetryDelay = 20 * time.Millisecond
	t.Cleanup(func() { nativeRateLimitRetryDelay = oldDelay })
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		n := hits.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		if n == 1 {
			_, _ = io.WriteString(w, "event: error\ndata: {\"code\":\"4011\",\"message\":\"rate limited\"}\n\n")
			return
		}
		_, _ = io.WriteString(w, "event: text_delta\ndata: {\"delta\":\"ok\"}\n\nevent: done\ndata: {}\n\n")
	}))
	defer server.Close()
	cfg := &config.Config{ModelGateway: server.URL, UsageAPIHost: server.URL}
	ep := Endpoints{ModelGateway: server.URL}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	ch, closeFn, err := NativeStream(ctx, server.Client(), cfg, ep, "tok", "user", account.DeviceProfile{DeviceID: "dev"}, map[string]any{"x": 1}, NativeCreatePath, 1)
	if err != nil {
		t.Fatalf("NativeStream: %v", err)
	}
	defer closeFn()
	sawText := false
	deadline := time.After(time.Second)
	for {
		select {
		case ev, ok := <-ch:
			if !ok {
				if !sawText {
					t.Fatal("missing retried text event")
				}
				if hits.Load() != 2 {
					t.Fatalf("request hits = %d, want 2", hits.Load())
				}
				return
			}
			if ev.Err != nil {
				t.Fatalf("stream err: %v", ev.Err)
			}
			if isNativeRateLimitedEvent(ev) {
				t.Fatal("4011 event should be retried, not emitted")
			}
			if ev.Event == "text_delta" {
				sawText = true
			}
		case <-deadline:
			t.Fatal("timed out waiting for retried stream")
		}
	}
}

func TestNativeStreamEmitsQueueEventDuringPreRead(t *testing.T) {
	for _, queueEvent := range []string{"request_wait_in_queue", "queue_continue"} {
		t.Run(queueEvent, func(t *testing.T) {
			release := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "event: "+queueEvent+"\ndata: {\"position\":3,\"wait_seconds\":5}\n\n")
				if fl, ok := w.(http.Flusher); ok {
					fl.Flush()
				}
				select {
				case <-release:
				case <-r.Context().Done():
				}
			}))
			defer func() { close(release); server.Close() }()
			cfg := &config.Config{ModelGateway: server.URL, UsageAPIHost: server.URL}
			ep := Endpoints{ModelGateway: server.URL}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			ch, closeFn, err := NativeStream(ctx, server.Client(), cfg, ep, "tok", "user", account.DeviceProfile{DeviceID: "dev"}, map[string]any{"x": 1}, NativeCreatePath, 0)
			if err != nil {
				t.Fatalf("NativeStream: %v", err)
			}
			defer closeFn()
			deadline := time.After(400 * time.Millisecond)
			for {
				select {
				case ev, ok := <-ch:
					if !ok {
						t.Fatal("stream closed before queue event")
					}
					if ev.Err != nil {
						t.Fatalf("unexpected stream error: %v", ev.Err)
					}
					if ev.Event == queueEvent {
						return
					}
				case <-deadline:
					t.Fatalf("queue event %s was blocked by pre-read", queueEvent)
				}
			}
		})
	}
}

func TestNativeAdaptPreservesTypedStreamErrors(t *testing.T) {
	collect := func(ev NativeSSEEvent) map[string]any {
		in := make(chan NativeSSEEvent, 1)
		in <- ev
		close(in)
		var out map[string]any
		for item := range NativeAdapt(context.Background(), in, &NativeTurn{}, map[string]string{}, NativeAdaptOptions{}) {
			out = item
		}
		data, _ := out["data"].(map[string]any)
		return data
	}

	upstreamData := collect(NativeSSEEvent{Err: &UpstreamError{Message: "rate limited", Status: 429, Code: "429", AccountFault: true}})
	if upstreamData["status"] != 429 || upstreamData["account_fault"] != true || upstreamData["code"] != "429" || upstreamData["message"] != "rate limited" {
		t.Fatalf("upstream error data = %#v, want status 429 code 429 account_fault true message", upstreamData)
	}

	unavailableData := collect(NativeSSEEvent{Err: &NativeUnavailable{Message: "bad request", Deterministic: true}})
	if unavailableData["fallback"] != true || unavailableData["deterministic"] != true || unavailableData["message"] != "bad request" {
		t.Fatalf("unavailable error data = %#v, want fallback deterministic bad request", unavailableData)
	}

	plainData := collect(NativeSSEEvent{Err: errors.New("connection reset")})
	if plainData["message"] != "connection reset" || plainData["account_fault"] != false {
		t.Fatalf("plain error data = %#v, want preserved message and account_fault false", plainData)
	}
}

func TestNativeStream4011RetryPropagatesHTTPError(t *testing.T) {
	oldDelay := nativeRateLimitRetryDelay
	nativeRateLimitRetryDelay = 10 * time.Millisecond
	t.Cleanup(func() { nativeRateLimitRetryDelay = oldDelay })
	for _, status := range []int{http.StatusTooManyRequests, http.StatusInternalServerError} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			var hits atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				if hits.Add(1) == 1 {
					w.Header().Set("Content-Type", "text/event-stream")
					_, _ = io.WriteString(w, "event: error\ndata: {\"code\":\"4011\",\"message\":\"rate limited\"}\n\n")
					return
				}
				w.WriteHeader(status)
				_, _ = io.WriteString(w, "upstream boom")
			}))
			defer server.Close()
			cfg := &config.Config{ModelGateway: server.URL, UsageAPIHost: server.URL}
			ep := Endpoints{ModelGateway: server.URL}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			ch, closeFn, err := NativeStream(ctx, server.Client(), cfg, ep, "tok", "user", account.DeviceProfile{DeviceID: "dev"}, map[string]any{"x": 1}, NativeCreatePath, 1)
			if err != nil {
				t.Fatalf("NativeStream: %v", err)
			}
			defer closeFn()
			var errEv NativeSSEEvent
			for ev := range ch {
				if ev.Err != nil {
					errEv = ev
					break
				}
			}
			if errEv.Err == nil {
				t.Fatal("missing stream error event")
			}
			var ue *UpstreamError
			if !errors.As(errEv.Err, &ue) {
				t.Fatalf("error type = %T, want *UpstreamError", errEv.Err)
			}
			if ue.Status != status || !ue.AccountFault {
				t.Fatalf("upstream error = %+v, want status %d account_fault", ue, status)
			}
			in := make(chan NativeSSEEvent, 1)
			in <- errEv
			close(in)
			var adapted map[string]any
			for item := range NativeAdapt(ctx, in, &NativeTurn{}, map[string]string{}, NativeAdaptOptions{}) {
				adapted = item
			}
			data, _ := adapted["data"].(map[string]any)
			if data["status"] != status || data["account_fault"] != true {
				t.Fatalf("adapted error data = %#v, want status %d account_fault true", data, status)
			}
		})
	}
}

func TestNativeStream4011RetryIndependentOfRetriesBudget(t *testing.T) {
	old := SetNativeRateLimitRetryDelay(15 * time.Millisecond)
	t.Cleanup(func() { SetNativeRateLimitRetryDelay(old) })
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		if hits.Add(1) == 1 {
			_, _ = io.WriteString(w, "event: error\ndata: {\"code\":\"4011\",\"message\":\"rate limited\"}\n\n")
			return
		}
		_, _ = io.WriteString(w, "event: text_delta\ndata: {\"delta\":\"retried\"}\n\nevent: done\ndata: {}\n\n")
	}))
	defer server.Close()
	cfg := &config.Config{ModelGateway: server.URL, UsageAPIHost: server.URL}
	ep := Endpoints{ModelGateway: server.URL}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	// retries=0 时普通建连不重试，但 4011 仍应独立重试一次。
	ch, closeFn, err := NativeStream(ctx, server.Client(), cfg, ep, "tok", "user", account.DeviceProfile{DeviceID: "dev"}, map[string]any{"x": 1}, NativeCommitPath, 0)
	if err != nil {
		t.Fatalf("NativeStream: %v", err)
	}
	defer closeFn()
	sawText := false
	for ev := range ch {
		if ev.Err != nil {
			t.Fatalf("stream err: %v", ev.Err)
		}
		if ev.Event == "text_delta" {
			sawText = true
		}
	}
	if !sawText || hits.Load() != 2 {
		t.Fatalf("sawText=%v hits=%d, want retried text and 2 hits", sawText, hits.Load())
	}
}
