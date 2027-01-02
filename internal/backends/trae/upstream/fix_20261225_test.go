package upstream

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/core/config"
)

func clearHeaderEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		"TRAE_IDE_LEGACY_TOKEN_HEADERS", "TRAE_AUTHORIZED_SERVICES", "TRAE_EXEC_REVIEW_CAPABILITY",
		"TRAE_CLOUD_USER_AGENT", "TRAE_DESKTOP_USER_AGENT", "TRAE_VSCODE_USER_AGENT", "TRAE_BRIDGE_TRANSPORT", "TRAE_FRONTIER", "TRAE_NATIVE_FRONTIER",
		"TRAE_HARNESS_WINDOW_TYPE", "TRAE_WEB_ID", "TRAE_AGENT_DEBUG_MODE", "TRAE_USER_REAL_IP",
		"TRAE_TUNNEL_ID", "TRAE_VOICE_CONVERSATION_ID", "TRAE_MOBILE_COMMIT_ID",
	} {
		t.Setenv(key, "")
	}
}

func TestIDEHeadersOfficialDefaultsAndConfigurableHeaders(t *testing.T) {
	clearHeaderEnv(t)
	ep := DefaultEndpoints()
	device := account.DeviceProfile{DeviceID: "dev", MachineID: "machine", DeviceModel: "83DG", OSName: "windows"}
	headers := IDEHeaders(ep, "tok", "uid", device, "chat_v3", "", "")
	if headers["X-App-Version"] != "3.4.46" {
		t.Fatalf("X-App-Version = %q, want 3.4.46", headers["X-App-Version"])
	}
	if headers["User-Agent"] != DesktopUA {
		t.Fatalf("User-Agent = %q, want %q", headers["User-Agent"], DesktopUA)
	}
	if headers["Authorization"] != "Cloud-IDE-JWT tok" || headers["X-Ide-Token"] != "tok" {
		t.Fatalf("agent token headers = %#v", headers)
	}
	if _, ok := headers["X-Cloudide-Token"]; ok {
		t.Fatalf("default IDEHeaders must not deliver X-Cloudide-Token: %#v", headers)
	}
	if _, ok := headers["X-Trae-Authorized-Services"]; ok {
		t.Fatalf("unconfigured authorized services header should be absent: %#v", headers)
	}

	customEP := Endpoints{IDEVersion: "9.9.9", AppID: "custom-app"}
	custom := IDEHeaders(customEP, "tok", "uid", device, "chat_v3", "", "")
	if custom["X-App-Version"] != "9.9.9" {
		t.Fatalf("custom X-App-Version = %q, want 9.9.9", custom["X-App-Version"])
	}

	t.Setenv("TRAE_IDE_LEGACY_TOKEN_HEADERS", "1")
	t.Setenv("TRAE_AUTHORIZED_SERVICES", "model,agent")
	t.Setenv("TRAE_EXEC_REVIEW_CAPABILITY", "1")
	t.Setenv("TRAE_DESKTOP_USER_AGENT", "CustomUA/1.0")
	compat := IDEHeaders(ep, "tok", "uid", device, "chat_v3", "", "")
	if compat["X-Cloudide-Token"] != "tok" {
		t.Fatalf("legacy token header missing: %#v", compat)
	}
	if compat["X-Trae-Authorized-Services"] != "model,agent" || compat["X-Trae-Exec-Review-Capability"] != "1" {
		t.Fatalf("configured service headers missing: %#v", compat)
	}
	if compat["User-Agent"] != "CustomUA/1.0" {
		t.Fatalf("UA override = %q", compat["User-Agent"])
	}
}

func TestNativeHeadersOptionalAndBridgeTransport(t *testing.T) {
	clearHeaderEnv(t)
	cfg := &config.Config{IDEVersion: "3.4.42"}
	ep := DefaultEndpoints()
	device := account.DeviceProfile{DeviceID: "dev", MachineID: "machine", DeviceModel: "83DG", OSName: "windows"}
	base := nativeHeadersForPath(context.Background(), cfg, ep, "tok", "uid", device, "pin", 100, 100000, NativeCreatePath)
	for _, key := range []string{"x-harness-window-type", "x-web-id", "x-agent-debug-mode", "x-user-real-ip", "x-tunnel-id", "voice-conversation-id", "x-trae-mobile-commit-id"} {
		if _, ok := base[key]; ok {
			t.Fatalf("optional header %s should be absent without value", key)
		}
	}
	if base["x-bridge-transport"] != "aha" {
		t.Fatalf("bridge transport = %q, want aha default", base["x-bridge-transport"])
	}

	t.Setenv("TRAE_HARNESS_WINDOW_TYPE", "IDE")
	t.Setenv("TRAE_AGENT_DEBUG_MODE", "1")
	t.Setenv("TRAE_USER_REAL_IP", "1.2.3.4")
	t.Setenv("TRAE_TUNNEL_ID", "tunnel-1")
	t.Setenv("TRAE_VOICE_CONVERSATION_ID", "voice-1")
	t.Setenv("TRAE_MOBILE_COMMIT_ID", "commit-1")
	device.WebID = "web-1"
	headers := nativeHeadersForPath(context.Background(), cfg, ep, "tok", "uid", device, "pin", 100, 100000, NativeCreatePath)
	checks := map[string]string{
		"x-harness-window-type":   "IDE",
		"x-web-id":                "web-1",
		"x-agent-debug-mode":      "1",
		"x-user-real-ip":          "1.2.3.4",
		"x-tunnel-id":             "tunnel-1",
		"voice-conversation-id":   "voice-1",
		"x-trae-mobile-commit-id": "commit-1",
		"x-bridge-transport":      "aha",
	}
	for key, want := range checks {
		if headers[key] != want {
			t.Fatalf("%s = %q, want %q", key, headers[key], want)
		}
	}
}

func TestNativeMasterKeyBootConfigPriority(t *testing.T) {
	t.Setenv("TRAE_MOUTH_NATIVE_MASTER_KEY", "")
	t.Setenv("TRAE_BOOT_CONFIG", "")
	t.Setenv("TRAE_BOOT_CONFIG_FILE", "")
	t.Setenv("TRAE_BOOT_CONFIG_MICS_SJ3GY", "")
	config.SetTraeBootConfig(nil)
	config.SetTraeBootConfigLoader(nil)
	t.Cleanup(func() {
		config.SetTraeBootConfig(nil)
		config.SetTraeBootConfigLoader(nil)
	})

	defKey, _ := hex.DecodeString(DefaultNativeMasterKeyHex)
	if got := nativeMasterKey(); !bytes.Equal(got, defKey) {
		t.Fatalf("default native key mismatch")
	}

	bootKey := bytes.Repeat([]byte{0x11}, 32)
	config.SetTraeBootConfig(map[string]string{config.TraeBootConfigMasticateKey: base64.StdEncoding.EncodeToString(bootKey)})
	if got := nativeMasterKey(); !bytes.Equal(got, bootKey) {
		t.Fatalf("boot-config key mismatch: %x", got)
	}

	dynamicKey := bytes.Repeat([]byte{0x22}, 32)
	config.SetTraeBootConfigLoader(func() map[string]string {
		return map[string]string{config.TraeBootConfigMasticateKey: hex.EncodeToString(dynamicKey)}
	})
	if got := nativeMasterKey(); !bytes.Equal(got, dynamicKey) {
		t.Fatalf("dynamic boot-config key mismatch: %x", got)
	}

	envKey := bytes.Repeat([]byte{0x33}, 32)
	t.Setenv("TRAE_MOUTH_NATIVE_MASTER_KEY", hex.EncodeToString(envKey))
	if got := nativeMasterKey(); !bytes.Equal(got, envKey) {
		t.Fatalf("env override key mismatch: %x", got)
	}
}

func TestActivityHeadersBrandSanitizeAndTimeout(t *testing.T) {
	t.Setenv("TRAE_ACTIVITY_RUST_TIMEOUT", "")
	if got := SanitizeDeviceBrand("A\x00B\x1fC\x7fD\tE"); got != "ABCD\tE" {
		t.Fatalf("SanitizeDeviceBrand = %q", got)
	}
	device := &account.DeviceProfile{DeviceID: "dev", DeviceModel: "\x00LENOVO\x1f 82WM\x7f", OSName: "windows"}
	headers := activityHeaders(ActivityOptions{IDEVersion: "3.4.42"}, "tok", device)
	if headers["x-device-brand"] != "LENOVO 82WM" {
		t.Fatalf("activity brand = %q", headers["x-device-brand"])
	}
	if _, ok := headers["x-rust-request-timeout"]; ok {
		t.Fatalf("x-rust-request-timeout should not be sent by default: %#v", headers)
	}
	checkin := checkinHeaders(ActivityOptions{}, "tok", "dev", nil)
	if checkin["x-device-brand"] != CheckinDeviceBrand {
		t.Fatalf("checkin default brand = %q, want %q", checkin["x-device-brand"], CheckinDeviceBrand)
	}
	if checkin["User-Agent"] != config.TraeVSCodeUserAgent() || checkin["x-user-region"] != "CN" || checkin["package-type"] != "stable_cn" || checkin["x-lgw-req-sdk-type"] != "3" {
		t.Fatalf("checkin fingerprint headers = %#v", checkin)
	}
	checkinDevice := checkinHeaders(ActivityOptions{}, "tok", "dev", device)
	if checkinDevice["x-device-brand"] != "LENOVO 82WM" {
		t.Fatalf("checkin sanitized brand = %q", checkinDevice["x-device-brand"])
	}
	t.Setenv("TRAE_ACTIVITY_RUST_TIMEOUT", "30000")
	if got := activityHeaders(ActivityOptions{}, "tok", device)["x-rust-request-timeout"]; got != "30000" {
		t.Fatalf("configured rust timeout = %q", got)
	}
}

// TestActivityHeadersKeepRegisteredDevice 覆盖活动/签到/模式信息头直接使用账号已注册设备号，
// 不再按账号派生替换 device_id/machine_id，避免发送未注册设备号触发 4011。
func TestActivityHeadersKeepRegisteredDevice(t *testing.T) {
	t.Setenv("TRAE_ACTIVITY_RUST_TIMEOUT", "")
	device := &account.DeviceProfile{
		DeviceID: "8612345678901234", MachineID: strings.Repeat("c", 64), WebID: "shared-web",
		DeviceName: "SHARED-PC", DeviceModel: "83DG", OSName: "windows", AppVersion: "3.4.42",
	}
	opts := ActivityOptions{IDEVersion: "3.4.42"}
	h := activityHeaders(opts, "tok", device)
	if h["x-device-id"] != device.DeviceID {
		t.Fatalf("activity headers must keep registered device id, got %q", h["x-device-id"])
	}
	checkin := checkinHeaders(opts, "tok", "checkin-device", device)
	if checkin["x-device-id"] != "checkin-device" {
		t.Fatalf("checkin device id must stay per-account derived, got %q", checkin["x-device-id"])
	}
}

func TestSessionUsage(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"user_usage_group_by_session":{"session_id":"s1","model_name":"m1","credits_float":1.25,"extra_info":{"input_token":10,"output_token":5,"cache_read_token":2}}}`)
	}))
	defer srv.Close()
	res := SessionUsage(context.Background(), srv.Client(), ActivityOptions{UsageAPIHost: srv.URL}, "tok", "s1")
	if !res.OK || res.Data["credits"] != 1.25 || res.Data["cached_tokens"] != 2 {
		t.Fatalf("SessionUsage = %+v", res)
	}
}

func TestV5BodiesIncludeBizContext(t *testing.T) {
	resolved := &ResolvedModel{ConfigName: "cfg", ModelName: "model"}
	turn := &NativeTurn{ContextID: "ctx", ConversationID: "conv", AgentRunID: "run", UserMessageID: "u1", HistoryIDs: []string{"h1"}}
	check := func(name string, body map[string]any) {
		t.Helper()
		biz, ok := body["biz_context"].(map[string]any)
		if !ok || biz["window_type"] != "IDE" {
			t.Fatalf("%s biz_context = %#v", name, body["biz_context"])
		}
	}
	check("new", V5BuildNewBody(resolved, nil, "hi", turn, V5BodyOptions{}))
	check("continue", V5BuildContinueBody(turn, nil, nil, false))
}

func TestDecryptEncryptedEventFields(t *testing.T) {
	nonce := []byte("0123456789ab")
	encrypt := func(plain string) string {
		return encryptEventContentForTest(t, []byte(plain), nonce)
	}
	data := map[string]any{
		"intent_config":                   encrypt(`{"intent":"code"}`),
		"experience_config":               encrypt(`{"enabled":true}`),
		"experience_embedding_model":      encrypt(`embed-model`),
		"intent_model_name":               encrypt(`{"name":"intent-model"}`),
		"experience_viking_model_name":    encrypt(`viking-model`),
		"v3_sub_agent_model_config_names": encrypt(`["sub-a","sub-b"]`),
		"model_extra_config":              encrypt(`{"reasoning":true}`),
		"nested": map[string]any{
			"intent_model_name": encrypt(`nested-model`),
			"invalid":           map[string]any{"experience_viking_model_name": "not-encrypted"},
			"list":              []any{map[string]any{"experience_config": encrypt(`{"nested":1}`)}},
		},
	}
	got := DecryptEncryptedEventFields(data)
	intent, ok := got["intent_config"].(map[string]any)
	if !ok || intent["intent"] != "code" {
		t.Fatalf("intent_config = %#v", got["intent_config"])
	}
	if exp, ok := got["experience_config"].(map[string]any); !ok || exp["enabled"] != true {
		t.Fatalf("experience_config = %#v", got["experience_config"])
	}
	if got["experience_embedding_model"] != "embed-model" {
		t.Fatalf("experience_embedding_model = %#v", got["experience_embedding_model"])
	}
	if names, ok := got["v3_sub_agent_model_config_names"].([]any); !ok || len(names) != 2 || names[0] != "sub-a" {
		t.Fatalf("v3_sub_agent_model_config_names = %#v", got["v3_sub_agent_model_config_names"])
	}
	if got["experience_viking_model_name"] != "viking-model" {
		t.Fatalf("experience_viking_model_name = %#v", got["experience_viking_model_name"])
	}
	nested, _ := got["nested"].(map[string]any)
	if nested["intent_model_name"] != "nested-model" {
		t.Fatalf("nested intent_model_name = %#v", nested["intent_model_name"])
	}
	if invalid, _ := nested["invalid"].(map[string]any); invalid["experience_viking_model_name"] != "not-encrypted" {
		t.Fatalf("invalid ciphertext should passthrough: %#v", invalid)
	}
	if list, _ := nested["list"].([]any); len(list) != 1 {
		t.Fatalf("nested list = %#v", nested["list"])
	} else if item, _ := list[0].(map[string]any); item["experience_config"].(map[string]any)["nested"] != float64(1) {
		t.Fatalf("nested list item = %#v", item)
	}

	payload, _ := json.Marshal(map[string]any{"intent_config": encrypt(`{"intent":"sse"}`)})
	stream := &NativeSSEStream{reader: NewSSEReader(strings.NewReader("id: evt-1\ndata: " + string(payload) + "\n\n"))}
	ev, err := stream.Next()
	if err != nil {
		t.Fatalf("NativeSSEStream.Next: %v", err)
	}
	if ev.ID != "evt-1" {
		t.Fatalf("event id = %q, want evt-1", ev.ID)
	}
	if cfg, ok := ev.Data["intent_config"].(map[string]any); !ok || cfg["intent"] != "sse" {
		t.Fatalf("stream decrypted intent_config = %#v", ev.Data["intent_config"])
	}
}

func TestNativeStreamReconnectWithLastEventID(t *testing.T) {
	var hits atomic.Int32
	var lastEventID atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		n := hits.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		if n == 1 {
			w.Header().Set("Content-Length", "999")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "id: evt-42\nevent: text_delta\ndata: {\"delta\":\"first\"}\n\n")
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			return
		}
		lastEventID.Store(r.Header.Get("Last-Event-ID"))
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "event: text_delta\ndata: {\"delta\":\"second\"}\n\nevent: done\ndata: {}\n\n")
	}))
	defer srv.Close()
	cfg := &config.Config{ModelGateway: srv.URL, UsageAPIHost: srv.URL}
	ep := Endpoints{ModelGateway: srv.URL}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	ch, closeFn, err := NativeStream(ctx, srv.Client(), cfg, ep, "tok", "user", account.DeviceProfile{DeviceID: "dev"}, map[string]any{"x": 1}, NativeCreatePath, 1)
	if err != nil {
		t.Fatalf("NativeStream: %v", err)
	}
	defer closeFn()
	var deltas []string
	for ev := range ch {
		if ev.Err != nil {
			t.Fatalf("stream err: %v", ev.Err)
		}
		if ev.Event == "text_delta" {
			deltas = append(deltas, stringField(ev.Data, "delta"))
		}
	}
	if hits.Load() != 2 {
		t.Fatalf("hits = %d, want 2", hits.Load())
	}
	if got, _ := lastEventID.Load().(string); got != "evt-42" {
		t.Fatalf("Last-Event-ID = %q, want evt-42", got)
	}
	if len(deltas) != 2 || deltas[0] != "first" || deltas[1] != "second" {
		t.Fatalf("deltas = %#v", deltas)
	}
}

func TestSanitizeDeviceBrandControlChars(t *testing.T) {
	cases := map[string]string{
		"LENOVO 82WM":              "LENOVO 82WM",
		"\x00\x08\x0a\x1f\x7f83DG": "83DG",
		"A\x09B":                   "A\x09B",
	}
	for input, want := range cases {
		if got := SanitizeDeviceBrand(input); got != want {
			t.Fatalf("SanitizeDeviceBrand(%q) = %q, want %q", input, got, want)
		}
	}
}
