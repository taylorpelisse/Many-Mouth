package trae

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/core/config"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestUnifiedImportRegistersDevices(t *testing.T) {
	db := newTestDB(t)
	cfg := &config.Config{MasterKey: bytes.Repeat([]byte{7}, 32)}
	p := newTestProvider(t, cfg, db)
	var ahaHits, creditHits int32
	p.client = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if strings.Contains(req.URL.Host, "snssdk.com") {
			atomic.AddInt32(&ahaHits, 1)
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"device_id_str":"665626515866379"}`)),
				Request:    req,
			}, nil
		}
		if strings.Contains(req.URL.Path, "/trae/api/v2/pay/ide_user_ent_usage") {
			atomic.AddInt32(&creditHits, 1)
		}
		return &http.Response{
			StatusCode: http.StatusNotFound,
			Body:       io.NopCloser(strings.NewReader("not found")),
			Request:    req,
		}, nil
	})}

	payload := `{"accounts":[{"access":"tok","refresh":"ref","uid":"u1","accountId":"A",` +
		`"machineId":"` + strings.Repeat("5c", 16) + `","deviceId":"8612345678901234",` +
		`"devicePublicKey":"pub","devicePrivateKey":"priv",` +
		`"deviceBrand":"Lenovo Legion R9000P 2023_R9000P","deviceCPU":"AMD",` +
		`"osInfo":"Windows","osVersion":"10.0.22631","osVersionName":"Windows 11 Pro"}]}`
	results, err := p.ImportJSON(context.Background(), []byte(payload), "", "p1")
	if err != nil {
		t.Fatalf("ImportJSON: %v", err)
	}
	if len(results) != 1 || !asTestBool(results[0]["ok"]) {
		t.Fatalf("unexpected results: %+v", results)
	}
	if !asTestBool(results[0]["device_registered"]) {
		t.Fatalf("device not registered: %+v", results[0])
	}
	id := stringValue(results[0]["account_id"])
	if rec, _ := p.accounts.Get(context.Background(), id); rec == nil || rec.PoolID != "p1" {
		t.Fatalf("account pool not applied: %+v", rec)
	}
	mode, _, _ := db.GetSetting(context.Background(), "device:mode:"+id)
	registered, _, _ := db.GetSetting(context.Background(), "device:registered:"+id)
	if mode != "simulate" || registered != "1" {
		t.Fatalf("json import markers mode=%q registered=%q", mode, registered)
	}
	device, err := p.accounts.Device(context.Background(), id)
	if err != nil || device == nil {
		t.Fatalf("device: %v", err)
	}
	if device.DeviceID != "665626515866379" {
		t.Fatalf("device_id = %q", device.DeviceID)
	}
	if len(device.MachineID) != 64 {
		t.Fatalf("machine_id should be normalized to 64 hex, got %q", device.MachineID)
	}
	privateKey, _ := p.accounts.DevicePrivateKey(context.Background(), id)
	if device.PublicKey != "pub" || privateKey != "priv" {
		t.Fatalf("imported keys should be preserved: pub=%q priv=%q", device.PublicKey, privateKey)
	}
	if atomic.LoadInt32(&ahaHits) != 1 {
		t.Fatalf("aha hits = %d, want 1", ahaHits)
	}

	rec, _, err := p.ImportManual(context.Background(), account.ManualAccount{UserID: "u2", Token: "tok2"}, "")
	if err != nil {
		t.Fatalf("ImportManual: %v", err)
	}
	mode, _, _ = db.GetSetting(context.Background(), "device:mode:"+rec.ID)
	registered, _, _ = db.GetSetting(context.Background(), "device:registered:"+rec.ID)
	if mode != "simulate" || registered != "1" {
		t.Fatalf("manual import markers mode=%q registered=%q", mode, registered)
	}
	if atomic.LoadInt32(&ahaHits) != 2 {
		t.Fatalf("aha hits = %d, want 2", ahaHits)
	}
	if atomic.LoadInt32(&creditHits) != 2 {
		t.Fatalf("credit refresh hits = %d, want 2", creditHits)
	}
}

func TestOAuthPKCEImportKeepsRealDevice(t *testing.T) {
	db := newTestDB(t)
	cfg := &config.Config{MasterKey: bytes.Repeat([]byte{9}, 32), TraeClientID: "cid", TraeAuthHost: "https://auth.example"}
	p := newTestProvider(t, cfg, db)
	var ahaHits int32
	p.client = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if strings.Contains(req.URL.Host, "snssdk.com") {
			atomic.AddInt32(&ahaHits, 1)
		}
		return &http.Response{StatusCode: http.StatusNotFound, Body: io.NopCloser(strings.NewReader("not found")), Request: req}, nil
	})}
	callback := map[string]any{
		"userJwt":  map[string]any{"Token": "tok", "RefreshToken": "ref"},
		"userInfo": map[string]any{"UserID": "u-oauth"},
	}
	deviceData := map[string]any{
		"machine_id":          strings.Repeat("b", 64),
		"device_id":           "1234567890",
		"device_name":         "PC",
		"device_model":        "Model",
		"device_manufacturer": "Maker",
		"cpu_brand":           "CPU",
		"public_key":          "pub-key",
		"private_key_pem":     "priv-key",
	}
	rec, _, err := p.ImportFromOAuth(context.Background(), callback, deviceData, "")
	if err != nil {
		t.Fatalf("ImportFromOAuth: %v", err)
	}
	mode, _, _ := db.GetSetting(context.Background(), "device:mode:"+rec.ID)
	registered, _, _ := db.GetSetting(context.Background(), "device:registered:"+rec.ID)
	if mode != "imported" || registered != "1" {
		t.Fatalf("oauth markers mode=%q registered=%q", mode, registered)
	}
	device, _ := p.accounts.Device(context.Background(), rec.ID)
	if device == nil || device.DeviceID != "1234567890" {
		t.Fatalf("oauth device overwritten: %+v", device)
	}
	if atomic.LoadInt32(&ahaHits) != 0 {
		t.Fatalf("oauth PKCE should not call AHA, hits=%d", ahaHits)
	}
}

// TestOAuthSharedRealDeviceKeepsOriginal 覆盖同一真实设备被导入多个账号时，
// 各账号都保留原始已注册的 device_id，不再派生替换（避免未注册设备号触发 4011）。
func TestOAuthSharedRealDeviceKeepsOriginal(t *testing.T) {
	db := newTestDB(t)
	cfg := &config.Config{MasterKey: bytes.Repeat([]byte{9}, 32), TraeClientID: "cid", TraeAuthHost: "https://auth.example"}
	p := newTestProvider(t, cfg, db)
	p.client = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusNotFound, Body: io.NopCloser(strings.NewReader("not found")), Request: req}, nil
	})}
	deviceData := map[string]any{
		"machine_id":          strings.Repeat("d", 64),
		"device_id":           "1234567890",
		"device_name":         "PC",
		"device_model":        "Model",
		"device_manufacturer": "Maker",
		"cpu_brand":           "CPU",
		"public_key":          "pub-key",
		"private_key_pem":     "priv-key",
	}
	importOne := func(uid string) *account.AccountRecord {
		t.Helper()
		callback := map[string]any{
			"userJwt":  map[string]any{"Token": "tok-" + uid, "RefreshToken": "ref-" + uid},
			"userInfo": map[string]any{"UserID": uid},
		}
		rec, _, err := p.ImportFromOAuth(context.Background(), callback, deviceData, "")
		if err != nil {
			t.Fatalf("ImportFromOAuth %s: %v", uid, err)
		}
		return rec
	}
	first := importOne("u-shared-1")
	second := importOne("u-shared-2")
	dev1, _ := p.accounts.Device(context.Background(), first.ID)
	dev2, _ := p.accounts.Device(context.Background(), second.ID)
	if dev1 == nil || dev1.DeviceID != "1234567890" {
		t.Fatalf("first account keeps real device: %+v", dev1)
	}
	if dev2 == nil || dev2.DeviceID != "1234567890" {
		t.Fatalf("second account must keep original registered device id: %+v", dev2)
	}
	if dev2.MachineID != dev1.MachineID || dev2.DeviceName != dev1.DeviceName {
		t.Fatalf("second account must keep original shared machine/name: %+v", dev2)
	}
}

func asTestBool(v any) bool {
	b, _ := v.(bool)
	return b
}
