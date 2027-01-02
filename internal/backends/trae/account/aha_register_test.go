package account

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"testing"
	"time"
)

type ahaRoundTripFunc func(*http.Request) (*http.Response, error)

func (f ahaRoundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestRegisterDeviceDecodesGzipResponse(t *testing.T) {
	var compressed bytes.Buffer
	zw := gzip.NewWriter(&compressed)
	if _, err := zw.Write([]byte(`{"device_id_str":"665626515866379"}`)); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: ahaRoundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header: http.Header{
				"Content-Type":     []string{"application/json"},
				"Content-Encoding": []string{"gzip"},
			},
			Body:    io.NopCloser(bytes.NewReader(compressed.Bytes())),
			Request: req,
		}, nil
	})}
	device := BuildDevice("3.4.38", "3.4.38", "20261216", "u1", "")
	id, err := RegisterDevice(context.Background(), device, client)
	if err != nil {
		t.Fatalf("RegisterDevice: %v", err)
	}
	if id != "665626515866379" {
		t.Fatalf("device id = %q", id)
	}
}

func TestBuildRegisterPayloadAlignsWithSDK(t *testing.T) {
	device := BuildDevice("3.4.38", "3.4.38", "20261216", "u1", "83DG")
	now := time.Date(2026, 12, 23, 10, 30, 0, 750_000_000, time.FixedZone("Asia/Shanghai", 8*3600))
	params, headers, encrypted, err := BuildRegisterPayload(device, now)
	if err != nil {
		t.Fatalf("BuildRegisterPayload: %v", err)
	}
	if len(headers) != 2 || headers["Content-Type"] != "application/json" || headers["User-Agent"] != "TTNetwork PC" {
		t.Fatalf("headers = %#v", headers)
	}
	if _, ok := params["tt_data"]; ok {
		t.Fatalf("unexpected tt_data param: %#v", params)
	}
	for _, key := range []string{"aid", "channel", "os", "os_version", "device_platform", "version_code", "pc_uuid", "pc_serial"} {
		if params[key] == "" {
			t.Fatalf("missing query param %q: %#v", key, params)
		}
	}
	plain, err := decryptTCForTest(encrypted)
	if err != nil {
		t.Fatalf("decryptTCForTest: %v", err)
	}
	var body map[string]any
	if err := json.Unmarshal(plain, &body); err != nil {
		t.Fatalf("unmarshal body: %v", err)
	}
	if body["magic_tag"] != "ss_app_log" {
		t.Fatalf("magic_tag = %v", body["magic_tag"])
	}
	genTime, ok := body["_gen_time"].(float64)
	if !ok || math.Trunc(genTime) != genTime || int64(genTime) != now.Unix() {
		t.Fatalf("_gen_time = %v, want integer %d", body["_gen_time"], now.Unix())
	}
	header, ok := body["header"].(map[string]any)
	if !ok {
		t.Fatalf("header = %#v", body["header"])
	}
	if header["sdk_version"] != "0.0.2" || header["sdk_version_code"] != float64(2) || header["new_user_mode"] != float64(0) {
		t.Fatalf("sdk fields = %#v", header)
	}
	if header["resolution"] != fmt.Sprintf("%dx%d", device.ScreenWidth, device.ScreenHeight) {
		t.Fatalf("resolution = %v", header["resolution"])
	}
	if header["tz_name"] != "asia/shanghai" || header["time_zone"] != float64(8) || header["tz_offset"] != float64(28800) {
		t.Fatalf("tz fields = %#v", header)
	}
}
