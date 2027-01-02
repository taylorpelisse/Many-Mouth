package upstream

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/egress"
	"github.com/many-mouth/many-mouth/internal/core/security"
)

const (
	CheckinDeviceSpace = 10_000_000_000_000_000
)

// 签到/活动接口与设备请求头对齐官方客户端。
var CheckinRateLimitCodes = map[int]bool{9074: true, 9095: true}

// ActivityOptions 携带活动接口所需配置。
type ActivityOptions struct {
	AuthHost       string
	UsageAPIHost   string
	IDEVersion     string
	IDEVersionCode string
	AppID          string
	// TraeClient 为可选 trae_client 字段覆盖；默认按官方观测值 Lite。
	TraeClient string
}

// ActivityResult 是上游活动接口返回的统一结构。
type ActivityResult struct {
	OK          bool
	Status      int
	Code        any
	RateLimited bool
	Message     string
	Data        map[string]any
	Raw         map[string]any
}

// SanitizeDeviceBrand 按官方 hj() 去除控制字符（\x00-\x08、\x0A-\x1F、\x7F）。
func SanitizeDeviceBrand(value string) string {
	var b strings.Builder
	for _, r := range value {
		if (r >= 0x00 && r <= 0x08) || (r >= 0x0A && r <= 0x1F) || r == 0x7F {
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

func checkinHeaders(opts ActivityOptions, token, deviceID string, device *account.DeviceProfile) map[string]string {
	appVersion := firstNonEmpty(opts.IDEVersion, DefaultIDEVersion)
	brand := SanitizeDeviceBrand(CheckinDeviceBrand)
	devType := "windows"
	osVersion := ""
	if device != nil {
		if v := SanitizeDeviceBrand(firstNonEmpty(device.DeviceModel, device.Brand)); strings.TrimSpace(v) != "" {
			brand = v
		}
		if v := firstNonEmpty(device.OSName, device.DeviceType); v != "" {
			devType = v
		}
		osVersion = device.OSVersion
		if opts.IDEVersion == "" && device.AppVersion != "" {
			appVersion = device.AppVersion
		}
	}
	h := map[string]string{
		"Content-Type":       "application/json",
		"Accept":             "*/*",
		"Authorization":      "Cloud-IDE-JWT " + token,
		"User-Agent":         config.TraeVSCodeUserAgent(),
		"app-version":        appVersion,
		"x-app-version":      appVersion,
		"x-user-region":      "CN",
		"x-device-id":        deviceID,
		"x-device-brand":     brand,
		"x-device-type":      devType,
		"x-market-client-id": "VSCode 1.107.1",
	}
	addTraeSDKBaseHeaders(h)
	if osVersion != "" {
		h["x-os-version"] = osVersion
	}
	return h
}

func activityHeaders(opts ActivityOptions, token string, device *account.DeviceProfile) map[string]string {
	version := activityAppVersion(opts, device)
	h := map[string]string{
		"Content-Type":  "application/json",
		"Accept":        "*/*",
		"Authorization": "Cloud-IDE-JWT " + token,
		"User-Agent":    config.TraeVSCodeUserAgent(),
		"app-version":   version,
		"x-app-version": version,
		"x-user-region": "CN",
	}
	addTraeSDKBaseHeaders(h)
	// 官方用 TTNet transport timeout；仅在显式配置时保留 x-rust-request-timeout 兼容头。
	if timeout := config.TraeActivityRustTimeout(); timeout != "" {
		h["x-rust-request-timeout"] = timeout
	}
	if device != nil {
		if id := strings.TrimSpace(device.DeviceID); id != "" {
			h["x-device-id"] = id
		}
		devType := firstNonEmpty(device.OSName, device.DeviceType)
		if devType == "" {
			devType = "windows"
		}
		h["x-device-type"] = devType
		brand := SanitizeDeviceBrand(firstNonEmpty(device.DeviceModel, device.Brand))
		if strings.TrimSpace(brand) != "" {
			h["x-device-brand"] = brand
		}
		if device.OSVersion != "" {
			h["x-os-version"] = device.OSVersion
		}
	}
	return h
}

// paymentHeaders 构造账号用量域（ide_user_ent_usage）请求头：
// 动态抓包确认不发设备头，使用 Electron UA、app-version、x-user-region: CN 与标准 trace/SDK 头。
func paymentHeaders(opts ActivityOptions, token string) map[string]string {
	h := map[string]string{
		"Content-Type":    "application/json",
		"Accept":          "*/*",
		"accept-language": "zh-CN",
		"Authorization":   "Cloud-IDE-JWT " + token,
		"User-Agent":      config.TraeDesktopUserAgent(),
		"app-version":     activityAppVersion(opts, nil),
		"x-user-region":   "CN",
		"sec-fetch-dest":  "empty",
		"sec-fetch-mode":  "no-cors",
		"sec-fetch-site":  "none",
		"x-request-id":    security.UUID4(),
		"x-tt-trace-id":   nativeTTTraceID(),
	}
	addTraeSDKBaseHeaders(h)
	if timeout := config.TraeActivityRustTimeout(); timeout != "" {
		h["x-rust-request-timeout"] = timeout
	}
	return h
}

// ActivityPost 调用活动接口并统一解析结果。
func ActivityPost(ctx context.Context, client *http.Client, opts ActivityOptions, token string, device *account.DeviceProfile, path string, body map[string]any, headers map[string]string) ActivityResult {
	if client == nil {
		client = egress.NewHTTPClient(30 * time.Second)
	}
	base := strings.TrimRight(opts.AuthHost, "/")
	if base == "" {
		base = DefaultAuthHost
	}
	if headers == nil {
		headers = activityHeaders(opts, token, device)
	}
	return activityPostURL(ctx, client, base+path, headers, body)
}

func activityPostURL(ctx context.Context, client *http.Client, url string, headers map[string]string, body map[string]any) ActivityResult {
	if client == nil {
		client = egress.NewHTTPClient(30 * time.Second)
	}
	rawBody, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(rawBody))
	if err != nil {
		return ActivityResult{Message: err.Error()}
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		msg := err.Error()
		if len(msg) > 300 {
			msg = msg[:300]
		}
		return ActivityResult{Message: msg}
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	var parsed map[string]any
	if err := json.Unmarshal(data, &parsed); err != nil {
		parsed = map[string]any{"raw": truncateBytes(data, 500)}
	}
	code := parsed["code"]
	codeInt := 0
	hasCode := false
	if n, ok := toInt(code); ok {
		codeInt = n
		hasCode = true
	}
	ok := resp.StatusCode == http.StatusOK && (!hasCode || codeInt == 0)
	msg := firstString(parsed, "message", "msg")
	if msg == "" && !ok {
		msg = "HTTP " + strconv.Itoa(resp.StatusCode)
	}
	return ActivityResult{
		OK: ok, Status: resp.StatusCode, Code: code,
		RateLimited: hasCode && CheckinRateLimitCodes[codeInt],
		Message:     msg, Data: parsed, Raw: parsed,
	}
}

// checkinDeviceID 优先使用账号绑定的真实 device_id（对齐官方签到头），缺失时才回退派生值。
func checkinDeviceID(device *account.DeviceProfile, identity string, generation int) string {
	if device != nil {
		if id := strings.TrimSpace(device.DeviceID); id != "" {
			return id
		}
	}
	return account.CheckinDeviceID(identity, generation)
}

// CheckinStatus 查询今日签到状态。
func CheckinStatus(ctx context.Context, client *http.Client, opts ActivityOptions, token, identity string, generation int, device *account.DeviceProfile) ActivityResult {
	headers := checkinHeaders(opts, token, checkinDeviceID(device, identity, generation), device)
	return ActivityPost(ctx, client, opts, token, nil, "/trae/api/v2/ug/checkin_credits/status", map[string]any{"req_source": 1}, headers)
}

// CheckinClaim 提交签到。
func CheckinClaim(ctx context.Context, client *http.Client, opts ActivityOptions, token, identity string, generation int, device *account.DeviceProfile) ActivityResult {
	headers := checkinHeaders(opts, token, checkinDeviceID(device, identity, generation), device)
	return ActivityPost(ctx, client, opts, token, nil, "/trae/api/v2/ug/checkin_credits/claim", map[string]any{"req_source": 1}, headers)
}

// CreditUsage 查询积分与权益包。
func CreditUsage(ctx context.Context, client *http.Client, opts ActivityOptions, token string, device *account.DeviceProfile) ActivityResult {
	return ActivityPost(ctx, client, opts, token, nil, "/trae/api/v2/pay/ide_user_ent_usage",
		map[string]any{"require_usage": true, "req_source": 1}, paymentHeaders(opts, token))
}

// sessionUsageHosts 返回 get_session_usage 的候选域名：官方客户端实测固定打 api5-normal.mchost.guru。
func sessionUsageHosts(configured string) []string {
	configured = strings.TrimRight(strings.TrimSpace(configured), "/")
	defaultHost := strings.TrimRight(DefaultUsageAPIHost, "/")
	legacyHost := strings.TrimRight(LegacyUsageAPIHost, "/")
	if configured != "" && configured != defaultHost {
		if legacyHost != "" && legacyHost != configured {
			return []string{configured, legacyHost}
		}
		return []string{configured}
	}
	bases := make([]string, 0, 2)
	if legacyHost != "" {
		bases = append(bases, legacyHost)
	}
	if defaultHost != "" && defaultHost != legacyHost {
		bases = append(bases, defaultHost)
	}
	return bases
}

func sessionUsageHeaders(opts ActivityOptions, token string) map[string]string {
	h := map[string]string{
		"Content-Type":    "application/json",
		"Accept":          "*/*",
		"Authorization":   "Cloud-IDE-JWT " + token,
		"User-Agent":      config.TraeDesktopUserAgent(),
		"Origin":          "vscode-file://vscode-app",
		"app-version":     activityAppVersion(opts, nil),
		"x-ss-dp":         "787976",
		"accept-language": "zh-CN",
		"sec-fetch-dest":  "empty",
		"sec-fetch-mode":  "cors",
		"sec-fetch-site":  "cross-site",
		"x-request-id":    security.UUID4(),
		"x-tt-trace-id":   "00-" + randomHex(16) + "-" + randomHex(8) + "-01",
	}
	addTraeSDKBaseHeaders(h)
	return h
}

// SessionUsage 回查一次会话的真实账单。
func SessionUsage(ctx context.Context, client *http.Client, opts ActivityOptions, token, sessionID string) ActivityResult {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return ActivityResult{Message: "session_id is required"}
	}
	if client == nil {
		client = egress.NewHTTPClient(20 * time.Second)
	}
	bases := sessionUsageHosts(opts.UsageAPIHost)
	rawBody, _ := json.Marshal(map[string]any{"session_id": sessionID})
	headers := sessionUsageHeaders(opts, token)
	var data []byte
	var last ActivityResult
	for _, base := range bases {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost,
			base+"/api/v1/commercial/get_session_usage", bytes.NewReader(rawBody))
		if err != nil {
			return ActivityResult{Message: err.Error()}
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := client.Do(req)
		if err != nil {
			last = ActivityResult{Message: err.Error()}
			continue
		}
		bodyData, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		status := resp.StatusCode
		_ = resp.Body.Close()
		if status != http.StatusOK {
			last = ActivityResult{Status: status, Message: "HTTP " + strconv.Itoa(status)}
			continue
		}
		data = bodyData
		last = ActivityResult{Status: status}
		break
	}
	if data == nil {
		if last.Message == "" {
			last.Message = "session usage request failed"
		}
		return last
	}
	var payload map[string]any
	if err := json.Unmarshal(data, &payload); err != nil {
		return ActivityResult{Status: http.StatusOK, Message: "invalid json"}
	}
	if payload == nil {
		return ActivityResult{Status: http.StatusOK, Message: "empty payload"}
	}
	if code, ok := payload["code"]; ok && code != nil {
		if n, isNum := toInt(code); !isNum || n != 0 {
			msg := firstString(payload, "message", "msg")
			if msg == "" {
				msg = codeString(code)
			}
			return ActivityResult{Status: http.StatusOK, Message: msg}
		}
	}
	group, _ := payload["user_usage_group_by_session"].(map[string]any)
	if group == nil {
		if nested, ok := payload["data"].(map[string]any); ok {
			group, _ = nested["user_usage_group_by_session"].(map[string]any)
			if group == nil {
				group = nested
			}
		}
	}
	if group == nil {
		return ActivityResult{Status: http.StatusOK, Message: "no usage group"}
	}
	extra, _ := group["extra_info"].(map[string]any)
	result := map[string]any{
		"session_id":         stringField(group, "session_id"),
		"model_name":         stringField(group, "model_name"),
		"credits":            round4(numberOrZero(group["credits_float"])),
		"credits_exact":      exactSessionCredits(group),
		"input_tokens":       intOrZero(extra["input_token"]),
		"output_tokens":      intOrZero(extra["output_token"]),
		"cached_tokens":      intOrZero(extra["cache_read_token"]),
		"cache_write_tokens": intOrZero(extra["cache_write_token"]),
	}
	return ActivityResult{OK: true, Status: http.StatusOK, Data: result}
}

// UserInfo 调用 GetUserInfo 获取账号资料。
func UserInfo(ctx context.Context, client *http.Client, opts ActivityOptions, token string) ActivityResult {
	if client == nil {
		client = egress.NewHTTPClient(30 * time.Second)
	}
	base := strings.TrimRight(opts.AuthHost, "/")
	if base == "" {
		base = DefaultAuthHost
	}
	version := strings.TrimSpace(opts.IDEVersion)
	if version == "" {
		version = DefaultIDEVersion
	}
	rawBody, _ := json.Marshal(map[string]any{
		"ReqSource": "IDE", "IDEVersion": version, "GetUIDFusionInfo": true,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		base+"/cloudide/api/v3/trae/GetUserInfo", bytes.NewReader(rawBody))
	if err != nil {
		return ActivityResult{Message: err.Error()}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-cloudide-token", token)
	resp, err := client.Do(req)
	if err != nil {
		return ActivityResult{Message: err.Error()}
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return ActivityResult{Status: resp.StatusCode, Message: "empty Result"}
	}
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	var payload map[string]any
	if err := json.Unmarshal(data, &payload); err != nil {
		return ActivityResult{Status: resp.StatusCode, Message: err.Error()}
	}
	result, _ := payload["Result"].(map[string]any)
	if result == nil {
		return ActivityResult{Status: resp.StatusCode, Message: "empty Result"}
	}
	return ActivityResult{OK: true, Status: resp.StatusCode, Data: result}
}

func activityAppVersion(opts ActivityOptions, device *account.DeviceProfile) string {
	if v := strings.TrimSpace(opts.IDEVersion); v != "" {
		return v
	}
	if device != nil {
		if v := strings.TrimSpace(device.AppVersion); v != "" {
			return v
		}
	}
	return DefaultIDEVersion
}

// exactSessionCredits 从 usage_group_details[].credits_by_source 取 5 位小数的精确积分；
// 上游 credits_float 只保留 2 位，反推缓存命中时舍入误差会被放大。
func exactSessionCredits(group map[string]any) float64 {
	details, ok := group["usage_group_details"].([]any)
	if !ok {
		return 0
	}
	total, found := 0.0, false
	for _, raw := range details {
		item, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		bySource, ok := item["credits_by_source"].(map[string]any)
		if !ok {
			continue
		}
		for _, v := range bySource {
			var f float64
			switch n := v.(type) {
			case string:
				parsed, err := strconv.ParseFloat(strings.TrimSpace(n), 64)
				if err != nil {
					continue
				}
				f = parsed
			default:
				var ok bool
				if f, ok = toFloat(n); !ok {
					continue
				}
			}
			if f > 0 {
				total += f
				found = true
			}
		}
	}
	if !found {
		return 0
	}
	return float64(int64(total*1e5+0.5)) / 1e5
}

func numberOrZero(v any) float64 {
	if f, ok := toFloat(v); ok {
		return f
	}
	return 0
}

func intOrZero(v any) int {
	if n, ok := toInt(v); ok {
		return n
	}
	return 0
}

func toFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}

func round4(v float64) float64 { return float64(int64(v*10000+0.5)) / 10000 }
