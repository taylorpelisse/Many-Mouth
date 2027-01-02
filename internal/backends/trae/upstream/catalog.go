// Package upstream 封装 Trae 上游 HTTP 协议：请求头、目录拉取、IDE 文本对话与 SSE 解析。
package upstream

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/egress"
)

// IDEHeaders 按官方客户端拼接 IDE 文本通道请求头。
// 云端请求头与 X-App-Id / 版本头对齐 3.4.46 / Electron UA / SDK 头；模型目录与 V3 端点由专用构造器覆盖。
func addTraeSDKBaseHeaders(h map[string]string) {
	h["package-type"] = "stable_cn"
	h["x-lgw-req-sdk-type"] = "3"
	h["x-lscbd-aid"] = "787976"
	h["x-lscbd-platform"] = "windows"
	h["x-neptune"] = config.TraeNeptuneValue
	h["x-helios"] = traeRiskHelios()
	h["x-medusa"] = traeRiskMedusa(time.Now())
}

// traeRiskHelios 生成与官方同形态的 x-helios 占位值：2 字节随机前缀 + 0000 + 32 字节随机哈希段（36 字节，标准 base64）。
// 官方值由 sscronet(TTNet) 调 metasecml.dll(MetaSecSDK) 的 MSHttpReqSignModule 签名生成，纯 Go 无法复现；
// 上游目前只校验 x-helios / x-medusa 存在（缺任一返回 403 4011 access_rejected [U002]），不验签。
func traeRiskHelios() string {
	buf := make([]byte, 36)
	_, _ = rand.Read(buf[:2])
	_, _ = rand.Read(buf[4:])
	return base64.StdEncoding.EncodeToString(buf)
}

// traeRiskMedusa 生成与官方同形态的 x-medusa 占位值：4 字节小端 Unix 秒 + 随机体 + 尾部 feff0000 / ffff0000，
// 总长 588 或 596 字节（抓包约 39% / 61%）。
func traeRiskMedusa(now time.Time) string {
	size := 588
	var pick [1]byte
	_, _ = rand.Read(pick[:])
	if pick[0]%100 >= 39 {
		size = 596
	}
	buf := make([]byte, size)
	_, _ = rand.Read(buf[4 : size-4])
	binary.LittleEndian.PutUint32(buf[:4], uint32(now.Unix()))
	tail := [4]byte{0xfe, 0xff, 0x00, 0x00}
	if pick[0]%2 == 1 {
		tail = [4]byte{0xff, 0xff, 0x00, 0x00}
	}
	copy(buf[size-4:], tail[:])
	return base64.StdEncoding.EncodeToString(buf)
}

func IDEHeaders(ep Endpoints, token, userID string, device account.DeviceProfile, function, requestID, channel string) map[string]string {
	if function == "" {
		function = "chat_v3"
	}
	trace := randomHex(16)
	span := randomHex(8)
	if requestID == "" {
		requestID = randomUUID()
	}
	cpu := device.CPUManufacturer
	if cpu == "" {
		cpu = device.CPU
	}
	if cpu == "" {
		cpu = "AMD"
	}
	brand := device.DeviceModel
	if brand == "" {
		brand = device.Brand
	}
	devType := device.OSName
	if devType == "" {
		devType = device.DeviceType
	}
	if devType == "" {
		devType = "windows"
	}
	osVersion := device.OSVersion
	if osVersion == "" {
		osVersion = "Windows 11 Pro"
	}
	appVersion := firstNonEmpty(ep.IDEVersion, DefaultIDEVersion)
	h := map[string]string{
		// Agent domain uses Authorization + x-ide-token; x-cloudide-token belongs to account domain.
		"Authorization":        "Cloud-IDE-JWT " + token,
		"X-Ide-Token":          token,
		"Content-Type":         "application/json",
		"Accept":               "application/json",
		"X-App-Id":             ep.appID(),
		"app-version":          appVersion,
		"X-App-Version":        appVersion,
		"X-Ide-Version":        appVersion,
		"X-Ide-Version-Type":   "stable",
		"X-Plugin-Channel":     "desktop",
		"X-Ide-Function":       function,
		"X-Request-Id":         requestID,
		"X-Custom-Trace-Id":    trace,
		"X-Flow-Traceparent":   fmt.Sprintf("04-%s-%s-01", trace, span),
		"traceparent":          fmt.Sprintf("00-%s-%s-01", trace, span),
		"request-traffic-type": "prod",
		"X-Device-Cpu":         cpu,
		"X-Device-Id":          device.DeviceID,
		"X-Machine-Id":         device.MachineID,
		"X-Device-Brand":       brand,
		"X-Device-Type":        devType,
		"X-Os-Version":         osVersion,
		"User-Agent":           config.TraeDesktopUserAgent(),
	}
	addTraeSDKBaseHeaders(h)
	if config.TraeLegacyTokenHeadersEnabled() {
		h["X-Cloudide-Token"] = token
	}
	if services := config.TraeAuthorizedServices(); services != "" {
		h["X-Trae-Authorized-Services"] = services
	}
	if capability := config.TraeExecReviewCapability(); capability != "" {
		h["X-Trae-Exec-Review-Capability"] = capability
	}
	if versionCode := ep.EndpointVersionCode(function, function, channel); versionCode != "" {
		h["X-App-Version-Code"] = versionCode
		h["X-Ide-Version-Code"] = versionCode
	}
	return h
}

// detailParamHeaders builds get_detail_param headers (completion version code, icube-ai plugin channel).
func detailParamHeaders(ep Endpoints, token, userID string, device account.DeviceProfile, function string) map[string]string {
	h := IDEHeaders(ep, token, userID, device, function, "", "")
	h["Accept"] = "*/*"
	h["X-Plugin-Channel"] = "icube-ai"
	delete(h, "X-Ide-Function")
	delete(h, "request-traffic-type")
	delete(h, "X-App-Version-Code")
	delete(h, "X-App-Version")
	delete(h, "X-Ide-Version")
	delete(h, "X-Ide-Version-Type")
	if versionCode := ep.EndpointVersionCode("get_detail_param", function, ""); versionCode != "" {
		h["X-Ide-Version-Code"] = versionCode
	} else {
		delete(h, "X-Ide-Version-Code")
	}
	if osVersion := h["X-Os-Version"]; osVersion != "" {
		h["X-Os-Version"] = url.PathEscape(osVersion)
	}
	h["x-ss-dp"] = "787976"
	h["sec-fetch-dest"] = "empty"
	h["sec-fetch-mode"] = "no-cors"
	h["sec-fetch-site"] = "none"
	h["x-tt-trace-id"] = nativeTTTraceID()
	return h
}

// batchDetailHeaders builds batch_get_detail_param headers observed on the native model channel.
func batchDetailHeaders(ep Endpoints, token, userID string, device account.DeviceProfile) map[string]string {
	h := IDEHeaders(ep, token, userID, device, "batch_get_detail_param", "", "")
	h["User-Agent"] = config.TraeCloudUserAgent()
	h["Accept"] = "*/*"
	delete(h, "X-Ide-Function")
	delete(h, "X-Plugin-Channel")
	delete(h, "request-traffic-type")
	h["X-Request-Id"] = "req_" + randomUUID()
	h["x-requested-at-ms"] = strconv.FormatInt(time.Now().UnixMilli(), 10)
	h["x-ss-dp"] = "787976"
	h["x-user-region"] = "CN"
	h["x-harness"] = "1"
	h["x-agent-host-type"] = "0"
	h["x-bridge-transport"] = "aha"
	h["Referer"] = refererForGateway(ep.ModelGateway, "/api/ide/v1/batch_get_detail_param")
	h["sec-fetch-dest"] = "empty"
	h["sec-fetch-mode"] = "no-cors"
	h["sec-fetch-site"] = "none"
	h["x-tt-trace-id"] = nativeTTTraceID()
	return h
}

const (
	defaultResponseHeaderTimeout = 60 * time.Second
	responseHeaderTimeoutMargin  = 15 * time.Second
)

// ResponseHeaderTimeoutForFirstToken 根据配置的首字超时推导等待响应头的上限；
// 配置未启用时保持 60s 默认值，启用时在首字超时上增加安全余量，
// 避免网关等待首字期间被 Transport 的响应头超时提前打断。
func ResponseHeaderTimeoutForFirstToken(seconds int) time.Duration {
	if seconds <= 0 {
		return defaultResponseHeaderTimeout
	}
	return time.Duration(seconds)*time.Second + responseHeaderTimeoutMargin
}

func newHTTPTransport(responseHeaderTimeout time.Duration) *http.Transport {
	if responseHeaderTimeout <= 0 {
		responseHeaderTimeout = defaultResponseHeaderTimeout
	}
	return &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          512,
		MaxIdleConnsPerHost:   128,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		ResponseHeaderTimeout: responseHeaderTimeout,
	}
}

// NewHTTPClient 返回供上游请求使用的 HTTP 客户端（无总超时，流式读取靠 context 控制）。
func NewHTTPClient() *http.Client {
	return &http.Client{Transport: newHTTPTransport(defaultResponseHeaderTimeout)}
}

// NewHTTPClientWithTimeout 返回指定响应头超时的 HTTP 客户端；timeout<=0 时使用默认 60s。
func NewHTTPClientWithTimeout(responseHeaderTimeout time.Duration) *http.Client {
	return &http.Client{Transport: newHTTPTransport(responseHeaderTimeout)}
}

func newHTTPClient() *http.Client {
	return NewHTTPClient()
}

func newHTTPClientForConfig(cfg *config.Config) *http.Client {
	sec := 0
	if cfg != nil {
		sec = cfg.FirstTokenTimeout
	}
	return NewHTTPClientWithTimeout(ResponseHeaderTimeoutForFirstToken(sec))
}

// DynamicTransport 支持运行时热更新 ResponseHeaderTimeout 的 RoundTripper；
// 通过 RWMutex 保护底层 Transport 切换，避免与在途请求产生数据竞争。
type DynamicTransport struct {
	mu      sync.RWMutex
	tr      *http.Transport
	version uint64
	egress  *egress.Router
}

// NewDynamicTransport 创建可热更新响应头超时的 Transport。
func NewDynamicTransport(responseHeaderTimeout time.Duration) *DynamicTransport {
	return &DynamicTransport{tr: newHTTPTransport(responseHeaderTimeout)}
}

func (t *DynamicTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if t.egress != nil {
		resp, ok, err := t.egress.RoundTripMatched(req)
		if err != nil {
			return nil, err
		}
		if ok {
			return resp, nil
		}
	}
	t.mu.RLock()
	tr := t.tr
	t.mu.RUnlock()
	return tr.RoundTrip(req)
}

// SetEgress 挂载网络出口路由器；命中绑定的账号池/后端时改用该出口 Transport，否则保持原行为。
func (t *DynamicTransport) SetEgress(router *egress.Router) {
	t.mu.Lock()
	t.egress = router
	t.mu.Unlock()
}

// SetResponseHeaderTimeout 重建底层 Transport 并原子切换；旧连接池异步关闭空闲连接。
func (t *DynamicTransport) SetResponseHeaderTimeout(responseHeaderTimeout time.Duration) {
	t.mu.Lock()
	old := t.tr
	t.tr = newHTTPTransport(responseHeaderTimeout)
	t.version++
	t.mu.Unlock()
	if old != nil {
		old.CloseIdleConnections()
	}
}

// DeriveTransport 衍生一份同超时配置的独立 Transport，供网络出口路由附加代理后使用。
func (t *DynamicTransport) DeriveTransport() *http.Transport {
	t.mu.RLock()
	defer t.mu.RUnlock()
	timeout := defaultResponseHeaderTimeout
	if t.tr != nil && t.tr.ResponseHeaderTimeout > 0 {
		timeout = t.tr.ResponseHeaderTimeout
	}
	return newHTTPTransport(timeout)
}

// TransportVersion 返回底层 Transport 切换版本号，供出口路由器缓存失效。
func (t *DynamicTransport) TransportVersion() uint64 {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.version
}

// ResponseHeaderTimeout 返回当前生效的响应头超时时间。
func (t *DynamicTransport) ResponseHeaderTimeout() time.Duration {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.tr == nil {
		return 0
	}
	return t.tr.ResponseHeaderTimeout
}

// IDEDetailParam 调用 get_detail_param 拉取指定功能的配置行（原始 JSON）。
func IDEDetailParam(ctx context.Context, client *http.Client, ep Endpoints, token, userID string, device account.DeviceProfile, function string) (json.RawMessage, error) {
	if client == nil {
		client = newHTTPClient()
	}
	if function == "" {
		function = "chat_v3"
	}
	body := map[string]any{
		"function":            function,
		"config_names":        nil,
		"need_prompt":         false,
		"current_config_info": nil,
		"poly_prompt":         true,
		"mode_type":           nil,
		"agent_type":          nil,
	}
	raw, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, ep.ModelGateway+"/api/ide/v1/get_detail_param", bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	for k, v := range detailParamHeaders(ep, token, userID, device, function) {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if resp.StatusCode >= http.StatusBadRequest {
		return nil, fmt.Errorf("ide detail param HTTP %d: %s", resp.StatusCode, truncateBytes(data, 300))
	}
	return json.RawMessage(data), nil
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func randomUUID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func truncateBytes(b []byte, limit int) string {
	if len(b) <= limit {
		return string(b)
	}
	return string(b[:limit])
}
