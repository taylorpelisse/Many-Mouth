package config

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// Config 保存网关运行配置。环境变量名与 Trae Mouth 保持兼容。
type Config struct {
	Root    string
	DataDir string
	DBPath  string
	// MasterKey 是 32 字节主密钥，来自 TRAE_MOUTH_MASTER_KEY 或 data/master.key。
	MasterKey []byte

	AdminUsername string
	AdminPassword string
	Host          string
	Port          int
	Workers       int

	SessionTTL    int
	ImportCodeTTL int
	APIKey        string

	DefaultConcurrency int
	ModelCatalogTTL    int

	AllowLocalImport bool
	AllowLocalNoAuth bool
	TrustProxy       bool
	CookieSecure     string // auto / true / false
	PublicBaseURL    string
	LogLevel         string

	ModelsListIDE       bool
	ModelsListSolo      bool
	ModelsListAgent     bool
	ModelsMergeChannels bool

	NativeTools bool
	NativeV5    bool
	// NativeAvailableTools 自定义写入上游 available_tool_list 的基础名单（逗号分隔或 JSON 数组字符串）；
	// 留空时依次回退环境变量 TRAE_MOUTH_NATIVE_AVAILABLE_TOOLS 与代码默认冷门名单。
	NativeAvailableTools string
	// NativeMasterKey 自定义原生请求体加密主密钥；优先级：设置项 > env > boot-config > 内置默认值。
	NativeMasterKey string
	// NativeContinuation 控制系统服务端续聊（V3/V5 跨用户轮复用服务端 history，设置项 native_continuation）。
	NativeContinuation bool
	// NativeMultiModelContinuation 控制切换模型时是否沿用服务端上下文（设置项 native_multi_model_continuation，默认 true）。
	NativeMultiModelContinuation bool
	// NativeSummaryParallel 控制非工作轮超预算分段压缩是否使用并发（设置项 native_summary_parallel，默认 false 顺序执行）。
	NativeSummaryParallel bool
	// NativeSummaryParallelWorkers 是分段压缩开启并行时的并发数（设置项 native_summary_parallel_workers，默认 3，最小 2）。
	NativeSummaryParallelWorkers int

	FirstTokenTimeout int
	StreamHeartbeat   int
	// StreamHeartbeatFailover 开启后，流式请求在换号重试期间以间隔心跳保活连接，避免客户端等待超时报错。
	StreamHeartbeatFailover bool
	// StreamSmooth 开启后，网关按实测平均产字速率对成批到达的分片做速率匹配匀速下发，平滑上游波间停顿；均匀细流直通，结束前排空不延迟。
	StreamSmooth bool
	// AccountFailoverLimit 是单次请求最多换号次数；-1 表示自动取账号池账号数 - 1。
	AccountFailoverLimit int
	AccountCooldown      int
	// 三端积分耗尽后的冷却秒数；默认 24 小时，可在通用设置分别调整。
	CreditExhaustedCooldownTrae  int
	CreditExhaustedCooldownXhx   int
	CreditExhaustedCooldownBuddy int
	MaxRequestBytes              int64

	// 以下补齐参考 Python Config 的其余配置项
	RefreshWindow           int
	RefreshDeviceInfo       bool
	TokenRefreshEnabled     bool
	RefreshInterval         int
	ReasoningAsContent      bool
	ReasoningMapping        bool
	StrictToolArgs          bool
	ToolResultMaxChars      int
	HistoryMaxChars         int
	HistoryMaxMessages      int
	NativeInterval          float64
	NativeRetries           int
	NativeHistoryRatio      float64
	NativeHistoryChars      int
	NativeHistoryTTL        int
	BillingWindowSeconds    int
	BillingScanSeconds      int
	ConversationAffinityTTL int
	MinAccountCredits       float64
	PreferExpiringCredits   bool
	// AccountRotationCreditShare 由 Buddy / Xhx 始终读取；Trae 与 AccountRotationIdleSeconds 一样，
	// 仅在「服务端续聊」(NativeContinuation) 关闭时读取（旧规则：空闲 / 消耗占比换号）。
	AccountRotationIdleSeconds int
	AccountRotationCreditShare float64
	PrewarmCatalogs            bool
	InstallerManaged           bool
	DisableSelfUpdate          bool
	AutoUpdate                 bool
	AutoUpdateScope            string
	CheckinAuto                bool
	CheckinAutoTime            string // 每日自动签到的两个时间段（HH:MM，逗号隔开），默认 09:00,21:00。
	CheckinUngrouped           bool
	AccountStaggerSeconds      int
	AccountJitterSeconds       int
	ScheduleJitterMinutes      int
	TokenRefreshMarginHours    int
	KeepaliveTime              string
	CreditRefreshTimes         string
	CatalogRefreshTime         string
	// CachedInferPrecision 控制账单未报缓存命中时按积分反推缓存 token 的积分精度：off / standard / high。
	CachedInferPrecision string
	// CachedInferMinCredits 低于该积分时不反推，避免舍入误差放大；0 表示不限制。
	CachedInferMinCredits float64
	ImageHistoryTTL       int

	TraeAuthHost          string
	TraeClientID          string
	TraeWebOrigin         string
	ModelGateway          string
	UsageAPIHost          string
	LoginAppVersion       string
	NativeAppVersion      string
	IDEVersion            string
	IDEVersionCode        string
	CompletionVersionCode string
}

// SecondsPerDay 是一天的秒数，供各端秒级 TTL/冷却常量复用。
const SecondsPerDay = 24 * 3600

// DefaultCreditExhaustedCooldownSeconds 是积分耗尽后的默认冷却秒数（7 天）。
const DefaultCreditExhaustedCooldownSeconds = 7 * SecondsPerDay

// CreditExhaustedCooldownFor 返回指定后端积分耗尽后的冷却秒数；未配置时回退 7 天。
func (c *Config) CreditExhaustedCooldownFor(provider string) int {
	if c == nil {
		return DefaultCreditExhaustedCooldownSeconds
	}
	var seconds int
	switch strings.ToLower(strings.TrimSpace(provider)) {
	case "trae":
		seconds = c.CreditExhaustedCooldownTrae
	case "xhx":
		seconds = c.CreditExhaustedCooldownXhx
	case "buddy":
		seconds = c.CreditExhaustedCooldownBuddy
	}
	if seconds <= 0 {
		return DefaultCreditExhaustedCooldownSeconds
	}
	return seconds
}

// Day 是一天的时长，供 time.Duration 场景复用。
const Day = 24 * time.Hour

// ErrNotImplemented 在骨架阶段由待实现的函数返回。
var ErrNotImplemented = errors.New("not implemented")

// Load 读取 .env、环境变量并加载 master.key。
// 由 Phase 1 基础层实现，签名与字段名保持固定。
func Load(root string) (*Config, error) {
	base := strings.TrimSpace(root)
	if base == "" {
		if wd, err := os.Getwd(); err == nil {
			base = wd
		}
	}
	if abs, err := filepath.Abs(base); err == nil {
		base = abs
	}

	// .env 只补充尚未导出的环境变量
	for key, value := range loadEnvFile(filepath.Join(base, ".env")) {
		if _, exists := os.LookupEnv(key); !exists {
			_ = os.Setenv(key, value)
		}
	}
	dataDir := resolvePath(env("TRAE_MOUTH_DATA_DIR", filepath.Join(base, "data")), base)
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, err
	}
	// 接入 Trae boot-config 动态读取（masticate 主密钥 mics_sj3gy 等）；缺失时由 env/内置默认值兜底。
	configureTraeBootConfig(dataDir)
	dbPath := resolvePath(env("TRAE_MOUTH_DB_PATH", filepath.Join(dataDir, "trae_mouth.db")), dataDir)
	masterKey, err := loadMasterKey(dataDir)
	if err != nil {
		return nil, err
	}

	workers := envInt("TRAE_MOUTH_WORKERS", 1)
	if workers < 1 {
		workers = 1
	}
	// 安装程序安装的网关：更新由安装器负责，网页面板关闭自更新与自动更新。
	installerManaged := false
	if st, err := os.Stat(filepath.Join(base, "install_mode")); err == nil && !st.IsDir() {
		installerManaged = true
	}
	trae := DefaultTraeProfile()

	return &Config{
		Root:                base,
		DataDir:             dataDir,
		DBPath:              dbPath,
		MasterKey:           masterKey,
		AdminUsername:       env("TRAE_MOUTH_ADMIN_USERNAME", "admin"),
		AdminPassword:       env("TRAE_MOUTH_ADMIN_PASSWORD", ""),
		Host:                env("TRAE_MOUTH_HOST", "127.0.0.1"),
		Port:                envInt("TRAE_MOUTH_PORT", 18792),
		Workers:             workers,
		SessionTTL:          envInt("TRAE_MOUTH_SESSION_TTL", 7*SecondsPerDay),
		ImportCodeTTL:       envInt("TRAE_MOUTH_IMPORT_CODE_TTL", 600),
		APIKey:              env("TRAE_MOUTH_API_KEY", ""),
		DefaultConcurrency:  envInt("TRAE_MOUTH_DEFAULT_CONCURRENCY", 3),
		ModelCatalogTTL:     envInt("TRAE_MOUTH_MODEL_CATALOG_TTL", SecondsPerDay),
		AllowLocalImport:    EnvBool("TRAE_MOUTH_ALLOW_LOCAL_IMPORT", true),
		AllowLocalNoAuth:    EnvBool("TRAE_MOUTH_ALLOW_LOCAL_NO_AUTH", false),
		TrustProxy:          EnvBool("TRAE_MOUTH_TRUST_PROXY", false),
		CookieSecure:        envTristate("TRAE_MOUTH_COOKIE_SECURE", "auto"),
		PublicBaseURL:       strings.TrimRight(env("TRAE_MOUTH_PUBLIC_BASE_URL", ""), "/"),
		LogLevel:            strings.ToUpper(env("TRAE_MOUTH_LOG_LEVEL", "INFO")),
		ModelsListIDE:       EnvBool("TRAE_MOUTH_MODELS_IDE", true),
		ModelsListSolo:      EnvBool("TRAE_MOUTH_MODELS_SOLO", true),
		ModelsListAgent:     EnvBool("TRAE_MOUTH_MODELS_AGENT", false),
		ModelsMergeChannels: EnvBool("TRAE_MOUTH_MODELS_MERGE_CHANNELS", false),
		NativeTools:         true,
		// V5 上游通道默认关闭（通道不稳定）；需要时用 TRAE_MOUTH_NATIVE_V5=1 或后台开关显式开启
		NativeV5:                     EnvBool("TRAE_MOUTH_NATIVE_V5", false),
		NativeContinuation:           EnvBool("TRAE_MOUTH_NATIVE_CONTINUATION", true),
		NativeMultiModelContinuation: EnvBool("TRAE_MOUTH_NATIVE_MULTI_MODEL_CONTINUATION", true),
		NativeSummaryParallel:        EnvBool("TRAE_MOUTH_NATIVE_SUMMARY_PARALLEL", false),
		NativeSummaryParallelWorkers: envInt("TRAE_MOUTH_NATIVE_SUMMARY_PARALLEL_WORKERS", 3),
		FirstTokenTimeout:            envInt("TRAE_MOUTH_FIRST_TOKEN_TIMEOUT", 60),
		StreamHeartbeat:              envInt("TRAE_MOUTH_STREAM_HEARTBEAT", 15),
		StreamHeartbeatFailover:      EnvBool("TRAE_MOUTH_STREAM_HEARTBEAT_FAILOVER", true),
		StreamSmooth:                 EnvBool("TRAE_MOUTH_STREAM_SMOOTH", true),
		AccountFailoverLimit:         envInt("TRAE_MOUTH_ACCOUNT_FAILOVER_LIMIT", -1),
		AccountCooldown:              envInt("TRAE_MOUTH_ACCOUNT_COOLDOWN", 120),
		CreditExhaustedCooldownTrae:  envInt("TRAE_MOUTH_CREDIT_EXHAUSTED_COOLDOWN_TRAE", 7*SecondsPerDay),
		CreditExhaustedCooldownXhx:   envInt("TRAE_MOUTH_CREDIT_EXHAUSTED_COOLDOWN_XHX", 7*SecondsPerDay),
		CreditExhaustedCooldownBuddy: envInt("TRAE_MOUTH_CREDIT_EXHAUSTED_COOLDOWN_BUDDY", 7*SecondsPerDay),
		MaxRequestBytes:              int64(envInt("TRAE_MOUTH_MAX_REQUEST_BYTES", 64*1024*1024)),

		RefreshWindow:              envInt("TRAE_MOUTH_REFRESH_WINDOW", SecondsPerDay),
		RefreshDeviceInfo:          true,
		TokenRefreshEnabled:        true,
		RefreshInterval:            envInt("TRAE_MOUTH_REFRESH_INTERVAL", 300),
		ReasoningAsContent:         EnvBool("TRAE_MOUTH_REASONING_AS_CONTENT", true),
		StrictToolArgs:             true,
		ToolResultMaxChars:         envInt("TRAE_MOUTH_TOOL_RESULT_MAX_CHARS", 30000),
		HistoryMaxChars:            envInt("TRAE_MOUTH_HISTORY_MAX_CHARS", 0),
		HistoryMaxMessages:         envInt("TRAE_MOUTH_HISTORY_MAX_MESSAGES", 0),
		NativeInterval:             envFloat("TRAE_MOUTH_NATIVE_INTERVAL", 0.0),
		NativeRetries:              envInt("TRAE_MOUTH_NATIVE_RETRIES", 3),
		NativeHistoryRatio:         1.0,
		NativeHistoryChars:         0,
		NativeHistoryTTL:           2 * SecondsPerDay,
		BillingWindowSeconds:       envInt("TRAE_MOUTH_BILLING_WINDOW", 60),
		BillingScanSeconds:         envInt("TRAE_MOUTH_BILLING_SCAN", 5),
		ConversationAffinityTTL:    envInt("TRAE_MOUTH_CONVERSATION_AFFINITY_TTL", 2*SecondsPerDay),
		MinAccountCredits:          envFloat("TRAE_MOUTH_MIN_ACCOUNT_CREDITS", 25.0),
		PreferExpiringCredits:      EnvBool("TRAE_MOUTH_PREFER_EXPIRING_CREDITS", true),
		AccountRotationIdleSeconds: envInt("TRAE_MOUTH_ROTATION_IDLE_SECONDS", 1800),
		AccountRotationCreditShare: envFloat("TRAE_MOUTH_ROTATION_CREDIT_SHARE", 0.0),
		PrewarmCatalogs:            EnvBool("TRAE_MOUTH_PREWARM_CATALOGS", true),
		InstallerManaged:           installerManaged,
		DisableSelfUpdate:          EnvBool("TRAE_MOUTH_DISABLE_SELF_UPDATE", false) || installerManaged,
		AutoUpdate:                 !installerManaged && EnvBool("TRAE_MOUTH_AUTO_UPDATE", false),
		AutoUpdateScope:            env("TRAE_MOUTH_AUTO_UPDATE_SCOPE", "patch"),
		CheckinAuto:                false,
		CheckinAutoTime:            "09:00,21:00",
		CheckinUngrouped:           true,
		AccountStaggerSeconds:      5,
		AccountJitterSeconds:       5,
		ScheduleJitterMinutes:      10,
		TokenRefreshMarginHours:    24,
		KeepaliveTime:              "10:30",
		CreditRefreshTimes:         "08:30,14:30,20:30",
		CatalogRefreshTime:         "10:00",
		CachedInferPrecision:       "high",
		CachedInferMinCredits:      0,
		ImageHistoryTTL:            12 * 3600,

		TraeAuthHost:          env("TRAE_AUTH_HOST", trae.AuthHost),
		TraeClientID:          env("TRAE_CLIENT_ID", trae.ClientID),
		TraeWebOrigin:         env("TRAE_WEB_ORIGIN", trae.WebOrigin),
		ModelGateway:          env("TRAE_MODEL_GATEWAY", trae.ModelGateway),
		UsageAPIHost:          env("TRAE_USAGE_API_HOST", trae.UsageAPIHost),
		LoginAppVersion:       env("TRAE_LOGIN_APP_VERSION", trae.LoginAppVersion),
		NativeAppVersion:      env("TRAE_NATIVE_APP_VERSION", trae.NativeAppVersion),
		IDEVersion:            env("TRAE_IDE_VERSION", trae.IDEVersion),
		IDEVersionCode:        env("TRAE_IDE_VERSION_CODE", trae.IDEVersionCode),
		CompletionVersionCode: env("TRAE_COMPLETION_VERSION_CODE", trae.CompletionVersionCode),
		NativeMasterKey:       env("TRAE_MOUTH_NATIVE_MASTER_KEY", ""),
	}, nil
}

// loadEnvFile 解析 .env，返回 key -> value。
func loadEnvFile(path string) map[string]string {
	values := map[string]string{}
	raw, err := os.ReadFile(path)
	if err != nil {
		return values
	}
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		idx := strings.Index(line, "=")
		if idx < 0 {
			continue
		}
		key := strings.TrimSpace(line[:idx])
		value := strings.TrimSpace(line[idx+1:])
		if len(value) >= 2 && value[0] == value[len(value)-1] && (value[0] == '\'' || value[0] == '"') {
			value = value[1 : len(value)-1]
		}
		if key != "" {
			values[key] = value
		}
	}
	return values
}

func env(name, def string) string {
	if value, ok := os.LookupEnv(name); ok {
		return strings.TrimSpace(value)
	}
	return def
}

func envInt(name string, def int) int {
	raw := env(name, strconv.Itoa(def))
	n, err := strconv.Atoi(raw)
	if err != nil {
		return def
	}
	return n
}

// EnvBool 读取布尔环境变量：支持 1/0/true/false/yes/no/on/off（不区分大小写），未设置或无法解析时返回 def。
func EnvBool(name string, def bool) bool {
	raw, ok := os.LookupEnv(name)
	if !ok {
		return def
	}
	raw = strings.TrimSpace(strings.ToLower(raw))
	switch raw {
	case "":
		return def
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	}
	if v, err := strconv.ParseBool(raw); err == nil {
		return v
	}
	return def
}

func envTristate(name, def string) string {
	raw := strings.ToLower(env(name, def))
	switch raw {
	case "1", "true", "yes", "on":
		return "true"
	case "0", "false", "no", "off":
		return "false"
	case "auto", "":
		return "auto"
	default:
		return def
	}
}

func envFloat(name string, def float64) float64 {
	raw := env(name, strconv.FormatFloat(def, 'g', -1, 64))
	f, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return def
	}
	return f
}

func expandUser(path string) string {
	if path == "~" {
		if home, err := os.UserHomeDir(); err == nil {
			return home
		}
		return path
	}
	if strings.HasPrefix(path, "~/") || strings.HasPrefix(path, "~\\") {
		if home, err := os.UserHomeDir(); err == nil {
			return filepath.Join(home, path[2:])
		}
	}
	return path
}

func resolvePath(value, base string) string {
	path := expandUser(value)
	if filepath.IsAbs(path) {
		return filepath.Clean(path)
	}
	return filepath.Clean(filepath.Join(base, path))
}

func loadMasterKey(dataDir string) ([]byte, error) {
	raw := env("TRAE_MOUTH_MASTER_KEY", "")
	var key []byte
	var err error
	if raw != "" {
		key, err = decodeKey(raw)
		if err != nil {
			return nil, err
		}
	} else {
		keyFile := resolvePath(env("TRAE_MOUTH_MASTER_KEY_FILE", filepath.Join(dataDir, "master.key")), dataDir)
		_, statErr := os.Stat(keyFile)
		switch {
		case statErr == nil:
			content, readErr := os.ReadFile(keyFile)
			if readErr != nil {
				return nil, readErr
			}
			key, err = decodeKey(string(content))
			if err != nil {
				return nil, err
			}
		case errors.Is(statErr, os.ErrNotExist):
			key, err = createMasterKey(keyFile)
			if err != nil {
				return nil, err
			}
		default:
			return nil, statErr
		}
	}
	if len(key) != 32 {
		return nil, fmt.Errorf("master key must be 32 bytes, got %d", len(key))
	}
	return key, nil
}

// createMasterKey 原子创建 master.key（权限 0600），并发进程首次启动时等待对方写完。
func createMasterKey(keyFile string) ([]byte, error) {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(keyFile), 0o755); err != nil {
		return nil, err
	}
	fh, err := os.OpenFile(keyFile, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			for i := 0; i < 50; i++ {
				if content, readErr := os.ReadFile(keyFile); readErr == nil {
					if raw := strings.TrimSpace(string(content)); raw != "" {
						return decodeKey(raw)
					}
				}
				time.Sleep(50 * time.Millisecond)
			}
			return nil, errors.New("master key file exists but is empty")
		}
		return nil, err
	}
	if _, err := fh.WriteString(base64.URLEncoding.EncodeToString(key)); err != nil {
		_ = fh.Close()
		return nil, err
	}
	if err := fh.Close(); err != nil {
		return nil, err
	}
	return key, nil
}

func decodeKey(raw string) ([]byte, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, errors.New("empty master key")
	}
	var key []byte
	var err error
	switch {
	case strings.HasPrefix(raw, "base64:"):
		key, err = decodeB64URL(raw[7:])
	case strings.HasPrefix(raw, "hex:"):
		key, err = hex.DecodeString(stripSpaces(raw[4:]))
	case len(raw) == 64:
		if k, hexErr := hex.DecodeString(stripSpaces(raw)); hexErr == nil {
			key = k
		} else {
			key, err = decodeB64URL(raw)
		}
	default:
		key, err = decodeB64URL(raw)
	}
	if err != nil {
		return nil, errors.New("master key must be base64/hex encoded")
	}
	return key, nil
}

func stripSpaces(value string) string {
	return strings.Join(strings.Fields(value), "")
}

// decodeB64URL 兼容 Python urlsafe_b64decode：自动补齐填充，也接受标准字母表。
func decodeB64URL(value string) ([]byte, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return []byte{}, nil
	}
	if rem := len(value) % 4; rem != 0 {
		value += strings.Repeat("=", 4-rem)
	}
	if out, err := base64.URLEncoding.DecodeString(value); err == nil {
		return out, nil
	}
	if out, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(value, "=")); err == nil {
		return out, nil
	}
	return base64.StdEncoding.DecodeString(value)
}
