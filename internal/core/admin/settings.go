package admin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/many-mouth/many-mouth/internal/core/adminapi"
	"github.com/many-mouth/many-mouth/internal/core/checkinslot"
	"github.com/many-mouth/many-mouth/internal/core/config"
	coreruntime "github.com/many-mouth/many-mouth/internal/core/runtime"
	"github.com/many-mouth/many-mouth/internal/core/store"
	"github.com/many-mouth/many-mouth/internal/core/update"
)

var (
	timeHHMMRe = regexp.MustCompile(`^([01]\d|2[0-3]):([0-5]\d)$`)
	versionRe  = regexp.MustCompile(`^\d+(?:\.\d+)+$`)
)

// Python PERSISTED_SETTING_KEYS 对应的持久化键。
var persistedSettingKeys = []string{
	"models_list_ide", "models_list_solo", "models_list_agent", "models_merge_channels", "native_v5", "native_continuation", "native_multi_model_continuation", "native_summary_parallel", "native_summary_parallel_workers", "auto_update", "auto_update_scope", "default_concurrency",
	"account_cooldown", "credit_exhausted_cooldown_trae", "credit_exhausted_cooldown_xhx", "credit_exhausted_cooldown_buddy", "account_failover_limit", "min_account_credits", "prefer_expiring_credits",
	"token_refresh_enabled", "native_interval", "native_retries",
	"account_rotation_credit_share", "first_token_timeout", "billing_window_seconds",
	"billing_scan_seconds", "model_catalog_ttl", "refresh_interval", "reasoning_as_content",
	"reasoning_mapping", "prewarm_catalogs",
	"max_request_bytes", "tool_result_max_chars", "history_max_chars", "history_max_messages",
	"model_gateway", "auth_host",
	"checkin_auto", "checkin_auto_time", "checkin_ungrouped", "account_stagger_seconds",
	"account_jitter_seconds", "schedule_jitter_minutes", "token_refresh_margin_hours", "keepalive_time",
	"credit_refresh_times", "catalog_refresh_time", "cached_infer_precision", "cached_infer_min_credits",
	"ide_version", "ide_version_code",
	"account_rotation_idle_seconds", "conversation_affinity_ttl", "native_history_ttl",
	"stream_heartbeat", "stream_heartbeat_failover", "stream_smooth", "native_available_tools",
	"login_app_version", "native_app_version", "completion_version_code", "native_master_key",
}

var settingsAllowed = map[string]bool{
	"default_concurrency": true, "account_max_concurrency": true,
	"account_cooldown": true, "account_cooldown_seconds": true, "account_failover_limit": true,
	"credit_exhausted_cooldown_trae": true, "credit_exhausted_cooldown_xhx": true, "credit_exhausted_cooldown_buddy": true,
	"min_account_credits": true, "prefer_expiring_credits": true,
	"token_refresh_enabled": true, "session_credit_share": true, "native_interval": true,
	"native_retries": true, "first_token_timeout": true, "billing_window_seconds": true,
	"billing_scan_seconds": true, "model_catalog_ttl": true, "refresh_interval": true,
	"reasoning_as_content": true, "reasoning_mapping": true,
	"models_list_ide": true, "models_list_solo": true, "models_list_agent": true, "models_merge_channels": true,
	"native_v5":                       true,
	"native_continuation":             true,
	"native_multi_model_continuation": true,
	"native_summary_parallel":         true,
	"native_summary_parallel_workers": true,
	"native_available_tools":          true,
	"auto_update":                     true, "auto_update_scope": true, "prewarm_catalogs": true,
	"max_request_bytes": true, "tool_result_max_chars": true,
	"history_max_chars": true, "history_max_messages": true,
	"model_gateway": true, "auth_host": true,
	"checkin_auto": true, "checkin_auto_time": true, "checkin_ungrouped": true,
	"account_stagger_seconds": true, "account_jitter_seconds": true, "schedule_jitter_minutes": true,
	"token_refresh_margin_hours": true, "keepalive_time": true, "credit_refresh_times": true,
	"catalog_refresh_time": true, "cached_infer_precision": true, "cached_infer_min_credits": true,
	"ide_version": true, "ide_version_code": true,
	"account_rotation_idle_seconds": true, "conversation_affinity_ttl": true, "native_history_ttl": true,
	"stream_heartbeat": true, "stream_heartbeat_failover": true, "stream_smooth": true,
	"login_app_version": true, "native_app_version": true, "completion_version_code": true,
	"native_master_key": true,
}

var settingsIntKeys = map[string]bool{
	"default_concurrency": true, "account_max_concurrency": true, "account_cooldown": true,
	"account_cooldown_seconds": true, "account_failover_limit": true, "first_token_timeout": true,
	"credit_exhausted_cooldown_trae": true, "credit_exhausted_cooldown_xhx": true, "credit_exhausted_cooldown_buddy": true,
	"billing_window_seconds": true, "billing_scan_seconds": true, "model_catalog_ttl": true,
	"refresh_interval": true, "max_request_bytes": true, "tool_result_max_chars": true,
	"history_max_chars": true, "history_max_messages": true, "account_stagger_seconds": true,
	"account_jitter_seconds": true, "schedule_jitter_minutes": true, "token_refresh_margin_hours": true, "native_retries": true,
	"account_rotation_idle_seconds": true,
	"conversation_affinity_ttl":     true, "native_history_ttl": true, "stream_heartbeat": true,
	"native_summary_parallel_workers": true,
}

var settingsFloatKeys = map[string]bool{
	"min_account_credits": true, "session_credit_share": true, "native_interval": true,
	"cached_infer_min_credits": true,
}

var settingsPersistKeys = map[string]bool{
	"models_list_ide": true, "models_list_solo": true, "models_list_agent": true, "models_merge_channels": true,
	"ide_version":      true,
	"ide_version_code": true, "native_v5": true, "native_continuation": true, "native_multi_model_continuation": true, "native_summary_parallel": true, "native_summary_parallel_workers": true, "auto_update": true,
	"auto_update_scope": true, "default_concurrency": true, "account_cooldown": true,
	"credit_exhausted_cooldown_trae": true, "credit_exhausted_cooldown_xhx": true, "credit_exhausted_cooldown_buddy": true,
	"account_failover_limit": true, "min_account_credits": true, "prefer_expiring_credits": true,
	"token_refresh_enabled": true, "native_interval": true,
	"native_retries": true, "account_rotation_credit_share": true, "first_token_timeout": true,
	"native_available_tools": true,
	"billing_window_seconds": true, "billing_scan_seconds": true, "model_catalog_ttl": true,
	"refresh_interval": true, "reasoning_as_content": true, "reasoning_mapping": true,
	"prewarm_catalogs":  true,
	"max_request_bytes": true, "tool_result_max_chars": true, "history_max_chars": true,
	"history_max_messages": true,
	"model_gateway":        true, "auth_host": true, "checkin_auto": true, "checkin_auto_time": true,
	"checkin_ungrouped": true, "account_stagger_seconds": true, "account_jitter_seconds": true,
	"schedule_jitter_minutes":    true,
	"token_refresh_margin_hours": true, "keepalive_time": true, "credit_refresh_times": true,
	"catalog_refresh_time":          true,
	"cached_infer_precision":        true,
	"cached_infer_min_credits":      true,
	"account_rotation_idle_seconds": true, "conversation_affinity_ttl": true, "native_history_ttl": true,
	"stream_heartbeat": true, "stream_heartbeat_failover": true, "stream_smooth": true,
	"login_app_version": true, "native_app_version": true, "completion_version_code": true,
	"native_master_key": true,
}

var settingsPersistMap = map[string]string{
	"account_max_concurrency":  "default_concurrency",
	"account_cooldown_seconds": "account_cooldown",
	"session_credit_share":     "account_rotation_credit_share",
}

type settingRangeRule struct {
	min, max    float64
	label, unit string
}

// settingsRangeRules 是 /settings PATCH 的范围校验表：越界返回 400，不再静默 clamp。
var settingsRangeRules = map[string]settingRangeRule{
	"default_concurrency":             {1, 0, "单账号并发数", ""},
	"account_max_concurrency":         {1, 0, "单账号并发数", ""},
	"account_cooldown":                {30, config.SecondsPerDay, "冷却时长", "秒"},
	"account_cooldown_seconds":        {30, config.SecondsPerDay, "冷却时长", "秒"},
	"credit_exhausted_cooldown_trae":  {60, 30 * config.SecondsPerDay, "Trae 积分用尽冷却", "秒"},
	"credit_exhausted_cooldown_xhx":   {60, 30 * config.SecondsPerDay, "Xhx 积分用尽冷却", "秒"},
	"credit_exhausted_cooldown_buddy": {60, 30 * config.SecondsPerDay, "Buddy 积分用尽冷却", "秒"},
	"account_failover_limit":          {0, 0, "最多换号次数", ""},
	"first_token_timeout":             {10, 600, "首字超时", "秒"},
	"min_account_credits":             {0, 1e9, "最低积分阈值", ""},
	"session_credit_share":            {0, 100, "单会话消耗占比", "%"},
	"billing_window_seconds":          {30, 900, "结算窗口", "秒"},
	"billing_scan_seconds":            {1, 600, "轮询间隔", "秒"},
	"model_catalog_ttl":               {10, 0, "模型目录缓存", "秒"},
	"refresh_interval":                {30, 0, "刷新间隔", "秒"},
	"max_request_bytes":               {1024, 0, "请求体上限", "字节"},
	"tool_result_max_chars":           {1000, 1000000, "工具结果最大字符", ""},
	"history_max_messages":            {0, 1000, "历史最大消息数", ""},
	"native_interval":                 {0, 120, "原生通道最小间隔", "秒"},
	"native_retries":                  {0, 10, "原生通道重试次数", ""},
	"stream_heartbeat":                {0, 3600, "流式心跳间隔", "秒"},
	"conversation_affinity_ttl":       {0, 30 * config.SecondsPerDay, "会话粘性时长", "秒"},
	"native_history_ttl":              {3600, 30 * config.SecondsPerDay, "会话续聊时长", "秒"},
	"account_rotation_idle_seconds":   {0, 30 * config.SecondsPerDay, "账号轮换空闲时长", "秒"},
	"account_stagger_seconds":         {0, 600, "账号间隔", "秒"},
	"account_jitter_seconds":          {0, 3600, "随机抖动上限", "秒"},
	"schedule_jitter_minutes":         {0, 180, "定时抖动", "分钟"},
	"token_refresh_margin_hours":      {1, 336, "令牌刷新提前量", "小时"},
	"cached_infer_min_credits":        {0, 0, "最低反推积分", "积分"},
}

func formatRangeNumber(v float64) string {
	return strconv.FormatFloat(v, 'f', -1, 64)
}

func validateSettingRange(key string, value any) error {
	rule, ok := settingsRangeRules[key]
	if !ok {
		return nil
	}
	n, ok := toFloatValue(value)
	if !ok {
		return nil
	}
	if n < rule.min || (rule.max > 0 && n > rule.max) {
		if rule.max > 0 {
			return fmt.Errorf("%s需在 %s 到 %s %s之间", rule.label, formatRangeNumber(rule.min), formatRangeNumber(rule.max), rule.unit)
		}
		return fmt.Errorf("%s不能小于 %s %s", rule.label, formatRangeNumber(rule.min), rule.unit)
	}
	return nil
}

// settingsPayload 对应 admin_console.py 的 settings_payload()。
func (a *Admin) settingsPayload() map[string]any {
	cfg := a.cfg
	if cfg == nil {
		cfg = &config.Config{}
	}
	return map[string]any{
		"upstream_mode": "ide", "upstream_base_url": cfg.ModelGateway, "upstream_timeout": 600, "upstream_connect_timeout": 30,
		"ide_version": cfg.IDEVersion, "ide_version_code": cfg.IDEVersionCode,
		"completion_version_code": cfg.CompletionVersionCode, "login_app_version": cfg.LoginAppVersion,
		"native_app_version": cfg.NativeAppVersion, "native_master_key": masked(cfg.NativeMasterKey),
		"catalog_function":     "chat_v3",
		"allow_unknown_models": false, "native_tools": true, "native_v5": cfg.NativeV5,
		"native_continuation": cfg.NativeContinuation, "native_multi_model_continuation": cfg.NativeMultiModelContinuation,
		"native_summary_parallel": cfg.NativeSummaryParallel, "native_summary_parallel_workers": cfg.NativeSummaryParallelWorkers,
		"native_available_tools": cfg.NativeAvailableTools,
		"auto_update":            cfg.AutoUpdate, "auto_update_scope": cfg.AutoUpdateScope,
		"send_max_tokens": false, "send_reasoning_effort": true, "sse_heartbeat": 0,
		"model_cache_ttl": cfg.ModelCatalogTTL, "default_concurrency": cfg.DefaultConcurrency,
		"account_max_concurrency": cfg.DefaultConcurrency, "account_cooldown_seconds": cfg.AccountCooldown,
		"credit_exhausted_cooldown_trae":  cfg.CreditExhaustedCooldownTrae,
		"credit_exhausted_cooldown_xhx":   cfg.CreditExhaustedCooldownXhx,
		"credit_exhausted_cooldown_buddy": cfg.CreditExhaustedCooldownBuddy,
		"account_failover_limit":          a.effectiveFailoverLimit(), "min_account_credits": cfg.MinAccountCredits,
		"prefer_expiring_credits": cfg.PreferExpiringCredits, "refresh_device_info": true,
		"session_credit_share": round1(cfg.AccountRotationCreditShare * 100),
		"native_interval":      cfg.NativeInterval, "native_retries": cfg.NativeRetries,
		"first_token_timeout": cfg.FirstTokenTimeout, "billing_window_seconds": cfg.BillingWindowSeconds,
		"billing_scan_seconds": cfg.BillingScanSeconds, "session_sticky_ttl": cfg.ConversationAffinityTTL,
		"conversation_affinity_ttl":     cfg.ConversationAffinityTTL,
		"native_history_ttl":            cfg.NativeHistoryTTL,
		"account_rotation_idle_seconds": cfg.AccountRotationIdleSeconds,
		"stream_heartbeat":              cfg.StreamHeartbeat, "stream_heartbeat_failover": cfg.StreamHeartbeatFailover,
		"stream_smooth":         cfg.StreamSmooth,
		"token_refresh_enabled": cfg.TokenRefreshEnabled, "token_refresh_margin": cfg.RefreshWindow,
		"telemetry_retention_days": 30, "refresh_interval": cfg.RefreshInterval,
		"reasoning_as_content": cfg.ReasoningAsContent, "reasoning_mapping": cfg.ReasoningMapping,
		"strict_tool_args": true,
		"models_list_ide":  cfg.ModelsListIDE, "models_list_solo": cfg.ModelsListSolo, "models_list_agent": cfg.ModelsListAgent, "models_merge_channels": cfg.ModelsMergeChannels,
		"prewarm_catalogs":  cfg.PrewarmCatalogs,
		"max_request_bytes": cfg.MaxRequestBytes, "tool_result_max_chars": cfg.ToolResultMaxChars,
		"history_max_chars": cfg.HistoryMaxChars, "history_max_messages": cfg.HistoryMaxMessages,
		"model_gateway": cfg.ModelGateway, "auth_host": cfg.TraeAuthHost, "client_id": cfg.TraeClientID,
		"allow_local_import": cfg.AllowLocalImport, "checkin_auto": cfg.CheckinAuto,
		"checkin_auto_time": cfg.CheckinAutoTime, "checkin_ungrouped": cfg.CheckinUngrouped,
		"account_stagger_seconds": cfg.AccountStaggerSeconds, "account_jitter_seconds": cfg.AccountJitterSeconds,
		"schedule_jitter_minutes":    cfg.ScheduleJitterMinutes,
		"token_refresh_margin_hours": cfg.TokenRefreshMarginHours, "keepalive_time": cfg.KeepaliveTime,
		"credit_refresh_times": cfg.CreditRefreshTimes, "catalog_refresh_time": cfg.CatalogRefreshTime,
		"cached_infer_precision":   cfg.CachedInferPrecision,
		"cached_infer_min_credits": cfg.CachedInferMinCredits,
		"version":                  a.version(),
	}
}

func (a *Admin) version() string {
	if a.info != nil && a.info.Version != "" {
		return a.info.Version
	}
	return coreruntime.Version
}

func (a *Admin) settingsResponse(r *http.Request) map[string]any {
	cfg := a.cfg
	if cfg == nil {
		cfg = &config.Config{}
	}
	maxSchema := int64(48000)
	if raw := strings.TrimSpace(os.Getenv("TRAE_MOUTH_MAX_TOOL_SCHEMA_CHARS")); raw != "" {
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
			maxSchema = n
		}
	}
	nativeMaster := masked(cfg.NativeMasterKey)
	if nativeMaster == "" && strings.TrimSpace(os.Getenv("TRAE_MOUTH_NATIVE_MASTER_KEY")) != "" {
		nativeMaster = "***"
	}
	bridgeTransport := strings.TrimSpace(os.Getenv("TRAE_BRIDGE_TRANSPORT"))
	if bridgeTransport == "" {
		bridgeTransport = "http"
		for _, name := range []string{"TRAE_FRONTIER", "TRAE_NATIVE_FRONTIER"} {
			switch strings.ToLower(strings.TrimSpace(os.Getenv(name))) {
			case "1", "true", "yes", "on":
				bridgeTransport = "aha"
			}
		}
	}
	v5ZstdThreshold := 1024
	if raw := strings.TrimSpace(os.Getenv("TRAE_V5_ZSTD_THRESHOLD")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 0 {
			v5ZstdThreshold = n
		}
	}
	diagnostics := map[string]any{
		"cloud_user_agent":       config.TraeCloudUserAgent(),
		"authorized_services":    config.TraeAuthorizedServices(),
		"exec_review_capability": config.TraeExecReviewCapability(),
		"legacy_token_headers":   config.TraeLegacyTokenHeadersEnabled(),
		"activity_rust_timeout":  config.TraeActivityRustTimeout(),
		"bridge_transport":       bridgeTransport,
		"v5_zstd_threshold":      v5ZstdThreshold,
	}
	payload := map[string]any{
		"upstream_mode": "ide", "upstream_base_url": cfg.ModelGateway,
		"model_gateway": cfg.ModelGateway, "auth_host": cfg.TraeAuthHost,
		"refresh_window": cfg.RefreshWindow, "refresh_interval": cfg.RefreshInterval,
		"default_concurrency": cfg.DefaultConcurrency, "account_cooldown": cfg.AccountCooldown,
		"credit_exhausted_cooldown_trae":  cfg.CreditExhaustedCooldownTrae,
		"credit_exhausted_cooldown_xhx":   cfg.CreditExhaustedCooldownXhx,
		"credit_exhausted_cooldown_buddy": cfg.CreditExhaustedCooldownBuddy,
		"account_failover_limit":          a.effectiveFailoverLimit(), "min_account_credits": cfg.MinAccountCredits,
		"prefer_expiring_credits": cfg.PreferExpiringCredits, "refresh_device_info": true,
		"token_refresh_enabled": cfg.TokenRefreshEnabled,
		"session_credit_share":  round1(cfg.AccountRotationCreditShare * 100),
		"native_interval":       cfg.NativeInterval, "native_retries": cfg.NativeRetries,
		"first_token_timeout": cfg.FirstTokenTimeout, "billing_window_seconds": cfg.BillingWindowSeconds,
		"billing_scan_seconds": cfg.BillingScanSeconds, "model_catalog_ttl": cfg.ModelCatalogTTL,
		"reasoning_as_content": cfg.ReasoningAsContent, "reasoning_mapping": cfg.ReasoningMapping,
		"strict_tool_args": true,
		"native_tools":     true, "native_v5": cfg.NativeV5, "native_continuation": cfg.NativeContinuation,
		"native_multi_model_continuation": cfg.NativeMultiModelContinuation,
		"native_summary_parallel":         cfg.NativeSummaryParallel,
		"native_summary_parallel_workers": cfg.NativeSummaryParallelWorkers,
		"native_available_tools":          cfg.NativeAvailableTools,
		"auto_update_scope":               cfg.AutoUpdateScope, "prewarm_catalogs": cfg.PrewarmCatalogs,
		"max_request_bytes":     cfg.MaxRequestBytes,
		"tool_result_max_chars": cfg.ToolResultMaxChars, "history_max_chars": cfg.HistoryMaxChars,
		"history_max_messages": cfg.HistoryMaxMessages,
		"models_list_ide":      cfg.ModelsListIDE,
		"models_list_solo":     cfg.ModelsListSolo, "models_list_agent": cfg.ModelsListAgent, "models_merge_channels": cfg.ModelsMergeChannels, "ide_version": cfg.IDEVersion,
		"ide_version_code": cfg.IDEVersionCode, "allow_local_import": cfg.AllowLocalImport, "client_id": cfg.TraeClientID,
		"checkin_auto": cfg.CheckinAuto, "checkin_auto_time": cfg.CheckinAutoTime,
		"checkin_ungrouped": cfg.CheckinUngrouped, "account_stagger_seconds": cfg.AccountStaggerSeconds,
		"account_jitter_seconds":     cfg.AccountJitterSeconds,
		"schedule_jitter_minutes":    cfg.ScheduleJitterMinutes,
		"token_refresh_margin_hours": cfg.TokenRefreshMarginHours, "keepalive_time": cfg.KeepaliveTime,
		"credit_refresh_times": cfg.CreditRefreshTimes, "catalog_refresh_time": cfg.CatalogRefreshTime,
		"cached_infer_precision":   cfg.CachedInferPrecision,
		"cached_infer_min_credits": cfg.CachedInferMinCredits,
		"host":                     cfg.Host, "port": cfg.Port, "workers": cfg.Workers, "session_ttl": cfg.SessionTTL,
		"import_code_ttl": cfg.ImportCodeTTL, "stream_heartbeat": cfg.StreamHeartbeat,
		"stream_heartbeat_failover":     cfg.StreamHeartbeatFailover,
		"stream_smooth":                 cfg.StreamSmooth,
		"conversation_affinity_ttl":     cfg.ConversationAffinityTTL,
		"native_history_ttl":            cfg.NativeHistoryTTL,
		"account_rotation_idle_seconds": cfg.AccountRotationIdleSeconds,
		"account_rotation_credit_share": cfg.AccountRotationCreditShare,
		"trae_web_origin":               cfg.TraeWebOrigin,
		"usage_api_host":                cfg.UsageAPIHost, "login_app_version": cfg.LoginAppVersion,
		"completion_version_code": cfg.CompletionVersionCode,
		"native_app_version":      cfg.NativeAppVersion, "public_base_url": cfg.PublicBaseURL,
		"cookie_secure": cfg.CookieSecure, "trust_proxy": cfg.TrustProxy,
		"disable_self_update": cfg.DisableSelfUpdate, "log_level": cfg.LogLevel,
		"admin_username": cfg.AdminUsername, "admin_password": masked(cfg.AdminPassword),
		"api_key": masked(cfg.APIKey), "master_key": "***", "native_master_key": nativeMaster,
		"update_repo": update.Repo(), "max_tool_schema_chars": maxSchema,
		"data_dir": cfg.DataDir, "db_path": cfg.DBPath, "version": a.version(),
	}
	for k, v := range diagnostics {
		payload[k] = v
	}
	resp := map[string]any{
		"ok": true, "version": a.version(), "relay": a.relayBase(r),
		"auth_host": cfg.TraeAuthHost, "model_gateway": cfg.ModelGateway,
		"refresh_window":   cfg.RefreshWindow,
		"refresh_interval": cfg.RefreshInterval, "default_concurrency": cfg.DefaultConcurrency,
		"allow_local_import": cfg.AllowLocalImport, "client_id": cfg.TraeClientID,
		"settings": payload, "raw": payload,
	}
	for k, v := range diagnostics {
		resp[k] = v
	}
	return resp
}

func (a *Admin) handleSettings(w http.ResponseWriter, r *http.Request, userID string) {
	switch r.Method {
	case http.MethodGet:
		adminapi.WriteJSON(w, http.StatusOK, a.settingsResponse(r))
	case http.MethodPatch:
		a.patchSettings(w, r, userID)
	default:
		writeAdminError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (a *Admin) patchSettings(w http.ResponseWriter, r *http.Request, userID string) {
	var body struct {
		Values map[string]any `json:"values"`
	}
	if err := decodeJSON(r, &body); err != nil {
		writeAdminError(w, http.StatusBadRequest, "请求体不是合法 JSON")
		return
	}
	values := body.Values
	if values == nil {
		values = map[string]any{}
	}
	unknown := []string{}
	for key := range values {
		if !settingsAllowed[key] {
			unknown = append(unknown, key)
		}
	}
	if len(unknown) > 0 {
		sort.Strings(unknown)
		writeAdminError(w, http.StatusBadRequest, "settings_not_writable: "+unknown[0])
		return
	}
	for key, value := range values {
		if settingsIntKeys[key] {
			n, ok := toIntValue(value)
			if !ok {
				writeAdminError(w, http.StatusBadRequest, key+" 需要数值")
				return
			}
			values[key] = n
		} else if settingsFloatKeys[key] {
			f, ok := toFloatValue(value)
			if !ok {
				writeAdminError(w, http.StatusBadRequest, key+" 需要数值")
				return
			}
			values[key] = f
		}
	}
	for key, value := range values {
		if err := validateSettingRange(key, value); err != nil {
			writeAdminError(w, http.StatusBadRequest, err.Error())
			return
		}
	}
	for key, value := range values {
		switch key {
		case "checkin_auto_time":
			slots, ok := checkinslot.NormalizeTimes(asString(value))
			if !ok {
				writeAdminError(w, http.StatusBadRequest, "签到时间段需写成 HH:MM，最多两个，用逗号隔开，例如 09:00,21:00")
				return
			}
			values[key] = strings.Join(slots, ",")
		case "keepalive_time", "catalog_refresh_time":
			if value == nil || asString(value) == "" {
				values[key] = ""
			} else {
				text := normalizeTimeValue(asString(value))
				if text == "" {
					writeAdminError(w, http.StatusBadRequest, "时刻需写成 HH:MM，留空表示关闭")
					return
				}
				values[key] = text
			}
		case "credit_refresh_times":
			slots := normalizeTimesValue(asString(value))
			if value != nil && asString(value) != "" && len(slots) == 0 {
				writeAdminError(w, http.StatusBadRequest, "积分刷新时刻需写成 HH:MM，多个用逗号隔开")
				return
			}
			values[key] = strings.Join(slots, ",")
		case "cached_infer_precision":
			mode := strings.ToLower(strings.TrimSpace(asString(value)))
			if mode == "" {
				mode = "high"
			}
			if mode != "off" && mode != "standard" && mode != "high" {
				writeAdminError(w, http.StatusBadRequest, "反推精度只能是 off / standard / high")
				return
			}
			values[key] = mode
		}
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	changed := []string{}
	for _, key := range keys {
		normalized, err := a.applySettingValue(key, values[key], true)
		if err != nil {
			writeAdminError(w, http.StatusBadRequest, err.Error())
			return
		}
		values[key] = normalized
		changed = append(changed, key)
	}
	if len(changed) > 0 {
		a.notifyProvidersConfig()
	}
	if a.db != nil {
		for _, key := range changed {
			target := key
			if mapped, ok := settingsPersistMap[key]; ok {
				target = mapped
			}
			if settingsPersistKeys[target] {
				raw, err := json.Marshal(values[key])
				if err == nil {
					_ = a.db.SetSetting(r.Context(), "config:"+target, string(raw))
				}
			}
		}
		if len(changed) > 0 {
			rev := randomID()
			_ = a.db.SetSetting(r.Context(), "config:__revision", rev)
			a.settingsMu.Lock()
			a.settingsRevision = rev
			a.settingsMu.Unlock()
			a.audit(userID, "settings_update", strings.Join(changed, ","))
		}
	}
	adminapi.WriteJSON(w, http.StatusOK, map[string]any{
		"ok": true, "success": true, "changed": changed, "persisted": true,
		"settings": a.settingsPayload(),
	})
}

// effectiveFailoverLimit 返回生效的最多换号次数：未显式配置（-1）时取账号池账号数 - 1。
func (a *Admin) effectiveFailoverLimit() int {
	limit := 0
	if a != nil && a.cfg != nil {
		limit = a.cfg.AccountFailoverLimit
	}
	if limit >= 0 {
		return limit
	}
	if a == nil {
		return 0
	}
	return max(a.db.AccountPoolSize(context.Background())-1, 0)
}

func (a *Admin) applySettingValue(key string, value any, sideEffects bool) (any, error) {
	cfg := a.cfg
	if cfg == nil {
		return value, nil
	}
	intOf := func() (int, error) {
		n, ok := toIntValue(value)
		if !ok {
			return 0, fmt.Errorf("%s 需要数值", key)
		}
		return n, nil
	}
	floatOf := func() (float64, error) {
		f, ok := toFloatValue(value)
		if !ok {
			return 0, fmt.Errorf("%s 需要数值", key)
		}
		return f, nil
	}
	clampInt := func(v, lo, hi int) int {
		if v < lo {
			return lo
		}
		if hi >= 0 && v > hi {
			return hi
		}
		return v
	}
	clampFloat := func(v, lo, hi float64) float64 {
		if v < lo {
			return lo
		}
		if hi >= 0 && v > hi {
			return hi
		}
		return v
	}
	switch key {
	case "default_concurrency", "account_max_concurrency":
		n, err := intOf()
		if err != nil {
			return value, err
		}
		n = clampInt(n, 1, -1)
		cfg.DefaultConcurrency = n
		if sideEffects && a.db != nil && a.db.Write() != nil {
			_, _ = a.db.Write().ExecContext(context.Background(), "UPDATE accounts SET concurrency_limit = ?, updated_at = ?", n, time.Now().Unix())
		}
		return n, nil
	case "account_cooldown", "account_cooldown_seconds":
		n, err := intOf()
		if err != nil {
			return value, err
		}
		n = clampInt(n, 30, -1)
		cfg.AccountCooldown = n
		return n, nil
	case "credit_exhausted_cooldown_trae":
		n, err := intOf()
		if err != nil {
			return value, err
		}
		n = clampInt(n, 60, 30*config.SecondsPerDay)
		cfg.CreditExhaustedCooldownTrae = n
		return n, nil
	case "credit_exhausted_cooldown_xhx":
		n, err := intOf()
		if err != nil {
			return value, err
		}
		n = clampInt(n, 60, 30*config.SecondsPerDay)
		cfg.CreditExhaustedCooldownXhx = n
		return n, nil
	case "credit_exhausted_cooldown_buddy":
		n, err := intOf()
		if err != nil {
			return value, err
		}
		n = clampInt(n, 60, 30*config.SecondsPerDay)
		cfg.CreditExhaustedCooldownBuddy = n
		return n, nil
	case "account_failover_limit":
		n, err := intOf()
		if err != nil {
			return value, err
		}
		maxFailover := max(a.db.AccountPoolSize(context.Background())-1, 0)
		n = clampInt(n, 0, maxFailover)
		cfg.AccountFailoverLimit = n
		return n, nil
	case "min_account_credits":
		f, err := floatOf()
		if err != nil {
			return value, err
		}
		f = clampFloat(f, 0, 1e9)
		cfg.MinAccountCredits = f
		return f, nil
	case "prefer_expiring_credits":
		cfg.PreferExpiringCredits = asBool(value)
		return cfg.PreferExpiringCredits, nil
	case "token_refresh_enabled":
		cfg.TokenRefreshEnabled = asBool(value)
		return cfg.TokenRefreshEnabled, nil
	case "session_credit_share":
		f, err := floatOf()
		if err != nil {
			return value, err
		}
		percent := clampFloat(f, 0, 100)
		share := round4(percent / 100.0)
		cfg.AccountRotationCreditShare = share
		return share, nil
	case "account_rotation_credit_share":
		f, err := floatOf()
		if err != nil {
			return value, err
		}
		cfg.AccountRotationCreditShare = round4(clampFloat(f, 0, 1))
		return cfg.AccountRotationCreditShare, nil
	case "native_interval":
		f, err := floatOf()
		if err != nil {
			return value, err
		}
		cfg.NativeInterval = clampFloat(f, 0, 120)
		return cfg.NativeInterval, nil
	case "native_retries":
		n, err := intOf()
		if err != nil {
			return value, err
		}
		cfg.NativeRetries = clampInt(n, 0, 10)
		return cfg.NativeRetries, nil
	case "first_token_timeout":
		n, err := intOf()
		if err != nil {
			return value, err
		}
		cfg.FirstTokenTimeout = clampInt(n, 10, 600)
		return cfg.FirstTokenTimeout, nil
	case "billing_window_seconds":
		n, err := intOf()
		if err != nil {
			return value, err
		}
		cfg.BillingWindowSeconds = clampInt(n, 30, 900)
		return cfg.BillingWindowSeconds, nil
	case "billing_scan_seconds":
		n, err := intOf()
		if err != nil {
			return value, err
		}
		cfg.BillingScanSeconds = clampInt(n, 1, 600)
		return cfg.BillingScanSeconds, nil
	case "model_catalog_ttl":
		n, err := intOf()
		if err != nil {
			return value, err
		}
		cfg.ModelCatalogTTL = clampInt(n, 10, -1)
		return cfg.ModelCatalogTTL, nil
	case "refresh_interval":
		n, err := intOf()
		if err != nil {
			return value, err
		}
		cfg.RefreshInterval = clampInt(n, 30, -1)
		return cfg.RefreshInterval, nil
	case "max_request_bytes":
		n, err := intOf()
		if err != nil {
			return value, err
		}
		cfg.MaxRequestBytes = int64(clampInt(n, 1024, -1))
		return cfg.MaxRequestBytes, nil
	case "tool_result_max_chars":
		n, err := intOf()
		if err != nil {
			return value, err
		}
		cfg.ToolResultMaxChars = clampInt(n, 1000, 1000000)
		return cfg.ToolResultMaxChars, nil
	case "history_max_chars":
		n, err := intOf()
		if err != nil {
			return value, err
		}
		n = clampInt(n, 0, -1)
		if n != 0 {
			n = clampInt(n, 10000, 10000000)
		}
		cfg.HistoryMaxChars = n
		return n, nil
	case "history_max_messages":
		n, err := intOf()
		if err != nil {
			return value, err
		}
		cfg.HistoryMaxMessages = clampInt(n, 0, 1000)
		return cfg.HistoryMaxMessages, nil
	case "account_rotation_idle_seconds":
		// Buddy / Xhx 始终按空闲换号；Trae 仅在「服务端续聊」关闭时读取此值（旧规则）。
		n, err := intOf()
		if err != nil {
			return value, err
		}
		cfg.AccountRotationIdleSeconds = clampInt(n, 0, 30*config.SecondsPerDay)
		return cfg.AccountRotationIdleSeconds, nil
	case "conversation_affinity_ttl":
		n, err := intOf()
		if err != nil {
			return value, err
		}
		cfg.ConversationAffinityTTL = clampInt(n, 0, 30*config.SecondsPerDay)
		return cfg.ConversationAffinityTTL, nil
	case "native_history_ttl":
		// 「服务端续聊」开启时路由粘性 TTL 取此值；关闭时仅作为原生会话历史保留时长。
		n, err := intOf()
		if err != nil {
			return value, err
		}
		cfg.NativeHistoryTTL = clampInt(n, 3600, 30*config.SecondsPerDay)
		return cfg.NativeHistoryTTL, nil
	case "stream_heartbeat":
		n, err := intOf()
		if err != nil {
			return value, err
		}
		cfg.StreamHeartbeat = clampInt(n, 0, 3600)
		return cfg.StreamHeartbeat, nil
	case "stream_heartbeat_failover":
		cfg.StreamHeartbeatFailover = asBool(value)
		return cfg.StreamHeartbeatFailover, nil
	case "stream_smooth":
		cfg.StreamSmooth = asBool(value)
		return cfg.StreamSmooth, nil
	case "native_v5":
		cfg.NativeV5 = asBool(value)
		return cfg.NativeV5, nil
	case "native_continuation":
		cfg.NativeContinuation = asBool(value)
		return cfg.NativeContinuation, nil
	case "native_multi_model_continuation":
		cfg.NativeMultiModelContinuation = asBool(value)
		return cfg.NativeMultiModelContinuation, nil
	case "native_summary_parallel":
		cfg.NativeSummaryParallel = asBool(value)
		return cfg.NativeSummaryParallel, nil
	case "native_summary_parallel_workers":
		n, err := intOf()
		if err != nil {
			return value, err
		}
		cfg.NativeSummaryParallelWorkers = clampInt(n, 2, 10)
		return cfg.NativeSummaryParallelWorkers, nil
	case "reasoning_as_content":
		cfg.ReasoningAsContent = asBool(value)
		return cfg.ReasoningAsContent, nil
	case "reasoning_mapping":
		cfg.ReasoningMapping = asBool(value)
		return cfg.ReasoningMapping, nil
	case "models_list_ide":
		cfg.ModelsListIDE = asBool(value)
		return cfg.ModelsListIDE, nil
	case "models_list_solo":
		cfg.ModelsListSolo = asBool(value)
		return cfg.ModelsListSolo, nil
	case "models_list_agent":
		cfg.ModelsListAgent = asBool(value)
		return cfg.ModelsListAgent, nil
	case "models_merge_channels":
		cfg.ModelsMergeChannels = asBool(value)
		return cfg.ModelsMergeChannels, nil
	case "prewarm_catalogs":
		cfg.PrewarmCatalogs = asBool(value)
		return cfg.PrewarmCatalogs, nil
	case "native_available_tools":
		var raw string
		switch v := value.(type) {
		case nil:
			raw = ""
		case string:
			raw = v
		case []string:
			raw = strings.Join(v, ",")
		case []any:
			parts := make([]string, 0, len(v))
			for _, item := range v {
				s, ok := item.(string)
				if !ok {
					return value, errors.New("native_available_tools 数组元素需为字符串")
				}
				parts = append(parts, s)
			}
			raw = strings.Join(parts, ",")
		default:
			return value, errors.New("native_available_tools 需为字符串或字符串数组")
		}
		cfg.NativeAvailableTools = config.FormatToolNameList(config.ParseToolNameList(raw))
		return cfg.NativeAvailableTools, nil
	case "model_gateway":
		cfg.ModelGateway = strings.TrimRight(asString(value), "/")
		return cfg.ModelGateway, nil
	case "auth_host":
		text := strings.TrimRight(strings.TrimSpace(asString(value)), "/")
		if text != "" && !strings.HasPrefix(text, "http://") && !strings.HasPrefix(text, "https://") {
			return value, errors.New("认证服务地址需以 http:// 或 https:// 开头")
		}
		cfg.TraeAuthHost = text
		return cfg.TraeAuthHost, nil
	case "checkin_auto":
		cfg.CheckinAuto = asBool(value)
		return cfg.CheckinAuto, nil
	case "checkin_auto_time":
		cfg.CheckinAutoTime = strings.Join(checkinslot.ParseTimes(asString(value)), ",")
		return cfg.CheckinAutoTime, nil
	case "checkin_ungrouped":
		cfg.CheckinUngrouped = asBool(value)
		return cfg.CheckinUngrouped, nil
	case "auto_update":
		if cfg.InstallerManaged {
			cfg.AutoUpdate = false
			return false, nil
		}
		cfg.AutoUpdate = asBool(value)
		return cfg.AutoUpdate, nil
	case "auto_update_scope":
		text := strings.ToLower(strings.TrimSpace(asString(value)))
		if text != update.UpdateScopePatch && text != update.UpdateScopeMinor {
			return value, errors.New("自动更新的范围只能是 patch 或 minor")
		}
		cfg.AutoUpdateScope = text
		return text, nil
	case "account_stagger_seconds", "account_jitter_seconds":
		n, err := intOf()
		if err != nil {
			return value, err
		}
		upper := 3600
		if key == "account_stagger_seconds" {
			upper = 600
		}
		n = clampInt(n, 0, upper)
		if key == "account_stagger_seconds" {
			cfg.AccountStaggerSeconds = n
		} else {
			cfg.AccountJitterSeconds = n
		}
		return n, nil
	case "schedule_jitter_minutes":
		n, err := intOf()
		if err != nil {
			return value, err
		}
		cfg.ScheduleJitterMinutes = clampInt(n, 0, 180)
		return cfg.ScheduleJitterMinutes, nil
	case "token_refresh_margin_hours":
		hours, err := intOf()
		if err != nil {
			return value, err
		}
		if hours < 1 || hours > 336 {
			return value, errors.New("令牌刷新提前量需在 1 到 336 小时之间")
		}
		cfg.TokenRefreshMarginHours = hours
		cfg.RefreshWindow = hours * 3600
		return hours, nil
	case "keepalive_time":
		text := ""
		if value != nil && asString(value) != "" {
			text = normalizeTimeValue(asString(value))
			if text == "" {
				return value, errors.New("时刻需写成 HH:MM，留空表示关闭")
			}
		}
		cfg.KeepaliveTime = text
		return text, nil
	case "credit_refresh_times":
		slots := normalizeTimesValue(asString(value))
		if value != nil && asString(value) != "" && len(slots) == 0 {
			return value, errors.New("积分刷新时刻需写成 HH:MM，多个用逗号隔开")
		}
		cfg.CreditRefreshTimes = strings.Join(slots, ",")
		return cfg.CreditRefreshTimes, nil
	case "catalog_refresh_time":
		text := ""
		if value != nil && asString(value) != "" {
			text = normalizeTimeValue(asString(value))
			if text == "" {
				return value, errors.New("时刻需写成 HH:MM，留空表示关闭")
			}
		}
		cfg.CatalogRefreshTime = text
		return text, nil
	case "cached_infer_precision":
		mode := strings.ToLower(strings.TrimSpace(asString(value)))
		if mode == "" {
			mode = "high"
		}
		if mode != "off" && mode != "standard" && mode != "high" {
			return value, errors.New("反推精度只能是 off / standard / high")
		}
		cfg.CachedInferPrecision = mode
		return mode, nil
	case "cached_infer_min_credits":
		n, err := floatOf()
		if err != nil {
			return value, err
		}
		cfg.CachedInferMinCredits = clampFloat(n, 0, -1)
		return cfg.CachedInferMinCredits, nil
	case "ide_version":
		text := strings.TrimSpace(asString(value))
		if text != "" && !versionRe.MatchString(text) {
			return value, errors.New("版本号需写成 3.4.42 这种格式")
		}
		cfg.IDEVersion = text
		return text, nil
	case "login_app_version", "native_app_version":
		text := strings.TrimSpace(asString(value))
		if text != "" && !versionRe.MatchString(text) {
			return value, errors.New(key + " 版本号需写成 3.4.46 这种格式")
		}
		if key == "login_app_version" {
			cfg.LoginAppVersion = text
		} else {
			cfg.NativeAppVersion = text
		}
		return text, nil
	case "completion_version_code":
		text := strings.TrimSpace(asString(value))
		for _, ch := range text {
			if ch < '0' || ch > '9' {
				return value, errors.New("completion_version_code 版本码只能填数字；留空回退默认版本码")
			}
		}
		cfg.CompletionVersionCode = text
		return text, nil
	case "native_master_key":
		text := strings.TrimSpace(asString(value))
		if text != "" && !config.ValidNativeMasterKey(text) {
			return value, errors.New("native_master_key 需为 64 位 hex 或 32 字节 base64 密钥")
		}
		cfg.NativeMasterKey = text
		return cfg.NativeMasterKey, nil
	case "ide_version_code":
		text := strings.TrimSpace(asString(value))
		if text != "" {
			for _, ch := range text {
				if ch < '0' || ch > '9' {
					return value, errors.New("版本码只能填数字；留空表示不发版本码头（IDE/SOLO/AGENT 共用）")
				}
			}
		}
		cfg.IDEVersionCode = text
		if sideEffects {
			if a.db != nil && a.db.Write() != nil {
				_, _ = a.db.Write().ExecContext(context.Background(), "DELETE FROM model_catalog_snapshot")
			}
			if a.trae != nil {
				a.trae.StartMaintenance(context.Background(), "catalogs", false, nil)
			}
		}
		return text, nil
	default:
		return value, nil
	}
}

// ApplyPersistedSettings 在构造 provider 之前把数据库里的持久化设置应用到 cfg。
// 参考 main.py 启动顺序：先 _apply_persisted_settings，再创建 provider/账号存储。
func ApplyPersistedSettings(ctx context.Context, cfg *config.Config, db *store.DB) {
	if cfg == nil || db == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	a := &Admin{cfg: cfg, db: db}
	a.applyPersistedSettings(ctx)
}

// configApplier 是 provider 可选能力：配置热更新（不强制依赖具体后端）。
type configApplier interface {
	ApplyConfig(cfg *config.Config)
}

// notifyProvidersConfig 在设置变更后通知实现了 ApplyConfig 的 provider。
func (a *Admin) notifyProvidersConfig() {
	if a == nil || a.reg == nil || a.cfg == nil {
		return
	}
	for _, p := range a.reg.List() {
		if applier, ok := p.(configApplier); ok {
			applier.ApplyConfig(a.cfg)
		}
	}
}

func (a *Admin) applyPersistedSettings(ctx context.Context) {
	if a.cfg == nil || a.db == nil || a.db.Read() == nil {
		return
	}
	for _, key := range persistedSettingKeys {
		raw, ok, err := a.db.GetSetting(ctx, "config:"+key)
		if err != nil || !ok || strings.TrimSpace(raw) == "" {
			continue
		}
		var value any
		if json.Unmarshal([]byte(raw), &value) != nil {
			continue
		}
		_, _ = a.applySettingValue(key, value, false)
	}
	if a.cfg.HistoryMaxChars == 1200000 {
		a.cfg.HistoryMaxChars = 0
		_ = a.db.SetSetting(ctx, "config:history_max_chars", "0")
	}
	_, marginSaved, _ := a.db.GetSetting(ctx, "config:token_refresh_margin_hours")
	if marginSaved || os.Getenv("TRAE_MOUTH_REFRESH_WINDOW") == "" {
		hours := a.cfg.TokenRefreshMarginHours
		if hours <= 0 {
			hours = 24
		}
		if hours > 24*14 {
			hours = 24 * 14
		}
		if hours < 1 {
			hours = 1
		}
		a.cfg.RefreshWindow = hours * 3600
	}
}

// --- 通用转换/时间 ---

func toIntValue(value any) (int, bool) {
	switch v := value.(type) {
	case int:
		return v, true
	case int64:
		return int(v), true
	case float64:
		return int(v), true
	case json.Number:
		if n, err := v.Int64(); err == nil {
			return int(n), true
		}
		if f, err := v.Float64(); err == nil {
			return int(f), true
		}
		return 0, false
	case bool:
		if v {
			return 1, true
		}
		return 0, true
	case string:
		n, err := strconv.Atoi(strings.TrimSpace(v))
		return n, err == nil
	default:
		return 0, false
	}
}

func toFloatValue(value any) (float64, bool) {
	switch v := value.(type) {
	case int:
		return float64(v), true
	case int64:
		return float64(v), true
	case float64:
		return v, true
	case json.Number:
		f, err := v.Float64()
		return f, err == nil
	case bool:
		if v {
			return 1, true
		}
		return 0, true
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
		return f, err == nil
	default:
		return 0, false
	}
}

func normalizeTimeValue(value string) string {
	text := strings.TrimSpace(value)
	if timeHHMMRe.MatchString(text) {
		return text
	}
	return ""
}

func normalizeTimesValue(value string) []string {
	replacer := strings.NewReplacer(";", ",", "，", ",")
	text := replacer.Replace(value)
	slots := []string{}
	for _, part := range strings.Split(text, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		normalized := normalizeTimeValue(part)
		if normalized == "" {
			return []string{}
		}
		found := false
		for _, s := range slots {
			if s == normalized {
				found = true
				break
			}
		}
		if !found {
			slots = append(slots, normalized)
		}
	}
	sort.Strings(slots)
	if len(slots) > 12 {
		slots = slots[:12]
	}
	return slots
}

func parseRangeDays(value string, def int) int {
	raw := strings.ToLower(strings.TrimSpace(value))
	raw = strings.TrimSuffix(raw, "d")
	n, err := strconv.Atoi(raw)
	if err != nil {
		return def
	}
	if n < 1 {
		return 1
	}
	if n > 90 {
		return 90
	}
	return n
}

func calendarRange(value string) (time.Time, time.Time) {
	now := time.Now()
	today := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	raw := strings.ToLower(strings.TrimSpace(value))
	if raw == "" {
		raw = "week"
	}
	switch raw {
	case "today", "1d":
		return today, today
	case "month", "30d":
		start := time.Date(today.Year(), today.Month(), 1, 0, 0, 0, 0, today.Location())
		end := start.AddDate(0, 1, -1)
		return start, end
	case "week", "7d":
		weekday := int(today.Weekday())
		if weekday == 0 {
			weekday = 7
		}
		start := today.AddDate(0, 0, -(weekday - 1))
		return start, start.AddDate(0, 0, 6)
	}
	days := parseRangeDays(raw, 7)
	return today.AddDate(0, 0, -(days - 1)), today
}

func (a *Admin) relayBase(r *http.Request) string {
	cfg := a.cfg
	if cfg != nil && strings.TrimSpace(cfg.PublicBaseURL) != "" {
		return strings.TrimRight(strings.TrimSpace(cfg.PublicBaseURL), "/")
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	host := r.Host
	if cfg != nil && cfg.TrustProxy {
		if proto := strings.ToLower(strings.TrimSpace(strings.Split(r.Header.Get("X-Forwarded-Proto"), ",")[0])); proto == "http" || proto == "https" {
			scheme = proto
		}
		if fhost := strings.TrimSpace(strings.Split(r.Header.Get("X-Forwarded-Host"), ",")[0]); fhost != "" {
			host = fhost
		}
	}
	if host != "" && !relayHostRe.MatchString(host) {
		// Host 校验失败绝不回退到未校验的 r.Host，避免拼接进 .bat 命令时被注入。
		host = ""
	}
	if strings.HasPrefix(host, "0.0.0.0") {
		host = "127.0.0.1" + strings.TrimPrefix(host, "0.0.0.0")
	} else if host == "[::]" || host == "::" {
		host = "127.0.0.1"
	}
	if host == "" {
		return scheme + "://127.0.0.1"
	}
	return scheme + "://" + host
}
