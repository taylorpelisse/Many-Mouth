package admin

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/many-mouth/many-mouth/internal/backends/trae"
	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/backends/trae/maintenance"
	"github.com/many-mouth/many-mouth/internal/backends/trae/media"
	"github.com/many-mouth/many-mouth/internal/core/adminapi"
	"github.com/many-mouth/many-mouth/internal/core/checkinslot"
	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/credit"
	"github.com/many-mouth/many-mouth/internal/core/model"
	"github.com/many-mouth/many-mouth/internal/core/provider"
	reasoningmap "github.com/many-mouth/many-mouth/internal/core/reasoning"
	"github.com/many-mouth/many-mouth/internal/core/restart"
	"github.com/many-mouth/many-mouth/internal/core/update"
)

func (a *Admin) selfUpdateDisabled() bool {
	return a.cfg != nil && a.cfg.DisableSelfUpdate
}

// installerManaged 表示网关由 Windows 安装程序安装，更新走安装器。
func (a *Admin) installerManaged() bool {
	return a.cfg != nil && a.cfg.InstallerManaged
}

func (a *Admin) selfUpdateDisabledMessage() string {
	if a.installerManaged() {
		return "通过 Many Mouth 安装程序管理更新，请使用托盘菜单里的「检查更新」"
	}
	return "网页端自更新已关闭（TRAE_MOUTH_DISABLE_SELF_UPDATE）"
}

// --- 仪表盘指标 ---

func (a *Admin) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeAdminError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	rangeRaw := r.URL.Query().Get("range")
	if rangeRaw == "" {
		rangeRaw = "14d"
	}
	days := parseRangeDays(rangeRaw, 14)
	nowTime := time.Now()
	today := nowTime.Format("2006-01-02")
	labels := make([]string, 0, days)
	for i := days - 1; i >= 0; i-- {
		labels = append(labels, nowTime.AddDate(0, 0, -i).Format("2006-01-02"))
	}
	type dayStat struct {
		Requests, Errors, TotalTokens, PromptTokens, CompletionTokens, CachedTokens int64
		Credits                                                                     float64
		BilledCached, BilledPrompt, BilledCount                                     int64
		FirstTokenTotal, FirstTokenCount                                            int64
	}
	series := map[string]*dayStat{}
	for _, label := range labels {
		series[label] = &dayStat{}
	}
	var todayStat *dayStat
	scope := providerScope(r)
	if a.db != nil && a.db.Read() != nil {
		if rows, err := queryRowsMap(a.db.Read(),
			"SELECT day, requests, errors, total_tokens, prompt_tokens, completion_tokens, cached_tokens, credits, "+
				"billed_cached, billed_prompt, billed_count, first_token_total AS ft_total, first_token_count AS ft_count "+
				"FROM usage_daily WHERE day >= ? AND provider = ? ORDER BY day", labels[0], scope); err == nil {
			for _, row := range rows {
				item := series[asString(row["day"])]
				if item == nil {
					continue
				}
				item.Requests = asInt64(row["requests"])
				item.Errors = asInt64(row["errors"])
				item.TotalTokens = asInt64(row["total_tokens"])
				item.PromptTokens = asInt64(row["prompt_tokens"])
				item.CompletionTokens = asInt64(row["completion_tokens"])
				item.CachedTokens = asInt64(row["cached_tokens"])
				item.Credits = round4(asFloat(row["credits"]))
				item.BilledCached = asInt64(row["billed_cached"])
				item.BilledPrompt = asInt64(row["billed_prompt"])
				item.BilledCount = asInt64(row["billed_count"])
				item.FirstTokenTotal = asInt64(row["ft_total"])
				item.FirstTokenCount = asInt64(row["ft_count"])
			}
		}
		if row, err := queryRowMap(a.db.Read(),
			"SELECT requests, errors, total_tokens, cached_tokens, credits, billed_cached, billed_prompt, billed_count "+
				"FROM usage_daily WHERE day = ? AND provider = ?", today, scope); err == nil {
			todayStat = &dayStat{
				Requests: asInt64(row["requests"]), Errors: asInt64(row["errors"]),
				TotalTokens: asInt64(row["total_tokens"]), CachedTokens: asInt64(row["cached_tokens"]),
				Credits: round4(asFloat(row["credits"])),
			}
		}
	}
	// 今日已用与账号页/池子「今日消耗」统一按 usage_events 当日逐请求汇总，
	// 避免清空日志后 usage_daily 与事件明细口径不一致。
	todayCredits := 0.0
	for _, v := range a.todayUsageCreditsByAccount(r.Context(), nowTime, scope) {
		todayCredits += v
	}
	todayCredits = round4(todayCredits)
	if todayStat != nil {
		todayStat.Credits = todayCredits
	}
	if todayStat == nil {
		todayStat = &dayStat{}
	}
	trend := make([]map[string]any, 0, len(labels))
	var totalRequests, totalErrors, totalTokens, promptTokens, completionTokens, cachedTokens int64
	var billedPrompt, billedCached, billedCount, totalFirst, totalFirstCount int64
	var totalCredits float64
	for _, label := range labels {
		item := series[label]
		totalFirst += item.FirstTokenTotal
		totalFirstCount += item.FirstTokenCount
		trend = append(trend, map[string]any{
			"day": label, "requests": item.Requests, "errors": item.Errors,
			"total_tokens": item.TotalTokens, "prompt_tokens": item.PromptTokens,
			"completion_tokens": item.CompletionTokens, "cached_tokens": item.CachedTokens,
			"credits": item.Credits,
		})
	}
	for _, label := range labels {
		item := series[label]
		totalRequests += item.Requests
		totalErrors += item.Errors
		totalTokens += item.TotalTokens
		promptTokens += item.PromptTokens
		completionTokens += item.CompletionTokens
		cachedTokens += item.CachedTokens
		totalCredits += item.Credits
		billedPrompt += item.BilledPrompt
		billedCached += item.BilledCached
		billedCount += item.BilledCount
	}
	totalCredits = round4(totalCredits)
	var active, cooldown, relogin, disabled, expiring int64
	var totalAccounts int64
	now := time.Now().Unix()
	if a.trae != nil {
		if records, err := a.trae.ListAccounts(r.Context()); err == nil {
			totalAccounts = int64(len(records))
			for _, rec := range records {
				switch rec.Status {
				case account.StatusActive:
					active++
				case account.StatusCooldown:
					cooldown++
				case account.StatusRelogin, account.StatusInvalid:
					relogin++
				case account.StatusDisabled:
					disabled++
				}
				if rec.TokenExpiresAt > now && rec.TokenExpiresAt <= now+7*config.SecondsPerDay {
					expiring++
				}
			}
		}
	}
	sticky := int64(0)
	if a.db != nil && a.db.Read() != nil {
		affinity := int64(config.SecondsPerDay)
		if a.cfg != nil && a.cfg.ConversationAffinityTTL > 0 {
			affinity = int64(a.cfg.ConversationAffinityTTL)
		}
		var n int64
		if err := a.db.Read().QueryRow("SELECT COUNT(*) FROM conversation_accounts WHERE updated_at >= ?", now-affinity).Scan(&n); err == nil {
			sticky = n
		}
	}
	cacheHitRate := 0.0
	if billedPrompt > 0 {
		cacheHitRate = round2(float64(billedCached) / float64(billedPrompt) * 100)
	}
	avgFirst := 0.0
	if totalFirstCount > 0 {
		avgFirst = round1(float64(totalFirst) / float64(totalFirstCount))
	}
	successRate := 100.0
	if totalRequests > 0 {
		successRate = round2(float64(totalRequests-totalErrors) / float64(totalRequests) * 100)
	}
	upstreamStatus := "异常"
	if active > 0 {
		upstreamStatus = "正常"
	}
	adminapi.WriteJSON(w, http.StatusOK, map[string]any{
		"range": rangeRaw, "range_days": days, "generated_at": now,
		"accounts": map[string]any{
			"total": totalAccounts, "active": active, "cooldown": cooldown,
			"expiring": expiring, "relogin": relogin, "disabled": disabled,
		},
		"usage": map[string]any{
			"requests": totalRequests, "errors": totalErrors, "total_tokens": totalTokens,
			"prompt_tokens": promptTokens, "completion_tokens": completionTokens,
			"cached_tokens": cachedTokens, "cache_hit_rate": cacheHitRate,
			"billed_requests": billedCount, "credits": totalCredits,
			"avg_first_token_ms": avgFirst, "success_rate": successRate,
		},
		"today": map[string]any{
			"requests": todayStat.Requests, "tokens": todayStat.TotalTokens,
			"errors": todayStat.Errors, "cached_tokens": todayStat.CachedTokens,
			"credits": round4(todayStat.Credits),
		},
		"trend": trend,
		"credits": map[string]any{
			"available": nil, "used_today": round4(todayStat.Credits), "changed": nil, "supported": true,
		},
		"upstream": map[string]any{
			"status": upstreamStatus, "healthy_accounts": active, "cooldown_accounts": cooldown,
			"relogin_accounts": relogin, "sticky_sessions": sticky, "redis_mode": "noop",
		},
		"version": a.version(),
	})
}

// --- 模型目录 ---

func numVal(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case json.Number:
		f, err := x.Float64()
		return f, err == nil
	}
	return 0, false
}

func (a *Admin) handleModels(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeAdminError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	providerFilter := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("provider")))
	if scoped := providerFromRequest(r); scoped != "" {
		providerFilter = strings.ToLower(scoped)
	}
	wantAllProviders := providerFilter == "" || providerFilter == "all"
	wantTrae := wantAllProviders || providerFilter == "trae"
	mappingEnabled := a.cfg != nil && a.cfg.ReasoningMapping
	models := make([]map[string]any, 0)
	fetchedAt := int64(0)
	missing := false
	traeProvider := a.trae
	if traeProvider == nil && a.reg != nil {
		if regProv, ok := a.reg.Get("trae"); ok {
			if tp, ok := regProv.(*trae.Provider); ok {
				traeProvider = tp
			}
		}
	}
	if wantTrae && traeProvider != nil {
		p := traeProvider
		refresh := strings.TrimSpace(r.URL.Query().Get("refresh"))
		if refresh != "" && refresh != "0" && refresh != "false" {
			p.StartMaintenance(r.Context(), "catalogs", true, nil)
		}
		records, _ := p.ListAccounts(r.Context())
		activeCount := 0
		for _, rec := range records {
			if rec.Status == account.StatusActive {
				activeCount++
			}
		}
		var catalog map[string]any
		if c, err := p.GetModelCatalog(r.Context(), ""); err == nil {
			catalog = c
		}
		hasSnapshot := a.hasCatalogSnapshot(r.Context())
		missing = !hasSnapshot
		catalogs := []map[string]any{}
		if catalog != nil && hasSnapshot {
			catalogs = append(catalogs, catalog)
		}
		merged := map[string]map[string]any{}
		for _, cat := range catalogs {
			groups, _ := cat["groups"].(map[string]any)
			for channel, rawGroup := range groups {
				group, ok := rawGroup.(map[string]any)
				if !ok {
					continue
				}

				if channel != "ide" && channel != "solo" {
					continue
				}
				models, _ := group["models"].([]any)
				for _, rawEntry := range models {
					entry, ok := rawEntry.(map[string]any)
					if !ok {
						continue
					}
					configName := asString(entry["config_name"])
					if configName == "" {
						continue
					}
					modelID := channel + "-" + configName
					key := strings.ToLower(modelID)
					item := merged[key]
					if item == nil {
						name := asString(entry["display_name"])
						if name == "" {
							name = configName
						}
						item = map[string]any{
							"id": modelID, "name": name, "provider": "trae", "series": channel, "channels": []string{},
							"context_window": nil, "max_context": nil, "max_output": nil,
							"prompt_max_tokens": nil, "reasoning_levels": []string{},
							"default_reasoning_level": "", "multimodal": false, "tools_supported": false,
							"max_mode": false, "account_count": 0, "provider_models": []string{},
							"usage_cost": nil,
						}
						merged[key] = item
					}
					channels := item["channels"].([]string)
					foundChannel := false
					for _, c := range channels {
						if c == channel {
							foundChannel = true
							break
						}
					}
					if !foundChannel {
						item["channels"] = append(channels, channel)
					}
					for _, field := range []string{"context_window", "max_context", "max_output"} {
						if v, ok := numVal(entry[field]); ok {
							current := 0
							if cv, ok := numVal(item[field]); ok {
								current = int(cv)
							}
							if int(v) > current {
								item[field] = int(v)
							}
						}
					}
					if cost, ok := numVal(entry["usage_cost"]); ok {
						current, hasCurrent := numVal(item["usage_cost"])
						if !hasCurrent || cost > current {
							item["usage_cost"] = cost
						}
					}
					if variants, ok := entry["variants"].([]any); ok {
						for _, rawVariant := range variants {
							variant, ok := rawVariant.(map[string]any)
							if !ok {
								continue
							}
							if pm, ok := numVal(variant["prompt_max_tokens"]); ok {
								current := 0
								if cv, ok := numVal(item["prompt_max_tokens"]); ok {
									current = int(cv)
								}
								if int(pm) > current {
									item["prompt_max_tokens"] = int(pm)
								}
							}
							if providerName := asString(variant["model_name"]); providerName != "" {
								modelsList := item["provider_models"].([]string)
								exists := false
								for _, m := range modelsList {
									if m == providerName {
										exists = true
										break
									}
								}
								if !exists {
									item["provider_models"] = append(modelsList, providerName)
								}
							}
						}
					}
					if reasoning, ok := entry["reasoning"].(map[string]any); ok {
						if levels, ok := reasoning["levels"].([]any); ok {
							for _, rawLevel := range levels {
								level := asString(rawLevel)
								if level == "" {
									continue
								}
								if mappingEnabled {
									level = reasoningmap.ToOpenAI("trae", level)
								}
								list := item["reasoning_levels"].([]string)
								exists := false
								for _, l := range list {
									if l == level {
										exists = true
										break
									}
								}
								if !exists {
									item["reasoning_levels"] = append(list, level)
								}
							}
						}
						if asString(item["default_reasoning_level"]) == "" {
							def := asString(reasoning["default"])
							if mappingEnabled {
								def = reasoningmap.ToOpenAI("trae", def)
							}
							item["default_reasoning_level"] = def
						}
					}
					if asBool(entry["multimodal"]) {
						item["multimodal"] = true
					}
					if asBool(entry["max_mode"]) {
						item["max_mode"] = true
					}
					if channel == "ide" || channel == "solo" {
						item["tools_supported"] = true
					}
				}
			}
		}
		for _, item := range merged {
			item["account_count"] = activeCount
			models = append(models, item)
		}
		if missing && activeCount > 0 {
			p.StartMaintenance(r.Context(), "catalogs", false, nil)
		}
		for _, cat := range catalogs {
			if v := asInt64(cat["fetched_at"]); v > fetchedAt {
				fetchedAt = v
			}
		}
	}
	if a.reg != nil {
		for _, prov := range a.reg.List() {
			pid := prov.ID()
			if pid == "trae" {
				continue
			}
			if !wantAllProviders && strings.ToLower(pid) != providerFilter {
				continue
			}
			list, err := prov.Models(r.Context())
			if err != nil {
				continue
			}
			for _, m := range list {
				models = append(models, adminModelFromModel(pid, provider.ModelIDPrefixSep(prov), m, mappingEnabled))
			}
		}
	}
	if providerFilter != "" && providerFilter != "all" {
		filtered := models[:0]
		for _, item := range models {
			if strings.ToLower(asString(item["provider"])) == providerFilter {
				filtered = append(filtered, item)
			}
		}
		models = filtered
	}
	sort.SliceStable(models, func(i, j int) bool {
		return strings.ToLower(asString(models[i]["id"])) < strings.ToLower(asString(models[j]["id"]))
	})
	if fetchedAt == 0 {
		fetchedAt = time.Now().Unix()
	}
	adminapi.WriteJSON(w, http.StatusOK, map[string]any{"models": models, "fetched_at": fetchedAt, "loading": missing})
}

// adminModelFromModel 将非 trae provider 的模型目录条目转为管理端模型结构。
// sep 是模型 ID 的前缀分隔符，由后端声明（如 buddy-、xhx/）。
func adminModelFromModel(providerID, sep string, m model.Model, mappingEnabled bool) map[string]any {
	modelID := m.ID
	if providerID != "" && providerID != "trae" && !strings.HasPrefix(modelID, providerID+sep) {
		modelID = providerID + sep + modelID
	}
	name := m.Name
	if name == "" {
		name = m.ID
	}
	levels := reasoningmap.MapLevels(providerID, m.ReasoningLevels, mappingEnabled)
	defaultLevel := reasoningmap.MapDefault(providerID, m.DefaultReasoningLevel, mappingEnabled)
	var contextWindow, maxContext, maxOutput, promptMax any
	if m.ContextWindow > 0 {
		contextWindow = m.ContextWindow
	}
	if m.MaxContext > 0 {
		maxContext = m.MaxContext
	}
	if m.MaxOutput > 0 {
		maxOutput = m.MaxOutput
	}
	if m.PromptMaxTokens > 0 {
		promptMax = m.PromptMaxTokens
	}
	var usageCost any
	if m.UsageCost != nil {
		usageCost = *m.UsageCost
	}
	providerIDValue := m.Provider
	if providerIDValue == "" {
		providerIDValue = providerID
	}
	series := m.Series
	if series == "" {
		// 非 trae 目录不带通道系列；用 provider 名兜底，避免前端默认 series=ide 把它们隐藏。
		series = providerIDValue
	}
	return map[string]any{
		"id": modelID, "name": name, "provider": providerIDValue, "series": series, "channels": []string{},
		"context_window": contextWindow, "max_context": maxContext, "max_output": maxOutput,
		"prompt_max_tokens": promptMax, "reasoning_levels": levels,
		"default_reasoning_level": defaultLevel, "multimodal": m.Multimodal,
		"tools_supported": m.ToolsSupported, "max_mode": m.MaxMode, "account_count": 0,
		"provider_models": []string{}, "usage_cost": usageCost,
	}
}

// --- 日志 ---

func (a *Admin) handleLogs(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodDelete {
		a.handleLogsClear(w, r)
		return
	}
	if r.Method != http.MethodGet {
		writeAdminError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	q := r.URL.Query()
	mappingEnabled := a.cfg != nil && a.cfg.ReasoningMapping
	days := parseRangeDays(q.Get("range"), 1)
	since := time.Now().Unix() - int64(days)*config.SecondsPerDay
	clauses := []string{"created_at >= ?", "COALESCE(NULLIF(provider, ''), 'trae') = ?"}
	args := []any{since, "trae"}
	if v := strings.TrimSpace(q.Get("key")); v != "" {
		clauses = append(clauses, "api_key_id = ?")
		args = append(args, v)
	}
	if v := strings.TrimSpace(q.Get("model")); v != "" {
		clauses = append(clauses, "model LIKE ?")
		args = append(args, "%"+v+"%")
	}
	if v := strings.TrimSpace(q.Get("ip")); v != "" {
		clauses = append(clauses, "source_ip LIKE ?")
		args = append(args, "%"+v+"%")
	}
	if v := strings.TrimSpace(q.Get("request_id")); v != "" {
		clauses = append(clauses, "request_id = ?")
		args = append(args, v)
	}
	if q.Get("errors") == "true" || q.Get("errors") == "1" {
		clauses = append(clauses, "(status >= 400 OR error <> '')")
	}
	if q.Get("success") == "true" || q.Get("success") == "1" {
		clauses = append(clauses, "(status >= 200 AND status < 400 AND error = '')")
	}
	if v := strings.TrimSpace(q.Get("billing_type")); v != "" {
		clauses = append(clauses, "billing_type = ?")
		args = append(args, v)
	}
	switch strings.TrimSpace(q.Get("charge_type")) {
	case "image":
		clauses = append(clauses, "endpoint = ?")
		args = append(args, media.ImageEndpoint)
	case "video":
		clauses = append(clauses, "endpoint = ?")
		args = append(args, media.VideoEndpoint)
	case "text":
		clauses = append(clauses, "endpoint NOT IN (?, ?)")
		args = append(args, media.ImageEndpoint, media.VideoEndpoint)
	}
	limit := 50
	if n, err := strconv.Atoi(q.Get("limit")); err == nil {
		limit = n
	}
	if limit < 1 {
		limit = 1
	}
	if limit > 200 {
		limit = 200
	}
	offset := 0
	if n, err := strconv.Atoi(q.Get("offset")); err == nil && n > 0 {
		offset = n
	}
	where := " WHERE " + strings.Join(clauses, " AND ")
	items := []map[string]any{}
	total := int64(0)
	labels := map[string]string{}
	if a.trae != nil {
		if records, err := a.trae.ListAccounts(r.Context()); err == nil {
			for _, rec := range records {
				label := rec.Label
				if label == "" {
					label = rec.Username
				}
				labels[rec.ID] = label
			}
		}
	}
	if a.db != nil && a.db.Read() != nil {
		queryArgs := append(append([]any{}, args...), limit, offset)
		if rows, err := queryRowsMap(a.db.Read(), "SELECT * FROM usage_events"+where+" ORDER BY id DESC LIMIT ? OFFSET ?", queryArgs...); err == nil {
			for _, row := range rows {
				accountID := asString(row["account_id"])
				label := labels[accountID]
				if label == "" {
					label = accountID
				}
				endpoint := asString(row["endpoint"])
				chargeType := "text"
				if endpoint == media.ImageEndpoint {
					chargeType = "image"
				} else if endpoint == media.VideoEndpoint {
					chargeType = "video"
				}
				var credits any
				if v := asFloat(row["credits"]); v != 0 {
					credits = round4(v)
				}
				billingType := asString(row["billing_type"])
				if billingType == "" {
					if asBool(row["billing_ok"]) {
						billingType = "bill"
					} else {
						billingType = "unknown"
					}
				}
				effort := asString(row["reasoning_effort"])
				if mappingEnabled {
					effort = reasoningmap.ToOpenAI("trae", effort)
				}
				items = append(items, map[string]any{
					"id": asInt64(row["id"]), "request_id": asString(row["request_id"]),
					"time": asInt64(row["created_at"]), "key_id": asString(row["api_key_id"]),
					"ip": asString(row["source_ip"]), "account_id": accountID, "account_label": label,
					"endpoint": endpoint, "model": asString(row["model"]),
					"reasoning_effort": effort,
					"context_window":   asInt64(row["context_window"]),
					"first_token_ms":   asInt64(row["first_token_ms"]),
					"total_ms":         asInt64(row["latency_ms"]),
					"credits":          credits, "cached_tokens": asInt64(row["cached_tokens"]),
					"prompt_tokens":     asInt64(row["prompt_tokens"]),
					"completion_tokens": asInt64(row["completion_tokens"]),
					"total_tokens":      asInt64(row["total_tokens"]), "status": asInt64(row["status"]),
					"tools_used": asBool(row["tools_used"]), "tool_calls": asInt64(row["tool_calls"]),
					"transport": asString(row["transport"]), "truncated": asBool(row["truncated"]),
					"context_compacted":         asBool(row["context_compacted"]),
					"context_gateway_compacted": asBool(row["context_gateway_compacted"]),
					"context_trimmed":           asBool(row["context_trimmed"]),
					"billing_type":              billingType, "charge_type": chargeType,
					"error_code": asString(row["error"]),
				})
			}
		}
		if row, err := queryRowMap(a.db.Read(), "SELECT COUNT(*) AS n FROM usage_events"+where, args...); err == nil {
			total = asInt64(row["n"])
		}
	}
	adminapi.WriteJSON(w, http.StatusOK, map[string]any{"items": items, "total": total, "limit": limit, "offset": offset})
}

func (a *Admin) handleLogsClear(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete {
		writeAdminError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	removed := int64(0)
	if a.db != nil && a.db.Write() != nil {
		// 只清当前后端（默认 trae）的日志，避免误删其他后端的记录。
		if res, err := a.db.Write().ExecContext(r.Context(), "DELETE FROM usage_events WHERE COALESCE(NULLIF(provider, ''), 'trae') = ? AND created_at < ?", providerScope(r), time.Now().Unix()+1); err == nil {
			removed, _ = res.RowsAffected()
			_, _ = a.db.Write().ExecContext(r.Context(), "DELETE FROM usage_minutes")
		}
	}
	adminapi.WriteJSON(w, http.StatusOK, map[string]any{"ok": true, "removed": removed})
}

// --- 实例与并发 ---

func (a *Admin) handleInstance(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeAdminError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	// provider 参数指定要统计的后端；缺省为 trae，保持旧接口行为。
	providerID := strings.TrimSpace(r.URL.Query().Get("provider"))
	if providerID == "" {
		providerID = "trae"
	}
	var total, active int64
	concurrencyLimit := 0
	if providerID == "trae" {
		if a.trae != nil {
			if records, err := a.trae.ListAccounts(r.Context()); err == nil {
				total = int64(len(records))
				for _, rec := range records {
					if rec.Status == account.StatusActive {
						active++
					}
					if rec.ConcurrencyLimit > 0 {
						concurrencyLimit += rec.ConcurrencyLimit
					}
				}
			}
		}
	} else if a.reg != nil {
		if prov, ok := a.reg.Get(providerID); ok && prov != nil {
			// 各后端按可选能力提供账号汇总与并发上限；未实现时保持零值。
			if summary, ok := any(prov).(adminapi.AccountStatusProvider); ok {
				status := summary.AccountStatusSummary(r.Context())
				total, active = status.Total, status.Active
			}
			if stats, ok := any(prov).(interface{ InflightStats() (int, int, int) }); ok {
				_, _, concurrencyLimit = stats.InflightStats()
			}
		}
	}
	workers := 1
	database := ""
	if a.cfg != nil {
		if a.cfg.Workers > 0 {
			workers = a.cfg.Workers
		}
		database = a.cfg.DBPath
	}
	adminapi.WriteJSON(w, http.StatusOK, map[string]any{
		"version": a.version(), "started_at": a.info.StartedAt.Unix(),
		"uptime_seconds": a.info.Uptime(), "mode": "async", "pid": a.info.PID,
		"workers": workers, "leader": true, "boot_id": a.info.BootID,
		"provider": providerID, "accounts": total, "active_accounts": active,
		"concurrency_limit": concurrencyLimit, "database": database, "locked": true,
	})
}

func (a *Admin) inflightCounts(ctx context.Context) map[string]int {
	out := map[string]int{}
	if a.db == nil || a.db.Read() == nil {
		return out
	}
	rows, err := a.db.Read().QueryContext(ctx,
		"SELECT account_id, COUNT(*) FROM account_inflight WHERE expires_at > ? GROUP BY account_id", time.Now().Unix())
	if err != nil {
		return out
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var n int
		if rows.Scan(&id, &n) == nil {
			out[id] = n
		}
	}
	return out
}

// inflightProvider 是 provider 可选能力：查询单账号当前在途请求数。
// 单 worker 时在途计数只在内存里，SQL account_inflight 表为空，需要优先走这个接口。
type inflightProvider interface {
	Inflight(accountID string) int
}

// --- 积分 ---

// poolScopeResult 区分“未限定账号池”（Restricted=false，nil 表示全部账号）
// 与“限定了账号池但集合为空”（Restricted=true 且 IDs 为非 nil 空切片）。
// 传给 StartMaintenance 的约定：nil = 全部账号；非 nil 空切片 = 0 个账号。
type poolScopeResult struct {
	Restricted bool
	IDs        []string
}

func (a *Admin) poolScope(ctx context.Context, poolID string) (poolScopeResult, int, string) {
	poolID = strings.TrimSpace(poolID)
	if poolID == "" {
		return poolScopeResult{Restricted: false}, 0, ""
	}
	if a.db == nil || a.db.Read() == nil {
		return poolScopeResult{Restricted: true, IDs: []string{}}, 0, ""
	}
	if poolID == "none" {
		rows, err := queryRowsMap(a.db.Read(), "SELECT id FROM accounts WHERE pool_id = '' OR pool_id IS NULL")
		if err != nil {
			return poolScopeResult{Restricted: true, IDs: []string{}}, 0, ""
		}
		ids := make([]string, 0, len(rows))
		for _, row := range rows {
			ids = append(ids, asString(row["id"]))
		}
		return poolScopeResult{Restricted: true, IDs: ids}, 0, ""
	}
	if !a.poolExists(ctx, poolID) {
		return poolScopeResult{}, http.StatusNotFound, "账号池不存在"
	}
	rows, err := queryRowsMap(a.db.Read(), "SELECT id FROM accounts WHERE pool_id = ?", poolID)
	if err != nil {
		return poolScopeResult{Restricted: true, IDs: []string{}}, 0, ""
	}
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		ids = append(ids, asString(row["id"]))
	}
	return poolScopeResult{Restricted: true, IDs: ids}, 0, ""
}

// maintenanceOnly 返回传给 StartMaintenance 的 only 参数与是否应启动。
// 空池也启动并记录空任务（与 Python maintenance.start_manual 一致），
// 但必须传非 nil 空切片，避免被当成“全部账号”。
func maintenanceOnly(scope poolScopeResult) ([]string, bool) {
	if !scope.Restricted {
		return nil, true
	}
	if scope.IDs == nil {
		return []string{}, true
	}
	return scope.IDs, true
}

func (a *Admin) maintenanceRunning(ctx context.Context, job string) bool {
	if a.trae == nil {
		return false
	}
	st := a.trae.MaintenanceStatus(ctx)
	if st == nil {
		return false
	}
	switch running := st["running"].(type) {
	case map[string]bool:
		return running[job]
	case map[string]any:
		return asBool(running[job])
	}
	return false
}

// maintenanceCurrent 返回维护任务当前正在处理的账号 ID（没有则返回空串）。
func (a *Admin) maintenanceCurrent(ctx context.Context, job string) string {
	if a.trae == nil {
		return ""
	}
	st := a.trae.MaintenanceStatus(ctx)
	if st == nil {
		return ""
	}
	switch current := st["current"].(type) {
	case map[string]string:
		return current[job]
	case map[string]any:
		return asString(current[job])
	}
	return ""
}

// todayUsageCreditsByAccount 汇总各账号今天逐请求账单累计的积分消耗，
// provider 为空时统计全部后端；指定后端时只统计该后端，避免仪表盘串数据。
func (a *Admin) todayUsageCreditsByAccount(ctx context.Context, now time.Time, provider string) map[string]float64 {
	out := map[string]float64{}
	if a == nil || a.db == nil || a.db.Read() == nil {
		return out
	}
	dayStart := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	dayEnd := dayStart.AddDate(0, 0, 1)
	query := "SELECT account_id, COALESCE(SUM(credits), 0) AS credits FROM usage_events " +
		"WHERE created_at >= ? AND created_at < ? AND account_id <> ''"
	args := []any{dayStart.Unix(), dayEnd.Unix()}
	if p := strings.ToLower(strings.TrimSpace(provider)); p != "" {
		query += " AND COALESCE(NULLIF(provider, ''), 'trae') = ?"
		args = append(args, p)
	}
	query += " GROUP BY account_id"
	rows, err := queryRowsMap(a.db.Read(), query, args...)
	if err != nil {
		return out
	}
	for _, row := range rows {
		id := asString(row["account_id"])
		if id != "" {
			out[id] = asFloat(row["credits"])
		}
	}
	return out
}

func (a *Admin) allCredits(ctx context.Context, refresh bool, poolID, accountID string) (map[string]any, int, string) {
	p := a.trae
	if p == nil {
		return nil, http.StatusInternalServerError, "trae provider unavailable"
	}
	started := false
	if refresh {
		scope, status, detail := a.poolScope(ctx, poolID)
		if status != 0 {
			return nil, status, detail
		}
		accountID = strings.TrimSpace(accountID)
		if accountID != "" {
			rec, err := p.GetAccount(ctx, accountID)
			if err != nil || rec == nil {
				return nil, http.StatusNotFound, "account not found"
			}
			scope = poolScopeResult{Restricted: true, IDs: []string{accountID}}
		}
		if only, run := maintenanceOnly(scope); run {
			started = p.StartMaintenance(ctx, "credits", false, only)
		}
	}
	records, _ := p.ListAccounts(ctx)
	todayCredits := a.todayUsageCreditsByAccount(ctx, time.Now(), credit.ProviderTrae)
	currentAccount := a.maintenanceCurrent(ctx, "credits")
	items := make([]map[string]any, 0)
	for _, rec := range records {
		usedToday, hasUsage := todayCredits[rec.ID]
		if rec.Status != account.StatusActive && !maintenance.CreditExhausted(rec) && (!hasUsage || usedToday <= 0) {
			continue
		}
		cached := p.AccountCredits(ctx, rec.ID)
		label := rec.Label
		if label == "" {
			label = rec.Username
		}
		if label == "" {
			label = rec.ID
		}
		expiring := cached["expiring"]
		if expiring == nil {
			expiring = []any{}
		}
		items = append(items, map[string]any{
			"account_id": rec.ID, "account_label": label, "plan": rec.Plan,
			"balance": cached["balance"], "used_today": round4(usedToday),
			"updated_at": asInt64(cached["updated_at"]), "expiring": expiring,
			"refreshing": currentAccount != "" && currentAccount == rec.ID,
			"ok":         true, "message": "",
		})
	}
	available, usedToday := 0.0, 0.0
	updatedAt := int64(0)
	for _, item := range items {
		if b, ok := numVal(item["balance"]); ok {
			available += b
		}
		if u, ok := numVal(item["used_today"]); ok {
			usedToday += u
		}
		if u := asInt64(item["updated_at"]); u > updatedAt {
			updatedAt = u
		}
	}
	if updatedAt == 0 {
		updatedAt = time.Now().Unix()
	}
	var creditsVal any
	if available != 0 || len(items) > 0 {
		creditsVal = round2(available)
	}
	accountsOut := make([]map[string]any, 0, len(items))
	for _, item := range items {
		accountsOut = append(accountsOut, map[string]any{
			"account_id": item["account_id"], "account_label": item["account_label"],
			"plan": item["plan"], "balance": item["balance"], "used_today": item["used_today"],
			"expiring": item["expiring"], "refreshing": item["refreshing"],
			"ok": item["ok"], "message": item["message"],
		})
	}
	refreshing := started || a.maintenanceRunning(ctx, "credits")
	if refresh && !started {
		// 手动刷新返回 False 表示已有同任务在跑，仍处于刷新中
		refreshing = true
	}
	return map[string]any{
		"supported": true, "credits": creditsVal, "available": creditsVal,
		"used_today": round2(usedToday), "today_used": round2(usedToday),
		"updated_at": updatedAt, "refreshing": refreshing,
		"started": started, "accounts": accountsOut,
	}, 0, ""
}

func (a *Admin) handleCredits(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		writeAdminError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	q := r.URL.Query()
	refresh := r.Method == http.MethodPost || q.Get("refresh") == "1" || q.Get("refresh") == "true"
	payload, status, detail := a.allCredits(r.Context(), refresh, q.Get("pool_id"), q.Get("account_id"))
	if status != 0 {
		writeAdminError(w, status, detail)
		return
	}
	adminapi.WriteJSON(w, http.StatusOK, payload)
}

// handleCreditsRefresh 是统一的积分刷新入口：POST {account_id?, pool_id?}，后台错峰执行并立即返回。
func (a *Admin) handleCreditsRefresh(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeAdminError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var body struct {
		AccountID string `json:"account_id"`
		PoolID    string `json:"pool_id"`
	}
	_ = decodeJSON(r, &body)
	accountID := strings.TrimSpace(body.AccountID)
	if accountID == "" {
		accountID = strings.TrimSpace(r.URL.Query().Get("account_id"))
	}
	poolID := strings.TrimSpace(body.PoolID)
	if poolID == "" {
		poolID = strings.TrimSpace(r.URL.Query().Get("pool_id"))
	}
	// 单账号刷新同步返回结果，与 xhx 一致，供账号页立即提示成功/失败。
	if accountID != "" && a.trae != nil {
		if rec, err := a.trae.GetAccount(r.Context(), accountID); err != nil || rec == nil {
			writeAdminError(w, http.StatusNotFound, "account not found")
			return
		}
		item := map[string]any{"uid": accountID, "ok": true, "error": ""}
		if _, err := a.trae.RefreshAccountCredits(r.Context(), accountID); err != nil {
			item["ok"], item["error"] = false, err.Error()
		}
		adminapi.WriteJSON(w, http.StatusOK, map[string]any{
			"ok": true, "started": true, "refreshed": []map[string]any{item},
		})
		return
	}
	payload, status, detail := a.allCredits(r.Context(), true, poolID, accountID)
	if status != 0 {
		writeAdminError(w, status, detail)
		return
	}
	started, _ := payload["started"].(bool)
	if !started {
		payload["message"] = "已有一轮积分刷新在进行，完成后自动更新"
	}
	adminapi.WriteJSON(w, http.StatusOK, payload)
}

func (a *Admin) handleCreditHistory(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeAdminError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	rangeRaw := r.URL.Query().Get("range")
	if rangeRaw == "" {
		rangeRaw = "week"
	}
	start, end := calendarRange(rangeRaw)
	labels := []string{}
	for d := start; !d.After(end); d = d.AddDate(0, 0, 1) {
		labels = append(labels, d.Format("2006-01-02"))
	}
	income := map[string]float64{}
	expense := map[string]float64{}
	for _, label := range labels {
		income[label] = 0
		expense[label] = 0
	}
	if a.db != nil && a.db.Read() != nil {
		ledgerIncome, ledgerExpense, ledgerErr := credit.HistoryByDay(r.Context(), a.db, credit.ProviderTrae, start.Format("2006-01-02"), end.Format("2006-01-02"))
		if ledgerErr == nil && (len(ledgerIncome) > 0 || len(ledgerExpense) > 0) {
			for day, v := range ledgerIncome {
				if _, ok := income[day]; ok {
					income[day] = round4(v)
				}
			}
			for day, v := range ledgerExpense {
				if _, ok := expense[day]; ok {
					expense[day] = round4(v)
				}
			}
		} else {
			// 兼容未迁移/旧测试数据：读取旧表，按当前后端过滤。
			if rows, err := queryRowsMap(a.db.Read(), "SELECT day, credits AS amount FROM usage_daily WHERE day >= ? AND provider = ? ORDER BY day", start.Format("2006-01-02"), providerScope(r)); err == nil {
				for _, row := range rows {
					day := asString(row["day"])
					if _, ok := expense[day]; ok {
						expense[day] = round4(asFloat(row["amount"]))
					}
				}
			}
			if rows, err := queryRowsMap(a.db.Read(),
				"SELECT date(created_at, 'unixepoch', 'localtime') AS day, SUM(amount) AS amount FROM credit_events WHERE created_at >= ? GROUP BY day",
				start.Unix()); err == nil {
				for _, row := range rows {
					day := asString(row["day"])
					if _, ok := income[day]; ok {
						income[day] = asFloat(row["amount"])
					}
				}
			}
		}
	}
	series := make([]map[string]any, 0, len(labels))
	totalIncome, totalExpense := 0.0, 0.0
	for _, label := range labels {
		net := income[label] - expense[label]
		totalIncome += income[label]
		totalExpense += expense[label]
		series = append(series, map[string]any{
			"date": label, "income": round2(income[label]),
			"expense": round2(expense[label]), "net": round2(net),
		})
	}
	adminapi.WriteJSON(w, http.StatusOK, map[string]any{
		"range": rangeRaw, "range_days": len(labels), "series": series,
		"totals": map[string]any{
			"income": round2(totalIncome), "expense": round2(totalExpense),
			"net": round2(totalIncome - totalExpense),
		},
		"supported": true,
	})
}

func (a *Admin) handleUsageHistory(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeAdminError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	rangeRaw := r.URL.Query().Get("range")
	if rangeRaw == "" {
		rangeRaw = "week"
	}
	start, end := calendarRange(rangeRaw)
	labels := []string{}
	for d := start; !d.After(end); d = d.AddDate(0, 0, 1) {
		labels = append(labels, d.Format("2006-01-02"))
	}
	type item struct {
		Date                                                     string
		Requests, Errors, PromptTokens, CompletionTokens, Tokens int64
		Credits                                                  float64
		FirstTokenTotal, FirstTokenCount                         int64
		BilledCached, BilledPrompt, BilledCount                  int64
	}
	seriesMap := map[string]*item{}
	for _, label := range labels {
		seriesMap[label] = &item{Date: label}
	}
	if a.db != nil && a.db.Read() != nil {
		if rows, err := queryRowsMap(a.db.Read(),
			"SELECT day, requests, errors, prompt_tokens, completion_tokens, total_tokens, credits, "+
				"first_token_total, first_token_count, billed_cached, billed_prompt, billed_count FROM usage_daily "+
				"WHERE day >= ? AND day <= ? AND provider = ? ORDER BY day", start.Format("2006-01-02"), end.Format("2006-01-02"), providerScope(r)); err == nil {
			for _, row := range rows {
				it := seriesMap[asString(row["day"])]
				if it == nil {
					continue
				}
				it.Requests = asInt64(row["requests"])
				it.Errors = asInt64(row["errors"])
				it.PromptTokens = asInt64(row["prompt_tokens"])
				it.CompletionTokens = asInt64(row["completion_tokens"])
				it.Tokens = asInt64(row["total_tokens"])
				it.Credits = round4(asFloat(row["credits"]))
				it.FirstTokenTotal = asInt64(row["first_token_total"])
				it.FirstTokenCount = asInt64(row["first_token_count"])
				it.BilledCached = asInt64(row["billed_cached"])
				it.BilledPrompt = asInt64(row["billed_prompt"])
				it.BilledCount = asInt64(row["billed_count"])
			}
		}
	}
	items := make([]map[string]any, 0, len(labels))
	var totalReq, totalErr, totalPrompt, totalCompletion, totalTokens, totalFTT, totalFTC, totalBC, totalBP, totalBCount int64
	totalCredits := 0.0
	for _, label := range labels {
		it := seriesMap[label]
		totalReq += it.Requests
		totalErr += it.Errors
		totalPrompt += it.PromptTokens
		totalCompletion += it.CompletionTokens
		totalTokens += it.Tokens
		totalCredits += it.Credits
		totalFTT += it.FirstTokenTotal
		totalFTC += it.FirstTokenCount
		totalBC += it.BilledCached
		totalBP += it.BilledPrompt
		totalBCount += it.BilledCount
		items = append(items, map[string]any{
			"date": it.Date, "requests": it.Requests, "errors": it.Errors,
			"prompt_tokens": it.PromptTokens, "completion_tokens": it.CompletionTokens,
			"tokens": it.Tokens, "credits": it.Credits,
			"first_token_total": it.FirstTokenTotal, "first_token_count": it.FirstTokenCount,
			"billed_cached": it.BilledCached, "billed_prompt": it.BilledPrompt, "billed_count": it.BilledCount,
		})
	}
	adminapi.WriteJSON(w, http.StatusOK, map[string]any{
		"range": rangeRaw, "range_days": len(labels), "start": start.Format("2006-01-02"),
		"end": end.Format("2006-01-02"), "series": items,
		"totals": map[string]any{
			"requests": totalReq, "errors": totalErr, "prompt_tokens": totalPrompt,
			"completion_tokens": totalCompletion, "tokens": totalTokens,
			"credits": round4(totalCredits), "first_token_total": totalFTT,
			"first_token_count": totalFTC, "billed_cached": totalBC,
			"billed_prompt": totalBP, "billed_count": totalBCount,
		},
	})
}

// --- 签到 ---

func (a *Admin) handleCheckinAccount(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeAdminError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	p, ok := a.traeProvider(w)
	if !ok {
		return
	}
	var body struct {
		AccountID string `json:"account_id"`
	}
	if err := decodeJSON(r, &body); err != nil {
		writeAdminError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	rec, err := p.GetAccount(r.Context(), body.AccountID)
	if err != nil || rec == nil {
		adminapi.WriteJSON(w, http.StatusOK, map[string]any{
			"account_id": body.AccountID, "account_label": "", "ok": false,
			"already": false, "claimed": false, "rate_limited": false,
			"code": 0, "message": "account not found",
		})
		return
	}
	result, err := p.CheckinAccount(r.Context(), body.AccountID)
	if err != nil {
		adminapi.WriteJSON(w, http.StatusOK, map[string]any{
			"account_id": rec.ID, "account_label": rec.Label, "ok": false,
			"already": false, "claimed": false, "rate_limited": false,
			"code": 0, "message": err.Error(),
		})
		return
	}
	if result.Claimed || result.Already {
		p.StartMaintenance(r.Context(), "credits", false, []string{rec.ID})
	}
	adminapi.WriteJSON(w, http.StatusOK, result)
}

func (a *Admin) handleCheckinAuto(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeAdminError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	cfg := a.cfg
	if cfg == nil {
		cfg = &config.Config{}
	}
	state := map[string]any{"day": "", "last_run": int64(0), "done": false, "last": nil}
	if raw := a.getSetting(r.Context(), "checkin_auto_state"); raw != "" {
		var parsed map[string]any
		if json.Unmarshal([]byte(raw), &parsed) == nil && parsed != nil {
			for _, k := range []string{"day", "last_run", "done", "last"} {
				if v, ok := parsed[k]; ok {
					state[k] = v
				}
			}
		}
	}
	today := time.Now().Format("2006-01-02")
	poolEnabled := map[string]bool{}
	if a.db != nil && a.db.Read() != nil {
		if rows, err := queryRowsMap(a.db.Read(), "SELECT id, checkin_enabled FROM account_pools"); err == nil {
			for _, row := range rows {
				poolEnabled[asString(row["id"])] = asBool(row["checkin_enabled"])
			}
		}
	}
	included, excluded := []account.AccountRecord{}, []account.AccountRecord{}
	if a.trae != nil {
		if records, err := a.trae.ListAccounts(r.Context()); err == nil {
			for _, rec := range records {
				if !maintenance.AutoCheckinEligible(rec.Status, rec.CooldownUntil) {
					continue
				}
				allowed := cfg.CheckinUngrouped
				if rec.PoolID != "" {
					if v, ok := poolEnabled[rec.PoolID]; ok {
						allowed = v
					}
				}
				if allowed {
					included = append(included, rec)
				} else {
					excluded = append(excluded, rec)
				}
			}
		}
	}
	timeText := cfg.CheckinAutoTime
	if timeText == "" {
		timeText = checkinslot.DefaultText
	}
	slots, timeValid := checkinslot.NormalizeTimes(timeText)
	if !timeValid {
		slots = checkinslot.DefaultTimes()
	}
	enabled := cfg.CheckinAuto
	running := false
	var nextRun any
	signedToday := map[string]bool{}
	if a.trae != nil {
		// 与自动签到调度器共用同一份状态，保证 next_run（含每日抖动）与待补签列表一致。
		if status := a.trae.CheckinAutoStatus(r.Context()); status != nil {
			if v, ok := status["enabled"].(bool); ok {
				enabled = v
			}
			if v, ok := status["running"].(bool); ok {
				running = v
			}
			if v, ok := status["next_run"]; ok {
				nextRun = v
			}
			if v, ok := status["time_valid"].(bool); ok {
				timeValid = v
			}
			if v, ok := status["time"].(string); ok && v != "" {
				timeText = v
			}
			if v, ok := status["times"].([]string); ok && len(v) > 0 {
				slots = v
			}
			if list, ok := status["signed_today"].([]string); ok {
				for _, id := range list {
					signedToday[id] = true
				}
			}
		}
	}
	pending := []string{}
	if asString(state["day"]) == today {
		// 以今天实际的签到记录为准，手动签到补掉的账号不再算待补签。
		for _, rec := range included {
			if !signedToday[rec.ID] {
				pending = append(pending, rec.ID)
			}
		}
	}
	cooldown := map[string]int64{}
	nowUnix := time.Now().Unix()
	for _, rec := range included {
		if raw := a.getSetting(r.Context(), "checkin:blocked_until:"+rec.ID); raw != "" {
			var until int64
			if json.Unmarshal([]byte(raw), &until) == nil && until > nowUnix {
				cooldown[rec.ID] = until - nowUnix
			}
		}
	}
	var last any
	if v, ok := state["last"]; ok {
		last = v
	}
	adminapi.WriteJSON(w, http.StatusOK, map[string]any{
		"ok": true, "enabled": enabled, "time": timeText, "times": slots, "time_valid": timeValid,
		"next_run": nextRun, "running": running, "last": last, "pending": pending,
		"cooldown": cooldown, "eligible": len(included), "skipped": len(excluded),
	})
}

func (a *Admin) handleCheckinToday(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeAdminError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	signed := []string{}
	if a.trae != nil {
		res := a.trae.CheckinToday(r.Context())
		if list, ok := res["signed"].([]string); ok && list != nil {
			signed = list
		}
	}
	adminapi.WriteJSON(w, http.StatusOK, map[string]any{
		"ok": true, "day": time.Now().Format("2006-01-02"), "signed": signed,
	})
}

func (a *Admin) handleRefreshAll(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeAdminError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	p, ok := a.traeProvider(w)
	if !ok {
		return
	}
	scope, status, detail := a.poolScope(r.Context(), r.URL.Query().Get("pool_id"))
	if status != 0 {
		writeAdminError(w, status, detail)
		return
	}
	started := false
	if only, run := maintenanceOnly(scope); run {
		// 手动刷新令牌就是提前跑一遍自动令牌任务：同样只刷到期账号、同样错峰，不强制换票。
		started = p.StartMaintenance(r.Context(), "token", false, only)
	}
	message := "已开始刷新到期账号令牌，按错峰间隔后台进行"
	if !started {
		message = "没有需要续期的账号，或已有一轮令牌刷新在进行"
	}
	adminapi.WriteJSON(w, http.StatusOK, map[string]any{"ok": true, "success": true, "started": started, "running": true, "message": message})
}

// --- 维护状态 ---

func nextScheduledRun(slots []string, done []string, now time.Time) any {
	if len(slots) == 0 {
		return nil
	}
	at := func(day time.Time, text string) int64 {
		parts := strings.Split(text, ":")
		hour, minute := 0, 0
		if len(parts) > 0 {
			_, _ = fmt.Sscanf(parts[0], "%d", &hour)
		}
		if len(parts) > 1 {
			_, _ = fmt.Sscanf(parts[1], "%d", &minute)
		}
		return time.Date(day.Year(), day.Month(), day.Day(), hour, minute, 0, 0, day.Location()).Unix()
	}
	nowUnix := now.Unix()
	for _, slot := range slots {
		covered := false
		for _, item := range done {
			if item == slot {
				covered = true
				break
			}
		}
		if covered {
			continue
		}
		start := at(now, slot)
		if start < nowUnix {
			start = nowUnix
		}
		return start
	}
	return at(now.AddDate(0, 0, 1), slots[0])
}

func normalizedMarginHours(hours int) int {
	if hours == 0 {
		return 24
	}
	if hours < 1 {
		return 1
	}
	if hours > 336 {
		return 336
	}
	return hours
}

func tokenPlanPreview(state map[string]any, active []account.AccountRecord, marginHours int, now int64) map[string]int64 {
	plan := map[string]int64{}
	if state != nil {
		if raw, ok := state["token_plan"].(map[string]any); ok {
			for id, v := range raw {
				if n := asInt64(v); n > 0 {
					plan[id] = n
				}
			}
		}
	}
	byID := map[string]account.AccountRecord{}
	for _, rec := range active {
		byID[rec.ID] = rec
	}
	margin := int64(marginHours) * 3600
	for id := range plan {
		rec, ok := byID[id]
		if !ok || !rec.HasRefreshToken || rec.TokenExpiresAt == 0 || rec.TokenExpiresAt-now > margin {
			delete(plan, id)
		}
	}
	for id, rec := range byID {
		if _, ok := plan[id]; ok {
			continue
		}
		if !rec.HasRefreshToken || rec.TokenExpiresAt == 0 {
			continue
		}
		remaining := rec.TokenExpiresAt - now
		if remaining > margin {
			continue
		}
		if remaining <= 6*3600 {
			plan[id] = now
		} else {
			plan[id] = rec.TokenExpiresAt - margin + tokenRefreshDelay(rec.ID, rec.TokenExpiresAt)
		}
	}
	return plan
}

func nextRunValue(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case *int64:
		if x == nil {
			return nil
		}
		return *x
	case int64:
		return x
	case int:
		return int64(x)
	}
	return nil
}

// maintenanceStateMap 从 MaintenanceStatus 快照中提取维护状态（不重读数据库）。
func maintenanceStateMap(st map[string]any) map[string]any {
	if st == nil {
		return map[string]any{}
	}
	switch raw := st["state"].(type) {
	case maintenance.MaintState:
		var out map[string]any
		if data, err := json.Marshal(raw); err == nil {
			_ = json.Unmarshal(data, &out)
		}
		if out != nil {
			return out
		}
	case *maintenance.MaintState:
		if raw != nil {
			var out map[string]any
			if data, err := json.Marshal(raw); err == nil {
				_ = json.Unmarshal(data, &out)
			}
			if out != nil {
				return out
			}
		}
	case map[string]any:
		return raw
	case string:
		var out map[string]any
		if json.Unmarshal([]byte(raw), &out) == nil && out != nil {
			return out
		}
	}
	return map[string]any{}
}

func (a *Admin) handleMaintenance(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeAdminError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	p, ok := a.traeProvider(w)
	if !ok {
		return
	}
	cfg := a.cfg
	if cfg == nil {
		cfg = &config.Config{}
	}
	now := time.Now()
	nowUnix := now.Unix()
	today := now.Format("2006-01-02")
	st := p.MaintenanceStatus(r.Context())
	runningMap := map[string]bool{}
	progressMap := map[string]int{}
	if st != nil {
		switch running := st["running"].(type) {
		case map[string]bool:
			runningMap = running
		case map[string]any:
			for k, v := range running {
				runningMap[k] = asBool(v)
			}
		}
		switch progress := st["progress"].(type) {
		case map[string]int:
			progressMap = progress
		case map[string]any:
			for k, v := range progress {
				progressMap[k] = int(asInt64(v))
			}
		}
	}
	// 与 running/progress 取自同一次 MaintenanceStatus 快照，避免单独重读持久化状态
	// 造成 running=false 但 last 仍是旧值的不一致。
	state := maintenanceStateMap(st)
	lastMap := map[string]any{}
	if m, ok := state["last"].(map[string]any); ok {
		lastMap = m
	}
	doneMap := map[string][]string{}
	if asString(state["day"]) == today {
		if rawDone, ok := state["done"].(map[string]any); ok {
			for job, raw := range rawDone {
				if list, ok := raw.([]any); ok {
					for _, item := range list {
						doneMap[job] = append(doneMap[job], asString(item))
					}
				}
			}
		}
	}
	safetyState := ""
	if asString(state["day"]) == today {
		safetyState = asString(state["safety"])
	}
	activeRecords := []account.AccountRecord{}
	if records, err := p.ListAccounts(r.Context()); err == nil {
		for _, rec := range records {
			if rec.Status == account.StatusActive {
				activeRecords = append(activeRecords, rec)
			}
		}
	}
	slotsFor := func(job string) []string {
		switch job {
		case "keepalive":
			if t := normalizeTimeValue(cfg.KeepaliveTime); t != "" {
				return []string{t}
			}
		case "credits":
			return normalizeTimesValue(cfg.CreditRefreshTimes)
		case "catalogs":
			if t := normalizeTimeValue(cfg.CatalogRefreshTime); t != "" {
				return []string{t}
			}
		case "login":
			return []string{"09:30"}
		}
		return nil
	}
	scheduled := map[string]bool{"keepalive": true, "credits": true, "catalogs": true, "login": true}
	// 目录轮询账号：与 Python maintenance._catalog_plan 一致，首次随机打乱并沿用持久化顺序
	var catalogAccount any
	if len(activeRecords) > 0 {
		byID := map[string]account.AccountRecord{}
		for _, rec := range activeRecords {
			byID[rec.ID] = rec
		}
		order := []string{}
		cursor := 0
		storedOrderLen := 0
		if raw := a.getSetting(r.Context(), "catalog:rotate"); raw != "" {
			var parsed struct {
				Order  []string `json:"order"`
				Cursor int      `json:"cursor"`
			}
			if json.Unmarshal([]byte(raw), &parsed) == nil {
				order = parsed.Order
				cursor = parsed.Cursor
				storedOrderLen = len(order)
			}
		}
		kept := []string{}
		for _, id := range order {
			if _, ok := byID[id]; ok {
				kept = append(kept, id)
			}
		}
		for _, rec := range activeRecords {
			found := false
			for _, id := range kept {
				if id == rec.ID {
					found = true
					break
				}
			}
			if !found {
				kept = append(kept, rec.ID)
			}
		}
		if storedOrderLen == 0 {
			rand.Shuffle(len(kept), func(i, j int) { kept[i], kept[j] = kept[j], kept[i] })
		}
		if len(kept) > 0 {
			if cursor < 0 {
				cursor = 0
			}
			cursor = cursor % len(kept)
			rec := byID[kept[cursor]]
			label := rec.Label
			if label == "" {
				label = rec.Username
			}
			if label == "" {
				label = rec.ID
			}
			catalogAccount = map[string]any{"account_id": rec.ID, "label": label}
		}
	}
	// 令牌续期下次时间：与 Python _token_queue(save=False) 一致，只读预览
	marginHours := normalizedMarginHours(cfg.TokenRefreshMarginHours)
	tokenPlan := map[string]int64{}
	if cfg.TokenRefreshEnabled {
		tokenPlan = tokenPlanPreview(state, activeRecords, marginHours, nowUnix)
	}
	var tokenNext any
	if len(tokenPlan) > 0 {
		minVal := int64(0)
		for _, n := range tokenPlan {
			if minVal == 0 || n < minVal {
				minVal = n
			}
		}
		if minVal < nowUnix {
			minVal = nowUnix
		}
		if minVal > 0 {
			tokenNext = minVal
		}
	}
	labels := map[string]string{
		"token": "令牌刷新", "keepalive": "账号保活", "credits": "积分刷新", "sync": "全部刷新",
		"catalogs": "模型目录", "login": "登录态巡检",
	}
	jobKeys := []string{"token", "keepalive", "credits", "sync", "catalogs", "login"}
	jobs := map[string]any{}
	for _, job := range jobKeys {
		running := runningMap[job]
		slots := []string{}
		if scheduled[job] {
			if got := slotsFor(job); got != nil {
				slots = got
			}
		}
		var nextRun any
		if job == "token" {
			nextRun = tokenNext
		} else if scheduled[job] {
			nextRun = nextScheduledRun(slots, doneMap[job], now)
		}
		var progress any
		if running {
			progress = map[string]any{"done": progressMap[job], "total": len(activeRecords)}
		}
		var last any
		if v, ok := lastMap[job]; ok {
			last = v
		}
		jobs[job] = map[string]any{
			"label": labels[job], "slots": slots, "next_run": nextRun,
			"running": running, "progress": progress, "last": last,
		}
	}
	var safetyNext any
	if cfg.TokenRefreshEnabled {
		mark := fmt.Sprintf("%s %d", today, now.Hour())
		if safetyState != mark {
			safetyNext = nowUnix
		} else {
			nextHour := time.Date(now.Year(), now.Month(), now.Day(), now.Hour(), 0, 0, 0, now.Location()).Add(time.Hour)
			safetyNext = nextHour.Unix()
		}
	}
	var safetyLast any
	if v, ok := lastMap["safety"]; ok {
		safetyLast = v
	}
	endpoints := map[string]int{"native": 0, "legacy": 0, "unknown": 0}
	remembered := map[string]string{}
	if a.db != nil && a.db.Read() != nil {
		if rows, err := queryRowsMap(a.db.Read(), "SELECT key, value FROM settings WHERE key LIKE 'refresh:endpoint:%'"); err == nil {
			for _, row := range rows {
				key := asString(row["key"])
				idx := strings.LastIndex(key, ":")
				if idx >= 0 {
					remembered[key[idx+1:]] = asString(row["value"])
				}
			}
		}
	}
	for _, rec := range activeRecords {
		switch remembered[rec.ID] {
		case "native":
			endpoints["native"]++
		case "legacy":
			endpoints["legacy"]++
		default:
			endpoints["unknown"]++
		}
	}
	stagger := cfg.AccountStaggerSeconds
	if stagger < 0 {
		stagger = 0
	}
	jitter := cfg.AccountJitterSeconds
	if jitter < 0 {
		jitter = 0
	}
	creditTimes := slotsFor("credits")
	if creditTimes == nil {
		creditTimes = []string{}
	}
	adminapi.WriteJSON(w, http.StatusOK, map[string]any{
		"ok": true, "stagger_seconds": stagger, "jitter_seconds": jitter,
		"token_refresh_margin_hours": marginHours, "keepalive_time": cfg.KeepaliveTime,
		"credit_refresh_times": creditTimes, "catalog_refresh_time": cfg.CatalogRefreshTime,
		"catalog_account": catalogAccount,
		"invalid_times": map[string]bool{
			"keepalive_time":       cfg.KeepaliveTime != "" && len(slotsFor("keepalive")) == 0,
			"credit_refresh_times": cfg.CreditRefreshTimes != "" && len(normalizeTimesValue(cfg.CreditRefreshTimes)) == 0,
			"catalog_refresh_time": cfg.CatalogRefreshTime != "" && len(slotsFor("catalogs")) == 0,
		},
		"safety": map[string]any{"next_run": safetyNext, "last": safetyLast},
		"jobs":   jobs, "endpoints": endpoints,
	})
}

// --- 审计 / 模型健康 / 更新 / 重启 ---

func (a *Admin) handleAudit(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeAdminError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	limit := 100
	if n, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil {
		limit = n
	}
	if limit < 1 {
		limit = 1
	}
	if limit > 500 {
		limit = 500
	}
	adminapi.WriteJSON(w, http.StatusOK, map[string]any{"ok": true, "events": a.auditEvents(limit)})
}

func (a *Admin) handleUpdate(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodDelete {
		update.ClearJob(a.cfg)
		adminapi.WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
		return
	}
	if r.Method != http.MethodGet {
		writeAdminError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if a.selfUpdateDisabled() {
		adminapi.WriteJSON(w, http.StatusOK, map[string]any{
			"ok": true, "current": a.version(), "latest": "", "available": false,
			"error": "", "disabled": false, "self_update_disabled": true,
			"installer_managed": a.installerManaged(),
		})
		return
	}
	q := r.URL.Query()
	force := q.Get("force") == "1" || q.Get("force") == "true"
	fresh := q.Get("fresh") == "1" || q.Get("fresh") == "true"
	opts := update.CheckOptions{Force: force}
	if fresh {
		maxAge := 0.0
		opts.MaxAge = &maxAge
	}
	res := update.CheckUpdate(r.Context(), a.version(), opts)
	raw, _ := json.Marshal(res)
	out := map[string]any{}
	_ = json.Unmarshal(raw, &out)
	out["self_update_disabled"] = false
	out["installer_managed"] = false
	adminapi.WriteJSON(w, http.StatusOK, out)
}

func (a *Admin) handleUpdateApply(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeAdminError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if a.selfUpdateDisabled() {
		writeAdminError(w, http.StatusForbidden, a.selfUpdateDisabledMessage())
		return
	}
	res := update.ApplyUpdate(r.Context(), a.cfg, a.version(), "all")
	adminapi.WriteJSON(w, http.StatusOK, res)
}

func (a *Admin) handleUpdateImport(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeAdminError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if a.selfUpdateDisabled() {
		writeAdminError(w, http.StatusForbidden, a.selfUpdateDisabledMessage())
		return
	}
	limit := int64(update.MaxZipBytes)
	if declared := strings.TrimSpace(r.Header.Get("Content-Length")); declared != "" {
		n, err := strconv.ParseInt(declared, 10, 64)
		if err != nil {
			writeAdminError(w, http.StatusBadRequest, "content-length invalid")
			return
		}
		if n > limit {
			writeAdminError(w, http.StatusRequestEntityTooLarge, "安装包超过大小上限")
			return
		}
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil {
		writeAdminError(w, http.StatusBadRequest, "读取安装包失败")
		return
	}
	if len(data) == 0 {
		writeAdminError(w, http.StatusBadRequest, "安装包为空")
		return
	}
	if int64(len(data)) > limit {
		writeAdminError(w, http.StatusRequestEntityTooLarge, "安装包超过大小上限")
		return
	}
	updateDir := filepath.Join(a.cfg.DataDir, "update")
	if err := os.MkdirAll(updateDir, 0o755); err != nil {
		writeAdminError(w, http.StatusInternalServerError, err.Error())
		return
	}
	temp := filepath.Join(updateDir, "upload-"+randomID()[:12]+".zip")
	if err := os.WriteFile(temp, data, 0o644); err != nil {
		writeAdminError(w, http.StatusInternalServerError, err.Error())
		return
	}
	res := update.ImportUpdate(r.Context(), a.cfg, a.version(), temp)
	if !res.OK {
		_ = os.Remove(temp)
	}
	adminapi.WriteJSON(w, http.StatusOK, res)
}

func (a *Admin) handleUpdateStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeAdminError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	adminapi.WriteJSON(w, http.StatusOK, map[string]any{
		"ok": true, "version": a.version(), "job": update.ReadJob(a.cfg),
	})
}

func (a *Admin) handleRestart(w http.ResponseWriter, r *http.Request, userID string) {
	if r.Method != http.MethodPost {
		writeAdminError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if restart.InContainer() {
		writeAdminError(w, http.StatusForbidden, "容器内不支持自重启，请重启容器")
		return
	}
	started, err := restart.RequestRestart(r.Context(), a.cfg, a.db)
	if err != nil {
		writeAdminError(w, http.StatusInternalServerError, "重启失败："+truncateRunes(err.Error(), 200))
		return
	}
	if !started {
		writeAdminError(w, http.StatusConflict, "服务正在重启中")
		return
	}
	a.audit(userID, "service_restart", "")
	adminapi.WriteJSON(w, http.StatusOK, map[string]any{
		"ok": true, "restarting": true, "boot_id": a.info.BootID, "started_at": a.info.StartedAt.Unix(),
	})
}

var _ = fmt.Sprint
