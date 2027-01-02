package upstream

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/core/config"
)

// 模型目录与 remote models 对齐官方客户端。
var IDEGroups = map[string][2]string{
	"chat_v3":    {"ide", "IDE Agent"},
	"solo_agent": {"solo", "Solo"},
	"builder_v3": {"solo", "Solo"},
}

const IDEScope = "ide"

// ModelVariant 是模型目录里的一个 provider 变体。
type ModelVariant struct {
	ModelName       string   `json:"model_name"`
	MaxTokens       *int     `json:"max_tokens"`
	PromptMaxTokens *int     `json:"prompt_max_tokens"`
	UsageCost       *float64 `json:"usage_cost"`
}

// ReasoningInfo 是模型推理档位信息。
type ReasoningInfo struct {
	Supported bool     `json:"supported"`
	Levels    []string `json:"levels"`
	Default   string   `json:"default"`
	Source    string   `json:"source"`
}

// ModelEntry 是目录里的一个模型条目。
type ModelEntry struct {
	ConfigName      string         `json:"config_name"`
	DisplayName     string         `json:"display_name"`
	Endpoint        string         `json:"endpoint"`
	Functions       []string       `json:"functions"`
	ProviderModels  []string       `json:"provider_models"`
	ContextWindow   *int           `json:"context_window"`
	MaxContext      *int           `json:"max_context"`
	MaxOutput       *int           `json:"max_output"`
	PromptMaxTokens *int           `json:"prompt_max_tokens"`
	Multimodal      bool           `json:"multimodal"`
	Reasoning       ReasoningInfo  `json:"reasoning"`
	MaxMode         bool           `json:"max_mode"`
	ConfigSource    int            `json:"config_source"`
	UsageCost       *float64       `json:"usage_cost"`
	Source          string         `json:"source"`
	Variants        []ModelVariant `json:"variants"`
	Raw             map[string]any `json:"raw,omitempty"`
}

func (e *ModelEntry) Merge(other *ModelEntry) {
	for _, fn := range other.Functions {
		if !slices.Contains(e.Functions, fn) {
			e.Functions = append(e.Functions, fn)
		}
	}
	for _, m := range other.ProviderModels {
		if !slices.Contains(e.ProviderModels, m) {
			e.ProviderModels = append(e.ProviderModels, m)
		}
	}
	for _, v := range other.Variants {
		found := false
		for _, ex := range e.Variants {
			if ex.ModelName == v.ModelName {
				found = true
				break
			}
		}
		if !found {
			e.Variants = append(e.Variants, v)
		}
	}
	maxIntPtr := func(dst **int, src *int) {
		if src != nil && (*dst == nil || *src > **dst) {
			v := *src
			*dst = &v
		}
	}
	maxIntPtr(&e.ContextWindow, other.ContextWindow)
	maxIntPtr(&e.MaxContext, other.MaxContext)
	maxIntPtr(&e.MaxOutput, other.MaxOutput)
	maxIntPtr(&e.PromptMaxTokens, other.PromptMaxTokens)
	e.Multimodal = e.Multimodal || other.Multimodal
	e.MaxMode = e.MaxMode || other.MaxMode
	e.Reasoning.Supported = e.Reasoning.Supported || other.Reasoning.Supported
	for _, lv := range other.Reasoning.Levels {
		if !slices.Contains(e.Reasoning.Levels, lv) {
			e.Reasoning.Levels = append(e.Reasoning.Levels, lv)
		}
	}
	if e.Reasoning.Default == "" {
		e.Reasoning.Default = other.Reasoning.Default
	}
	if e.Reasoning.Source == "" {
		e.Reasoning.Source = other.Reasoning.Source
	}
	if e.UsageCost == nil {
		e.UsageCost = other.UsageCost
	}
	if len(e.Raw) == 0 && len(other.Raw) > 0 {
		e.Raw = other.Raw
	}
}

func intPtrPositive(v any) *int {
	n, ok := toInt(v)
	if !ok || n <= 0 {
		return nil
	}
	return &n
}

func floatPtr(v any) *float64 {
	f, ok := toFloat(v)
	if !ok {
		return nil
	}
	return &f
}

func parseJSONMap(v any) map[string]any {
	if m, ok := v.(map[string]any); ok {
		return m
	}
	if s, ok := v.(string); ok && s != "" {
		var m map[string]any
		if json.Unmarshal([]byte(s), &m) == nil {
			return m
		}
	}
	return map[string]any{}
}

func consumptionRate(raw map[string]any) *float64 {
	contact := parseJSONMap(raw["display_contact_config"])
	block, ok := contact["consumption_rate"].(map[string]any)
	if !ok {
		return nil
	}
	data, ok := block["data"].(map[string]any)
	if !ok {
		return nil
	}
	return floatPtr(data["rate"])
}

func ideModelEntry(raw map[string]any, function, endpoint string) *ModelEntry {
	if stringField(raw, "usage") != "chat_completion" {
		return nil
	}
	if boolField(raw, "is_invisible_to_user") {
		return nil
	}
	if v, ok := raw["config_switch"].(bool); ok && !v {
		return nil
	}
	configName := strings.TrimSpace(firstString(raw, "config_name", "name"))
	if configName == "" {
		return nil
	}
	display := parseJSONMap(raw["display_config"])
	window := parseJSONMap(raw["context_window_tokens"])
	context := intPtrPositive(window["dev"])
	maxWindow := intPtrPositive(window["max"])
	var variants []ModelVariant
	if list, ok := raw["model_detail_list"].([]any); ok {
		for _, item := range list {
			m, ok := item.(map[string]any)
			if !ok || stringField(m, "model_name") == "" {
				continue
			}
			variants = append(variants, ModelVariant{
				ModelName:       stringField(m, "model_name"),
				MaxTokens:       intPtrPositive(m["max_tokens"]),
				PromptMaxTokens: intPtrPositive(m["prompt_max_tokens"]),
				UsageCost:       floatPtr(m["model_entitlement_usage_cost"]),
			})
		}
	}
	routable := make([]ModelVariant, 0, len(variants))
	for _, v := range variants {
		lower := strings.ToLower(v.ModelName)
		if strings.HasSuffix(lower, "__dev") || strings.HasSuffix(lower, "__max") {
			routable = append(routable, v)
		}
	}
	if len(routable) == 0 {
		routable = variants
	}
	var maxOutput, promptMax *int
	for _, v := range routable {
		if v.MaxTokens != nil && (maxOutput == nil || *v.MaxTokens > *maxOutput) {
			val := *v.MaxTokens
			maxOutput = &val
		}
		if v.PromptMaxTokens != nil && (promptMax == nil || *v.PromptMaxTokens > *promptMax) {
			val := *v.PromptMaxTokens
			promptMax = &val
		}
	}
	var maxContext *int
	for _, p := range []*int{context, maxWindow, promptMax} {
		if p != nil && (maxContext == nil || *p > *maxContext) {
			val := *p
			maxContext = &val
		}
	}
	capability := stringField(display, "model_capability")
	reasoning := parseJSONMap(raw["reasoning_effort_config"])
	levels := stringSlice(reasoning["options"])
	supported := boolField(reasoning, "support_thinking")
	if len(reasoning) == 0 && capability == "reasoning_model" {
		supported = true
	}
	providerModels := make([]string, 0, len(variants))
	for _, v := range variants {
		providerModels = append(providerModels, v.ModelName)
	}
	displayName := stringField(display, "display_name")
	if displayName == "" {
		displayName = configName
	}
	source := ""
	if len(levels) > 0 {
		source = "ide"
	}
	maxMode := boolField(display, "max_mode") || (maxWindow != nil && *maxWindow >= 950_000) || (context != nil && *context >= 950_000)
	cs := intField(raw, "config_source")
	if cs == 0 {
		cs = 1
	}
	return &ModelEntry{
		ConfigName: configName, DisplayName: displayName, Endpoint: endpoint,
		Functions: []string{function}, ProviderModels: providerModels,
		ContextWindow: context, MaxContext: maxContext, MaxOutput: maxOutput, PromptMaxTokens: promptMax,
		Multimodal: boolField(display, "multimodal"),
		Reasoning:  ReasoningInfo{Supported: supported, Levels: levels, Default: stringField(reasoning, "default_level"), Source: source},
		MaxMode:    maxMode, ConfigSource: cs, UsageCost: consumptionRate(raw), Source: "ide", Variants: variants,
	}
}

func mapSlice(v any) []map[string]any {
	list, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]map[string]any, 0, len(list))
	for _, item := range list {
		if m, ok := item.(map[string]any); ok {
			out = append(out, m)
		}
	}
	return out
}

func fetchIDEModelsRaw(ctx context.Context, client *http.Client, ep Endpoints, token, userID string, device account.DeviceProfile, function string) ([]map[string]any, error) {
	body := map[string]any{
		"function": function, "config_names": nil, "need_prompt": false,
		"current_config_info": nil, "poly_prompt": true, "mode_type": nil, "agent_type": nil,
	}
	raw, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, ep.ModelGateway+"/api/ide/v1/get_detail_param", strings.NewReader(string(raw)))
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
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if resp.StatusCode >= http.StatusBadRequest {
		return nil, errors.New("ide detail param HTTP " + strconv.Itoa(resp.StatusCode) + ": " + truncateBytes(data, 300))
	}
	var payload map[string]any
	if err := json.Unmarshal(data, &payload); err != nil {
		return nil, err
	}
	rows := mapSlice(payload["config_info_list"])
	if rows == nil {
		if nested, ok := payload["data"].(map[string]any); ok {
			rows = mapSlice(nested["config_info_list"])
		}
	}
	return rows, nil
}

const ideBatchPath = "/api/ide/v1/batch_get_detail_param"

func fetchIDEAllChecked(ctx context.Context, client *http.Client, ep Endpoints, token, userID string, device account.DeviceProfile, functions []string, batchFns ...string) (map[string][]map[string]any, error) {
	result := map[string][]map[string]any{}
	reqFunctions := functions
	if len(batchFns) > 0 {
		reqFunctions = batchFns
	}
	body := map[string]any{
		"functions": reqFunctions, "mode_type": 0, "access_type": 1,
		"ab_force_vids": "", "ab_autotest_advanced_mode": 0,
		"agent_type": "", "current_config_info": map[string]any{"config_name": "", "is_custom_model": false},
	}
	raw, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, ep.ModelGateway+ideBatchPath, strings.NewReader(string(raw)))
	if err == nil {
		for k, v := range batchDetailHeaders(ep, token, userID, device) {
			req.Header.Set(k, v)
		}
		if resp, err := client.Do(req); err == nil {
			data, _ := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
			resp.Body.Close()
			if resp.StatusCode < http.StatusBadRequest {
				var payload map[string]any
				if json.Unmarshal(data, &payload) == nil {
					if groups, ok := payload["function_configs"].([]any); ok {
						for _, item := range groups {
							m, ok := item.(map[string]any)
							if !ok {
								continue
							}
							fn := stringField(m, "function")
							if fn != "" {
								if rows := mapSlice(m["config_info_list"]); rows != nil {
									result[fn] = rows
								}
							}
						}
					}
				}
			}
		}
	}
	for _, fn := range functions {
		if _, ok := result[fn]; ok {
			continue
		}
		rows, err := fetchIDEModelsRaw(ctx, client, ep, token, userID, device, fn)
		if err != nil {
			return map[string][]map[string]any{}, err
		}
		result[fn] = rows
	}
	return result, nil
}

// FetchCatalog 拉取一个账号的模型目录，参考 model_catalog.py fetch_catalog。
type CatalogFetchOptions struct {
	IncludeIDE bool
	Client     *http.Client
	Config     *config.Config
}

func FetchCatalog(ctx context.Context, ep Endpoints, token, userID string, device account.DeviceProfile, opts CatalogFetchOptions) map[string]any {
	client := opts.Client
	if client == nil {
		client = newHTTPClientForConfig(opts.Config)
	}
	errorsMap := map[string]string{}
	groupMeta := map[string]map[string]any{}
	groupEntries := map[string]map[string]*ModelEntry{}
	groupOrder := map[string][]string{}
	prepare := func(endpoint, label, function string) map[string]*ModelEntry {
		meta := groupMeta[endpoint]
		if meta == nil {
			meta = map[string]any{"label": label, "functions": []string{}}
			groupMeta[endpoint] = meta
		}
		fns := meta["functions"].([]string)
		if !slices.Contains(fns, function) {
			meta["functions"] = append(fns, function)
		}
		entries := groupEntries[endpoint]
		if entries == nil {
			entries = map[string]*ModelEntry{}
			groupEntries[endpoint] = entries
		}
		return entries
	}
	if opts.IncludeIDE {
		functions := make([]string, 0, len(IDEGroups))
		for _, fn := range []string{"chat_v3", "solo_agent", "builder_v3"} {
			if _, ok := IDEGroups[fn]; ok {
				functions = append(functions, fn)
			}
		}
		rest := make([]string, 0)
		for fn := range IDEGroups {
			if !slices.Contains(functions, fn) {
				rest = append(rest, fn)
			}
		}
		sort.Strings(rest)
		functions = append(functions, rest...)
		// 批量接口请求函数清单对齐官方 7 项；目录分组仍只消费 IDEGroups 内的函数。
		batchFunctions := []string{"builder", "builder_v3", "chat_v3", "code_reviewer", "code_review_summary", "refactor", "solo_agent"}
		rowsByFunction, ideErr := fetchIDEAllChecked(ctx, client, ep, token, userID, device, functions, batchFunctions...)
		if ideErr != nil {
			for _, meta := range IDEGroups {
				errorsMap[meta[0]] = truncateStr(ideErr.Error(), 300)
			}
			rowsByFunction = map[string][]map[string]any{}
		}
		for _, function := range functions {
			meta := IDEGroups[function]
			endpoint, label := meta[0], meta[1]
			entries := prepare(endpoint, label, function)
			for _, raw := range rowsByFunction[function] {
				entry := ideModelEntry(raw, function, endpoint)
				if entry == nil {
					continue
				}
				if ex, ok := entries[entry.ConfigName]; ok {
					ex.Merge(entry)
				} else {
					entries[entry.ConfigName] = entry
					groupOrder[endpoint] = append(groupOrder[endpoint], entry.ConfigName)
				}
			}
		}
	}
	groups := map[string]any{}
	total := 0
	for endpoint, meta := range groupMeta {
		entries := groupEntries[endpoint]
		models := make([]*ModelEntry, 0, len(entries))
		for _, key := range groupOrder[endpoint] {
			if e, ok := entries[key]; ok {
				models = append(models, e)
			}
		}
		groups[endpoint] = map[string]any{
			"label": meta["label"], "functions": meta["functions"],
			"models": models, "model_count": len(models),
		}
		total += len(models)
	}
	return map[string]any{
		"groups": groups, "errors": errorsMap,
		"fetched_at": time.Now().Unix(), "model_count": total,
	}
}

// CatalogCache 全局目录快照缓存，落 SQLite model_catalog_snapshot。
type CatalogCache struct {
	store        catalogStore
	ttl          int64
	mu           sync.Mutex
	data         map[string]catalogSnapshot
	refreshing   bool
	lastSync     time.Time
	syncInterval time.Duration
}

type catalogStore interface {
	LoadCatalog(ctx context.Context) (map[string]CatalogSnapshot, error)
	SaveCatalog(ctx context.Context, scope string, payload map[string]any, fetchedAt int64, accountID string) error
	ClearCatalog(ctx context.Context) error
}

// CatalogSnapshot 是一条目录快照。
type CatalogSnapshot struct {
	FetchedAt int64
	Payload   map[string]any
	AccountID string
}

func NewCatalogCache(store catalogStore, ttl int64) *CatalogCache {
	if ttl < 60 {
		ttl = config.SecondsPerDay
	}
	cc := &CatalogCache{ttl: ttl, data: map[string]catalogSnapshot{}, syncInterval: time.Second, lastSync: time.Now()}
	if store != nil {
		cc.store = store
		if loaded, err := store.LoadCatalog(context.Background()); err == nil {
			for k, v := range loaded {
				cc.data[k] = catalogSnapshot{FetchedAt: v.FetchedAt, Payload: v.Payload, AccountID: v.AccountID}
			}
		}
	}
	return cc
}

type catalogSnapshot struct {
	FetchedAt int64
	Payload   map[string]any
	AccountID string
}

// SyncFromDB 对齐 model_catalog.py sync_from_db：其他 worker 更新或作废快照后，
// 按 scope->fetched_at 对比把本进程缓存整体对齐到数据库。
func (c *CatalogCache) SyncFromDB() {
	if c == nil || c.store == nil {
		return
	}
	loaded, err := c.store.LoadCatalog(context.Background())
	if err != nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(loaded) == len(c.data) {
		same := true
		for scope, snap := range c.data {
			remote, ok := loaded[scope]
			if !ok || remote.FetchedAt != snap.FetchedAt {
				same = false
				break
			}
		}
		if same {
			return
		}
	}
	next := make(map[string]catalogSnapshot, len(loaded))
	for k, v := range loaded {
		next[k] = catalogSnapshot{FetchedAt: v.FetchedAt, Payload: v.Payload, AccountID: v.AccountID}
	}
	c.data = next
}

func (c *CatalogCache) maybeSyncFromDB() {
	if c == nil || c.store == nil {
		return
	}
	c.mu.Lock()
	interval := c.syncInterval
	if interval <= 0 {
		interval = time.Second
	}
	if time.Since(c.lastSync) < interval {
		c.mu.Unlock()
		return
	}
	c.lastSync = time.Now()
	c.mu.Unlock()
	c.SyncFromDB()
}

func (c *CatalogCache) Get(scope string) map[string]any {
	c.maybeSyncFromDB()
	c.mu.Lock()
	defer c.mu.Unlock()
	if snap, ok := c.data[scope]; ok {
		return snap.Payload
	}
	return nil
}

func (c *CatalogCache) FetchedAt(scope string) int64 {
	c.maybeSyncFromDB()
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.data[scope].FetchedAt
}

func (c *CatalogCache) Fresh(scope string) bool {
	c.maybeSyncFromDB()
	c.mu.Lock()
	defer c.mu.Unlock()
	snap, ok := c.data[scope]
	if !ok || snap.FetchedAt == 0 {
		return false
	}
	limit := c.ttl
	return time.Now().Unix()-snap.FetchedAt < limit
}

// SetTTL 热更新目录缓存有效期。
func (c *CatalogCache) SetTTL(ttl int64) {
	if c == nil {
		return
	}
	if ttl < 60 {
		ttl = config.SecondsPerDay
	}
	c.mu.Lock()
	c.ttl = ttl
	c.mu.Unlock()
}

func (c *CatalogCache) BeginRefresh() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.refreshing {
		return false
	}
	c.refreshing = true
	return true
}

func (c *CatalogCache) EndRefresh() {
	c.mu.Lock()
	c.refreshing = false
	c.mu.Unlock()
}

func (c *CatalogCache) Put(ctx context.Context, scope string, payload map[string]any, accountID string) {
	fetchedAt := time.Now().Unix()
	if v, ok := toInt(payload["fetched_at"]); ok && v > 0 {
		fetchedAt = int64(v)
	}
	c.mu.Lock()
	c.data[scope] = catalogSnapshot{FetchedAt: fetchedAt, Payload: payload, AccountID: accountID}
	c.lastSync = time.Now()
	c.mu.Unlock()
	if c.store != nil {
		_ = c.store.SaveCatalog(ctx, scope, payload, fetchedAt, accountID)
	}
}

func (c *CatalogCache) Invalidate(ctx context.Context) {
	c.mu.Lock()
	c.data = map[string]catalogSnapshot{}
	c.lastSync = time.Now()
	c.mu.Unlock()
	if c.store != nil {
		_ = c.store.ClearCatalog(ctx)
	}
}

func boolField(m map[string]any, key string) bool {
	b, _ := m[key].(bool)
	return b
}

func truncateStr(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	return s[:limit]
}
