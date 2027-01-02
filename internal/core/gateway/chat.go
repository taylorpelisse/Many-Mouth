package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/many-mouth/many-mouth/internal/core/convkey"
	"github.com/many-mouth/many-mouth/internal/core/egress"
	"github.com/many-mouth/many-mouth/internal/core/features"
	"github.com/many-mouth/many-mouth/internal/core/fingerprint"
	"github.com/many-mouth/many-mouth/internal/core/model"
	"github.com/many-mouth/many-mouth/internal/core/protocol"
	"github.com/many-mouth/many-mouth/internal/core/provider"
	reasoningmap "github.com/many-mouth/many-mouth/internal/core/reasoning"
)

type parseFunc func(r *http.Request, maxBytes int64) (*model.ChatRequest, error)

// chatOptions 携带协议适配层需要的额外参数。
type chatOptions struct {
	endpoint             string
	maxTokens            int
	previousResponseID   string
	customTools          []string
	parallelToolCalls    *bool
	storeResponses       bool
	deltaMessages        []model.Message
	apiKeyID             string
	resolved             *model.ResolvedModel
	conversationKey      string
	publicConversationID string
	channel              string
	transport            string
	clientName           string
	toolsUsed            bool
	explicitSession      bool
	conversationFamily   string
	afterCompaction      bool
	responseModel        string
	inputFloor           int
	contextWindow        int
	requestedReasoning   string
	truncated            bool
}

func (g *Gateway) handleChat(endpoint string, parse parseFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		g.metrics.RequestsTotal.Add(1)
		g.metrics.ChatRequests.Add(1)
		if r.Method != http.MethodPost {
			g.metrics.ErrorsTotal.Add(1)
			g.writeError(w, r, model.NewAPIError(http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed"))
			return
		}
		auth, apiErr := g.authorize(r)
		if apiErr != nil {
			g.metrics.ErrorsTotal.Add(1)
			g.writeError(w, r, apiErr)
			return
		}
		defer auth.ReleaseQuota()
		if !auth.allows("chat") {
			g.metrics.ErrorsTotal.Add(1)
			g.writeError(w, r, model.NewAPIError(http.StatusForbidden, "scope_denied", "api key scope denied"))
			return
		}
		var maxBytes int64
		if g.cfg != nil {
			maxBytes = g.cfg.MaxRequestBytes
		}
		req, err := parse(r, maxBytes)
		if err != nil {
			g.metrics.ErrorsTotal.Add(1)
			g.writeError(w, r, toAPIError(err, http.StatusBadRequest))
			return
		}
		if req == nil {
			g.metrics.ErrorsTotal.Add(1)
			g.writeError(w, r, model.NewAPIError(http.StatusBadRequest, "invalid_request", "invalid request body"))
			return
		}
		g.prepareAndServe(w, r, req, auth, chatOptions{endpoint: endpoint, apiKeyID: auth.KeyID, maxTokens: req.MaxTokens})
	}
}

// prepareAndServe 完成鉴权后的通用请求预处理与主链路。
func (g *Gateway) prepareAndServe(w http.ResponseWriter, r *http.Request, req *model.ChatRequest, auth *Auth, opts chatOptions) {
	stopActivity := g.trackRequestActivity(r.Context())
	defer stopActivity()
	if opts.endpoint == "" {
		opts.endpoint = "/v1/chat/completions"
	}
	if opts.apiKeyID == "" {
		opts.apiKeyID = auth.KeyID
	}
	if opts.parallelToolCalls == nil && req.ParallelToolCalls != nil {
		parallel := *req.ParallelToolCalls
		opts.parallelToolCalls = &parallel
	}
	opts.requestedReasoning = strings.TrimSpace(req.ReasoningEffort)
	// tool_choice 指向未声明工具时直接 400。
	if req.ToolChoice != nil && req.ToolChoice.Mode == "function" && strings.TrimSpace(req.ToolChoice.Name) != "" {
		declared := map[string]bool{}
		for _, tool := range req.Tools {
			if name := strings.TrimSpace(tool.Function.Name); name != "" {
				declared[name] = true
			}
		}
		if !declared[req.ToolChoice.Name] {
			g.metrics.ErrorsTotal.Add(1)
			g.writeError(w, r, model.NewAPIError(http.StatusBadRequest, "invalid_request",
				fmt.Sprintf("tool_choice references undeclared tool '%s'", req.ToolChoice.Name)))
			return
		}
	}
	// 内部 request_id 每次生成新值，不采用客户端传入的 X-Request-Id。
	req.RequestID = newRequestID()
	w.Header().Set("X-Request-Id", req.RequestID)
	req.ClientIP = g.clientIP(r)
	req.APIKeyID = auth.KeyID
	req.Headers = make(map[string]string, len(r.Header))
	for k := range r.Header {
		req.Headers[strings.ToLower(k)] = r.Header.Get(k)
	}
	started := time.Now()
	extras := parseRawExtras(req.RawBody)
	// 原始请求体只用于提取会话/账号等顶层字段，后续链路不再需要，尽早释放大请求体内存。
	req.RawBody = nil
	clientName := clientName(r)
	opts.clientName = clientName
	namespace := auth.KeyID
	if namespace == "" {
		namespace = auth.KeyName
	}
	conversationKey, explicitKey, explicitSessionID := g.conversationKey(req, r, namespace, extras)
	opts.conversationKey = conversationKey
	if explicitKey {
		opts.publicConversationID = explicitSessionID
	} else {
		opts.publicConversationID = conversationKey
	}
	req.ConversationID = conversationKey
	// 隐式会话：把网关计算会话键所用的 namespace / user 透传给后端，
	// 后端在第 1 轮拿到助手回复后用同一材料重算「完整键」并补写会话，使第 2 轮起能续聊。
	req.ConversationNamespace = namespace
	req.ConversationUser = extraString(extras, "user", "safety_identifier")
	opts.explicitSession = explicitKey
	opts.conversationFamily = g.conversationFamily(req, r, namespace, extras)
	req.ConversationFamily = opts.conversationFamily
	req.ImageScope = imageScope(conversationKey, explicitKey, req.ClientIP)
	requestedAccount := requestedAccountID(r, extras)
	originalModel := strings.TrimSpace(req.Model)
	opts.responseModel = originalModel
	prov, providerID, modelID, apiErr := g.resolveProvider(req.Model)
	if apiErr != nil {
		g.metrics.ErrorsTotal.Add(1)
		g.writeError(w, r, apiErr)
		return
	}
	ctx := r.Context()
	applyAlias := func() {
		// 全局别名：请求名命中别名时按目标重新路由（目标可指向任一后端）
		alias := features.Resolve(originalModel)
		if alias == "" {
			alias = features.Resolve(modelID)
		}
		if alias == "" {
			return
		}
		// 目标带明确的后端前缀时按目标重新路由，否则留在当前后端
		if g.hasProviderPrefix(alias) {
			if tprov, tpid, tmodel, terr := g.resolveProvider(alias); terr == nil {
				prov, providerID, modelID = tprov, tpid, tmodel
			}
		} else {
			modelID = trimProviderPrefix(providerID, alias)
		}
	}
	var resolved *model.ResolvedModel
	cp, isCatalog := prov.(provider.CatalogProvider)
	if !isCatalog {
		applyAlias()
		// 别名重路由可能切到实现 CatalogProvider 的后端
		cp, isCatalog = prov.(provider.CatalogProvider)
	}
	var catalog map[string]any
	if isCatalog {
		catalog = cp.Catalog(ctx)
		if catalog != nil {
			if groups, _ := catalog["groups"].(map[string]any); len(groups) == 0 {
				catalog = nil
			}
		}
		if catalog != nil {
			resolved = resolveCatalogModel(cp, catalog, modelID, true)
		}
		// 真实模型名优先；目录里解析不到时按全局别名兜底，目标可指向任一后端
		if resolved == nil {
			if target := features.Resolve(modelID); target != "" {
				if tprov, tpid, tmodel, terr := g.resolveProvider(target); terr == nil {
					if tpid != providerID {
						prov, providerID, modelID = tprov, tpid, tmodel
						catalog = nil
						if nextCP, ok := prov.(provider.CatalogProvider); ok {
							catalog = nextCP.Catalog(ctx)
							if catalog != nil {
								if groups, _ := catalog["groups"].(map[string]any); len(groups) == 0 {
									catalog = nil
								}
							}
							if catalog != nil {
								resolved = resolveCatalogModel(nextCP, catalog, modelID, true)
							}
						}
					} else if catalog == nil {
						modelID = tmodel
					} else if again := resolveCatalogModel(cp, catalog, tmodel, true); again != nil {
						resolved = again
					}
				}
			}
		}
	}
	if !auth.backendAllowed(providerID) {
		g.metrics.ErrorsTotal.Add(1)
		g.writeError(w, r, model.NewAPIError(http.StatusForbidden, "backend_not_allowed",
			"api key is restricted to "+auth.ServiceBackend+" backend"))
		return
	}
	if catalog != nil && resolved == nil {
		detail := fmt.Sprintf("model '%s' is not available; GET /v1/models lists the models this key can use", modelID)
		g.metrics.ErrorsTotal.Add(1)
		g.writeError(w, r, model.NewAPIError(http.StatusNotFound, "model_not_found", detail))
		g.recordUsage(usageRecord{
			RequestID: req.RequestID, APIKeyID: auth.KeyID, Provider: providerID, Model: modelID,
			Endpoint: opts.endpoint, Status: http.StatusNotFound, LatencyMS: int(time.Since(started).Milliseconds()),
			Error: detail, SourceIP: req.ClientIP, Client: clientName, ConversationKey: conversationKey,
			Reasoning: req.ReasoningEffort, ToolsUsed: len(req.Tools) > 0,
		})
		return
	}
	if resolved != nil {
		// Auto 类模型（auto / ide-auto 等）没有具体 ConfigName，保留原始模型名交给 provider 解析；
		// 否则会拼出 "ide-" 这类残名导致二次解析 404。
		if strings.TrimSpace(resolved.ConfigName) != "" {
			canonical := resolved.Channel + "-" + resolved.ConfigName
			if strings.HasSuffix(strings.ToLower(resolved.ModelName), "__max") {
				canonical += "__max"
			}
			req.Model = canonical
		}
		opts.resolved = resolved
		if req.ReasoningEffort != "" {
			if g.cfg != nil && g.cfg.ReasoningMapping {
				req.ReasoningEffort = reasoningmap.ToNative(providerID, req.ReasoningEffort)
			}
			if reasoning, ok := resolved.Entry["reasoning"].(map[string]any); ok && anyBool(reasoning["supported"]) {
				levels := anyStrings(reasoning["levels"])
				if len(levels) > 0 {
					req.ReasoningEffort = nearestReasoningLevel(req.ReasoningEffort, levels, anyString(reasoning["default"]))
				}
			}
		}
	} else {
		req.Model = modelID
		if req.ReasoningEffort != "" && g.cfg != nil && g.cfg.ReasoningMapping {
			req.ReasoningEffort = reasoningmap.ToNative(providerID, req.ReasoningEffort)
		}
	}
	req.Provider = providerID
	// 请求指纹清洗按最终选中的后端取开关与规则：Trae/Xhx 走基础内置与自定义，Buddy 额外带系统维护的增强规则。
	if fingerprint.EnabledFor(providerID) {
		req = cleanRequestFingerprint(req, providerID)
	}
	if opts.resolved != nil {
		opts.contextWindow = modelContextWindow(opts.resolved.Entry)
	}
	if providerID != "trae" {
		// 非 trae provider 保留去前缀后的模型名；trae 回显客户端原始模型名
		opts.responseModel = req.Model
	}
	opts.inputFloor = requestInputFloor(req)
	// 计算通道标记：Trae 非 web 请求固定走原生通道（transport 为 native），web 模型走 web。
	transport := "raw"
	channel := "text"
	if opts.resolved != nil && opts.resolved.Web {
		transport, channel = "web", "web"
	} else if providerID == "trae" {
		transport, channel = "native", "v3"
	}
	opts.transport = transport
	opts.channel = channel
	opts.toolsUsed = len(req.Tools) > 0
	doneInflight := trackInflightModel(req.RequestID, providerID, req.Model)
	defer doneInflight()
	g.serveChat(w, r, req, prov, providerID, auth, opts, started, requestedAccount)
}

// hasProviderPrefix 判断模型名是否带已注册后端的路由前缀（provider/ 或 provider-）。
func (g *Gateway) hasProviderPrefix(name string) bool {
	if g.reg == nil {
		return false
	}
	for _, p := range g.reg.List() {
		pid := p.ID()
		if strings.HasPrefix(name, pid+"/") || strings.HasPrefix(name, pid+"-") {
			return true
		}
	}
	return false
}

// trimProviderPrefix 去掉别名目标里带的 provider- / provider/ 前缀，
// 管理员从管理接口的模型列表复制目标时通常会带上这层前缀。
func trimProviderPrefix(providerID, target string) string {
	target = strings.TrimSpace(target)
	for _, sep := range []string{"/", "-"} {
		prefix := providerID + sep
		if strings.HasPrefix(target, prefix) && len(target) > len(prefix) {
			return strings.TrimPrefix(target, prefix)
		}
	}
	return target
}

// allowedAccountsForProvider 把 Key 的账号绑定过滤成适用于当前后端的账号。
// 绑定列表是跨后端的扁平列表：属于其他后端的 ID 会被跳过；属于当前后端的
// 账号保留（包括已删除的 ID，保持失败闭合）；全部被跳过后视为本后端未绑定。
func (g *Gateway) allowedAccountsForProvider(ctx context.Context, providerID string, ids []string) []string {
	if len(ids) == 0 || g.db == nil || g.db.Read() == nil {
		return ids
	}
	queries := map[string]string{
		"trae":  "SELECT id FROM accounts WHERE id = ?",
		"xhx":   "SELECT uid FROM xhx_accounts WHERE uid = ?",
		"buddy": "SELECT id FROM buddy_accounts WHERE id = ?",
	}
	own, ok := queries[providerID]
	if !ok {
		return ids
	}
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		if _, err := queryRowMap(g.db.Read(), own, id); err == nil {
			out = append(out, id)
			continue
		}
		foreign := false
		for other, query := range queries {
			if other == providerID {
				continue
			}
			if _, err := queryRowMap(g.db.Read(), query, id); err == nil {
				foreign = true
				break
			}
		}
		if !foreign {
			out = append(out, id)
		}
	}
	return out
}

func (g *Gateway) serveChat(
	w http.ResponseWriter,
	r *http.Request,
	req *model.ChatRequest,
	prov provider.Provider,
	providerID string,
	auth *Auth,
	opts chatOptions,
	started time.Time,
	requestedAccount string,
) {
	// Trae 工具调用靠 prompt 驱动：未声明工具时忽略 tool_choice（避免 required 触发上游 502），
	// 带工具结果的轮次不再强制调用工具（但用户显式 tool_choice:none 必须保留）。
	// 标准 OpenAI 兼容后端（xhx/buddy）不改写客户端的 tool_choice。
	if providerID == "trae" {
		if len(req.Tools) == 0 {
			req.ToolChoice = nil
		}
		for _, msg := range req.Messages {
			if msg.Role == model.RoleTool {
				if req.ToolChoice != nil && req.ToolChoice.Mode != "none" {
					req.ToolChoice = nil
				}
				break
			}
		}
	}
	basePolicy := model.PickPolicy{
		APIKeyID:        auth.KeyID,
		PoolID:          auth.poolForProvider(providerID),
		ConversationKey: opts.conversationKey,
		Model:           req.Model,
	}
	// 账号绑定（allowed_accounts）按后端过滤：其他后端的账号 ID 不参与本后端选号，
	// 若一个都没匹配到则视为本后端未绑定。
	basePolicy.AllowedAccounts = g.allowedAccountsForProvider(r.Context(), providerID, auth.AllowedAccounts)
	if requestedAccount != "" {
		// 显式指定账号（测试台/排障）覆盖 Key 的账号池与白名单绑定。
		basePolicy.PoolID = ""
		basePolicy.AllowedAccounts = []string{requestedAccount}
	}
	failovers := 0
	if g.cfg != nil {
		if g.cfg.AccountFailoverLimit >= 0 {
			failovers = g.cfg.AccountFailoverLimit
		} else {
			// 未显式配置时按账号池账号数 - 1 自动计算。
			failovers = max(g.db.AccountPoolSize(r.Context())-1, 0)
		}
	}
	maxAttempts := failovers + 1
	if requestedAccount != "" {
		maxAttempts = 1
	}
	exclude := make([]string, 0, maxAttempts)
	var lastErr error
	lastAccountID := ""
	attempts := 0
	detachedTries := 0
	emptyRetries := 0
	const detachedLimit = 10
	refreshed := map[string]bool{}
	// 流式请求在换号重试期间提前进入 SSE 并以心跳保活，避免客户端长时间收不到数据而报错。
	respW := w
	var hb *sseHeartbeatWriter
	activateHeartbeat := func() {}
	stopHeartbeat := func() {}
	if req.Stream && (g.cfg == nil || g.cfg.StreamHeartbeatFailover) {
		hb = newSSEHeartbeatWriter(w)
		respW = hb
		active := make(chan struct{})
		var activateOnce sync.Once
		activateHeartbeat = func() {
			activateOnce.Do(func() {
				hb.Ping()
				close(active)
			})
		}
		stop := make(chan struct{})
		done := make(chan struct{})
		go func() {
			defer close(done)
			ticker := time.NewTicker(g.heartbeatInterval())
			defer ticker.Stop()
			activeCh := active
			activated := false
			for {
				select {
				case <-stop:
					return
				case <-r.Context().Done():
					return
				case <-activeCh:
					activated = true
					activeCh = nil
				case <-ticker.C:
					if activated {
						hb.Ping()
					}
				}
			}
		}()
		var stopOnce sync.Once
		stopHeartbeat = func() {
			stopOnce.Do(func() {
				hb.Stop()
				close(stop)
				<-done
			})
		}
		defer stopHeartbeat()
	}
attemptLoop:
	for attempts < maxAttempts {
		attempts++
		if attempts > 1 {
			activateHeartbeat()
		}
		policy := basePolicy
		policy.ExcludeAccounts = append([]string(nil), exclude...)
		acct, err := prov.PickAccount(r.Context(), req, policy)
		if err != nil {
			if lastErr == nil {
				lastErr = err
			}
			break
		}
		if acct == nil || acct.ID == "" {
			lastErr = model.NewAPIError(http.StatusServiceUnavailable, "no_account", "no active account")
			break
		}
		lastAccountID = acct.ID
		// 4031 摘除的账号直接跳过。
		if isModelDetached(acct.ID, req.Model) {
			prov.ReleaseAccount(acct.ID)
			exclude = append(exclude, acct.ID)
			lastErr = model.NewAPIError(http.StatusServiceUnavailable, "model_detached", "model detached on account")
			if maxAttempts < detachedLimit {
				maxAttempts = min(detachedLimit, attempts+1)
			}
			continue attemptLoop
		}
	accountLoop:
		for {
			acctCtx := egress.WithAccount(r.Context(), providerID, acct.ID)
			stream, err := prov.OpenChat(acctCtx, req, acct)
			if err != nil {
				if egress.IsUnavailable(err) {
					// 绑定的网络出口异常：不回退直连、不换号、不冷却账号，直接报错。
					prov.ReleaseAccount(acct.ID)
					lastErr = model.NewAPIError(http.StatusBadGateway, "network_egress_unavailable", err.Error())
					break attemptLoop
				}
				if isAuthStatus(errorStatus(err)) && !refreshed[acct.ID] {
					refreshed[acct.ID] = true
					if g.refreshAccountToken(egress.WithAccount(r.Context(), providerID, acct.ID), prov, acct.ID) {
						continue accountLoop
					}
				}
				exclude = append(exclude, acct.ID)
				lastErr = err
				if providerID == "buddy" {
					if until, ok := buddyModelRateLimitUntil(err); ok {
						noteModelDetachedUntil(acct.ID, req.Model, until)
						detachedTries++
						if detachedTries < detachedLimit {
							maxAttempts = max(maxAttempts, min(detachedLimit, attempts+1))
						}
						prov.ReleaseAccount(acct.ID)
						continue attemptLoop
					}
				}
				if isDetachedCode(err) || isDetachedAPIError(err) {
					noteModelDetached(acct.ID, req.Model)
					detachedTries++
					if detachedTries < detachedLimit {
						maxAttempts = max(maxAttempts, min(detachedLimit, attempts+1))
					}
					prov.ReleaseAccount(acct.ID)
					continue attemptLoop
				}
				if isModelLevelFailureCode(errorCode(err)) {
					// 账号×模型级不可用（4023/1005）：换号重试，不冷却账号。
					prov.ReleaseAccount(acct.ID)
					continue attemptLoop
				}
				g.reportErrorFailure(prov, acct.ID, req.Model, err)
				prov.ReleaseAccount(acct.ID)
				if !shouldFailoverErr(err) {
					break attemptLoop
				}
				continue attemptLoop
			}
			if stream == nil {
				failErr := errors.New("provider returned nil stream")
				prov.ReportFailure(acct.ID, failErr)
				prov.ReleaseAccount(acct.ID)
				exclude = append(exclude, acct.ID)
				lastErr = failErr
				continue attemptLoop
			}
			hint := ""
			if hs, ok := stream.(interface{ ChannelHint() string }); ok {
				hint = hs.ChannelHint()
			}
			stream = newPostProcessStream(req, stream, g.cfg)
			if hint != "" {
				opts.channel = hint
				switch hint {
				case "v3", "v5":
					opts.transport = "native"
				case "web":
					opts.transport = "web"
				case "text":
					opts.transport = "raw"
				}
			}
			if ac, ok := stream.(interface{ AfterCompaction() bool }); ok {
				opts.afterCompaction = ac.AfterCompaction()
			}
			buffered, ok, preErr := g.preflightStream(r.Context(), stream, g.firstTokenTimeout())
			if preErr != nil {
				_ = stream.Close()
				lastErr = preErr
				if isAuthStatus(preErr.Status) && !refreshed[acct.ID] {
					refreshed[acct.ID] = true
					if g.refreshAccountToken(egress.WithAccount(r.Context(), providerID, acct.ID), prov, acct.ID) {
						continue accountLoop
					}
				}
				prov.ReleaseAccount(acct.ID)
				exclude = append(exclude, acct.ID)
				if providerID == "buddy" {
					if until, ok := buddyModelRateLimitUntil(preErr); ok {
						noteModelDetachedUntil(acct.ID, req.Model, until)
						detachedTries++
						if detachedTries < detachedLimit {
							maxAttempts = max(maxAttempts, min(detachedLimit, attempts+1))
						}
						continue attemptLoop
					}
				}
				if preErr.Code == "4031" || isDetachedCode(preErr) || isDetachedAPIError(preErr) {
					noteModelDetached(acct.ID, req.Model)
					detachedTries++
					if detachedTries < detachedLimit {
						maxAttempts = max(maxAttempts, min(detachedLimit, attempts+1))
					}
					continue attemptLoop
				}
				if isModelLevelFailureCode(preErr.Code) {
					// 账号×模型级不可用（4023/1005）：换号重试，不冷却账号，也不缓存为本账号不可用。
					continue attemptLoop
				}
				if isModelOutputFaultCode(preErr) {
					// 预检阶段模型输出类错误：按空响应换号重试，不冷却账号；
					// 没有其他账号时保留原始错误信息。
					emptyRetries++
					if requestedAccount != "" || emptyRetries > 1 {
						break attemptLoop
					}
					maxAttempts = max(maxAttempts, attempts+1)
					continue attemptLoop
				}
				g.reportAccountFailure(prov, acct.ID, req.Model, preErr)
				if !shouldFailoverAPI(preErr) {
					break attemptLoop
				}
				continue attemptLoop
			}
			if !ok {
				_ = stream.Close()
				prov.ReleaseAccount(acct.ID)
				lastErr = model.NewAPIError(http.StatusBadGateway, "empty_response", "upstream returned an empty response")
				emptyRetries++
				if requestedAccount == "" {
					exclude = append(exclude, acct.ID)
				}
				if emptyRetries > 1 {
					break attemptLoop
				}
				maxAttempts = max(maxAttempts, attempts+1)
				continue attemptLoop
			}
			// 首个载荷事件已拿到，后续不能再换号。
			firstEv := buffered[0]
			// preflight 后重新读取通道提示并同步 transport/channel。
			latestHint := ""
			if hs, ok := stream.(interface{ ChannelHint() string }); ok {
				latestHint = hs.ChannelHint()
			}
			if latestHint != hint {
				hint = latestHint
				if hint != "" {
					opts.channel = hint
					switch hint {
					case "v3", "v5":
						opts.transport = "native"
					case "web":
						opts.transport = "web"
					case "text":
						opts.transport = "raw"
					}
				}
			}
			stream = &prefixedStream{buffered: buffered[1:], inner: stream}
			if req.Stream && g.cfg != nil && g.cfg.StreamSmooth {
				stream = newStreamSmoothStream(r.Context(), stream)
			}
			if ac, ok := stream.(interface{ AfterCompaction() bool }); ok {
				opts.afterCompaction = ac.AfterCompaction()
			}
			stopHeartbeat()
			g.setResponseHeaders(respW, req, providerID, acct.ID, attempts, opts)
			if req.Stream {
				g.streamResponse(respW, r, req, prov, providerID, acct, stream, firstEv, started, auth, opts, attempts)
			} else {
				g.nonStreamResponse(respW, r, req, prov, acct, stream, firstEv, started, auth, opts, attempts)
			}
			return
		}
	}
	apiErr := toAPIError(lastErr, http.StatusServiceUnavailable)
	if lastErr == nil {
		apiErr = model.NewAPIError(http.StatusServiceUnavailable, "no_account", "all accounts failed")
	}
	g.metrics.ErrorsTotal.Add(1)
	stopHeartbeat()
	if hb != nil && hb.Committed() {
		g.writeStreamError(hb, req, opts, apiErr)
	} else {
		g.writeError(w, r, apiErr)
	}
	g.recordUsage(usageRecord{
		RequestID: req.RequestID, APIKeyID: auth.KeyID, AccountID: lastAccountID, Provider: req.Provider,
		Model:    opts.responseModel,
		Endpoint: opts.endpoint, Status: apiErr.Status,
		LatencyMS: int(time.Since(started).Milliseconds()), Error: apiErr.Message,
		SourceIP: req.ClientIP, Client: opts.clientName, Reasoning: req.ReasoningEffort,
		ConversationKey: opts.conversationKey, ToolsUsed: opts.toolsUsed, Transport: opts.transport,
	})
}

func (g *Gateway) setResponseHeaders(w http.ResponseWriter, req *model.ChatRequest, providerID, accountID string, attempts int, opts chatOptions) {
	h := w.Header()
	h.Set("X-Request-Id", req.RequestID)
	h.Set("X-Trae-Account-Id", accountID)
	h.Set("X-Trae-Provider", providerID)
	h.Set("X-Trae-Failover", boolString(attempts > 1))
	h.Set("X-Trae-Channel", opts.channel)
	// 隐式会话下这里的值就是网关实际使用的会话键：第 1 轮为不含助手回复的临时键，
	// 第 2 轮起为含首条助手回复的完整键（两者不同，第 1 轮完成后后端会同时在完整键下落一份会话）。
	h.Set("X-Trae-Conversation-Id", opts.publicConversationID)
	h.Set("X-Trae-Session-Id", sessionHeaderID(accountID, opts))
	h.Set("X-Trae-After-Compaction", boolString(opts.afterCompaction))
	if opts.resolved != nil {
		h.Set("X-Trae-Model", opts.resolved.ConfigName)
		h.Set("X-Trae-Provider-Model", opts.resolved.ModelName)
		h.Set("X-Trae-Max-Mode", boolString(opts.resolved.MaxModeApplied))
	}
}

func boolString(v bool) string {
	if v {
		return "1"
	}
	return "0"
}

// sessionHeaderID 计算 X-Trae-Session-Id：显式会话回显外部 ID，否则按账号+会话键派生。
func sessionHeaderID(accountID string, opts chatOptions) string {
	if opts.explicitSession {
		return opts.publicConversationID
	}
	material := strings.Join([]string{"trae-mouth-session:" + accountID + "\x1f" + opts.conversationKey}, "")
	return uuid5(namespaceURL, material)
}

func (g *Gateway) firstTokenTimeout() time.Duration {
	sec := 120
	if g.cfg != nil && g.cfg.FirstTokenTimeout > 0 {
		sec = g.cfg.FirstTokenTimeout
	}
	return time.Duration(sec) * time.Second
}

func (g *Gateway) heartbeatInterval() time.Duration {
	sec := 15
	if g.cfg != nil && g.cfg.StreamHeartbeat > 0 {
		sec = g.cfg.StreamHeartbeat
	}
	if sec < 1 {
		sec = 1
	}
	return time.Duration(sec) * time.Second
}

// --- 会话键 / 指纹 ---

// rawExtrasFields 是网关从原始请求体提取的全部顶层字段。
// 用结构体解码可以让 encoding/json 跳过 messages 等嵌套大字段而不逐个分配对象。
type rawExtrasFields struct {
	ConversationID      string `json:"conversation_id"`
	ConversationIDCamel string `json:"conversationId"`
	SessionID           string `json:"session_id"`
	SessionIDCamel      string `json:"sessionId"`
	PromptCacheKey      string `json:"prompt_cache_key"`
	PromptCacheKeyCamel string `json:"promptCacheKey"`
	User                string `json:"user"`
	SafetyIdentifier    string `json:"safety_identifier"`
	AccountID           string `json:"account_id"`
	AccountIDCamel      string `json:"accountId"`
	PreviousResponseID  string `json:"previous_response_id"`
	Store               *bool  `json:"store"`
	ParallelToolCalls   *bool  `json:"parallel_tool_calls"`
}

func parseRawExtras(raw []byte) map[string]any {
	out := map[string]any{}
	if len(raw) == 0 {
		return out
	}
	var fields rawExtrasFields
	if json.Unmarshal(raw, &fields) != nil {
		// 单个字段类型不符时回退到完整 map 解码，避免其他合法顶层字段一起丢失。
		var parsed map[string]any
		if json.Unmarshal(raw, &parsed) == nil && parsed != nil {
			return parsed
		}
		return out
	}
	setString := func(key, value string) {
		if value != "" {
			out[key] = value
		}
	}
	setString("conversation_id", fields.ConversationID)
	setString("conversationId", fields.ConversationIDCamel)
	setString("session_id", fields.SessionID)
	setString("sessionId", fields.SessionIDCamel)
	setString("prompt_cache_key", fields.PromptCacheKey)
	setString("promptCacheKey", fields.PromptCacheKeyCamel)
	setString("user", fields.User)
	setString("safety_identifier", fields.SafetyIdentifier)
	setString("account_id", fields.AccountID)
	setString("accountId", fields.AccountIDCamel)
	setString("previous_response_id", fields.PreviousResponseID)
	if fields.Store != nil {
		out["store"] = *fields.Store
	}
	if fields.ParallelToolCalls != nil {
		out["parallel_tool_calls"] = *fields.ParallelToolCalls
	}
	return out
}

func extraString(extras map[string]any, keys ...string) string {
	for _, key := range keys {
		if v, ok := extras[key].(string); ok && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func headerValue(r *http.Request, names ...string) string {
	if r == nil {
		return ""
	}
	for _, name := range names {
		if v := strings.TrimSpace(r.Header.Get(name)); v != "" {
			return v
		}
	}
	return ""
}

func explicitConversationValue(req *model.ChatRequest, r *http.Request, extras map[string]any) string {
	if v := headerValue(r, "x-conversation-id", "x-session-id", "x-trae-session-id", "x-prompt-cache-key"); v != "" {
		return v
	}
	if v := extraString(extras, "conversation_id", "conversationId", "session_id", "sessionId", "prompt_cache_key", "promptCacheKey"); v != "" {
		return v
	}
	if req != nil && req.Metadata != nil {
		for _, key := range []string{"conversation_id", "session_id", "prompt_cache_key"} {
			if v, ok := req.Metadata[key].(string); ok && strings.TrimSpace(v) != "" {
				return strings.TrimSpace(v)
			}
		}
	}
	return ""
}

// cleanRequestFingerprint 在上游转发前按后端改写客户端指纹。
// Trae/Xhx 沿用基础范围（system/developer 正文、工具描述与 schema）；Buddy 还覆盖所有角色正文、
// 思维链、工具调用参数，并清洗 assistant/思维链里复述的注入身份句。
func cleanRequestFingerprint(req *model.ChatRequest, provider string) *model.ChatRequest {
	if req == nil {
		return nil
	}
	rewrite := fingerprint.NewTextRewriter(provider)
	scope := fingerprint.ScopeFor(provider)
	changed := false
	copyReq := *req
	copyReq.Messages = make([]model.Message, len(req.Messages))
	for i, msg := range req.Messages {
		copyMsg := msg
		role := strings.ToLower(string(msg.Role))
		processContent := scope.AllMessages || role == "system" || role == "developer"
		if processContent && len(msg.Content) > 0 {
			content := make([]model.ContentPart, len(msg.Content))
			for j, part := range msg.Content {
				copyPart := part
				if part.Type == "text" || part.Type == "input_text" || part.Type == "" {
					text := rewrite(part.Text)
					if scope.ScrubAssistantIdentity && role == "assistant" {
						text = fingerprint.ScrubInjectedIdentity(text)
					}
					if text != part.Text {
						copyPart.Text = text
						changed = true
					}
				}
				content[j] = copyPart
			}
			copyMsg.Content = content
		}
		if scope.AllMessages {
			if msg.Reasoning != "" {
				reasoning := rewrite(msg.Reasoning)
				if scope.ScrubAssistantIdentity {
					reasoning = fingerprint.ScrubInjectedIdentity(reasoning)
				}
				if reasoning != msg.Reasoning {
					copyMsg.Reasoning = reasoning
					changed = true
				}
			}
			if len(msg.ToolCalls) > 0 {
				calls := make([]model.ToolCall, len(msg.ToolCalls))
				for j, tc := range msg.ToolCalls {
					copyTC := tc
					if tc.Function.Arguments != "" {
						args := rewrite(tc.Function.Arguments)
						if args != tc.Function.Arguments {
							copyTC.Function.Arguments = args
							changed = true
						}
					}
					calls[j] = copyTC
				}
				copyMsg.ToolCalls = calls
			}
		}
		copyReq.Messages[i] = copyMsg
	}
	copyReq.Tools = make([]model.Tool, len(req.Tools))
	for i, tool := range req.Tools {
		copyTool := tool
		desc := rewrite(tool.Function.Description)
		if desc != tool.Function.Description {
			copyTool.Function.Description = desc
			changed = true
		}
		if len(tool.Function.Parameters) > 0 {
			var schema any
			if json.Unmarshal(tool.Function.Parameters, &schema) == nil {
				if rewriteFingerprintSchema(schema, rewrite) {
					if raw, err := json.Marshal(schema); err == nil {
						copyTool.Function.Parameters = raw
						changed = true
					}
				}
			}
		}
		copyReq.Tools[i] = copyTool
	}
	if !changed {
		return req
	}
	return &copyReq
}

func rewriteFingerprintSchema(node any, rewrite func(string) string) bool {
	changed := false
	switch v := node.(type) {
	case map[string]any:
		if desc, ok := v["description"].(string); ok {
			rewritten := rewrite(desc)
			if rewritten != desc {
				v["description"] = rewritten
				changed = true
			}
		}
		for _, child := range v {
			if rewriteFingerprintSchema(child, rewrite) {
				changed = true
			}
		}
	case []any:
		for _, child := range v {
			if rewriteFingerprintSchema(child, rewrite) {
				changed = true
			}
		}
	}
	return changed
}

// firstConversationTexts 返回首条用户消息与首条系统消息文本（供会话族键等仍需 system 文本的调用方使用）。
func firstConversationTexts(req *model.ChatRequest) (string, string) {
	firstUser, _, systemText := convkey.FirstTexts(req.Messages)
	return firstUser, systemText
}

// conversationKey 计算本次请求的会话键：
//   - 显式会话（X-Conversation-Id / conversation_id / session_id / prompt_cache_key）按 namespace 作用域派生，保持不变；
//   - 隐式会话 = namespace + user + 首条用户消息 + 首条助手回复（不再包含模型名，切换模型仍可续聊）。
//     第 1 轮请求尚无助手回复，得到的是「临时键」；第 1 轮完成后 Trae 后端会按完整材料再落一份会话，
//     使第 2 轮起（历史已含助手回复）算出的完整键能接上同一服务端会话。
func (g *Gateway) conversationKey(req *model.ChatRequest, r *http.Request, namespace string, extras map[string]any) (string, bool, string) {
	if v := explicitConversationValue(req, r, extras); v != "" {
		if scoped, external := explicitSessionKey(v, namespace); scoped != "" {
			return scoped, true, external
		}
	}
	userKey := extraString(extras, "user", "safety_identifier")
	return convkey.MaterialFromMessages(namespace, userKey, req.Messages).Key(), false, ""
}

// conversationFamily 是跨模型的会话族键（用于会话分组 / 跨模型续聊列表），不包含模型名：
// namespace + user + 首条用户消息（+ 无用户消息时退回 system 文本）。
// 族键不含首条助手回复，这样同一对话的临时键与完整键都归入同一族。
func (g *Gateway) conversationFamily(req *model.ChatRequest, r *http.Request, namespace string, extras map[string]any) string {
	if v := explicitConversationValue(req, r, extras); v != "" {
		if scoped, _ := explicitSessionKey(v, namespace); scoped != "" {
			return "explicit:" + scoped
		}
	}
	firstUser, systemText := firstConversationTexts(req)
	userKey := extraString(extras, "user", "safety_identifier")
	fallbackSystem := ""
	if firstUser == "" {
		fallbackSystem = systemText
	}
	material := strings.Join([]string{
		"trae-mouth-conversation-family-v1", namespace, userKey, firstUser, fallbackSystem,
	}, "\x1f")
	return uuid5(namespaceURL, material)
}

func imageScope(conversationKey string, explicit bool, clientIP string) string {
	if explicit || clientIP == "" {
		return conversationKey
	}
	sum := sha256.Sum256([]byte("trae-mouth-image-v1\x1f" + conversationKey + "\x1f" + clientIP))
	return hex.EncodeToString(sum[:])
}

func requestedAccountID(r *http.Request, extras map[string]any) string {
	if v := headerValue(r, "x-account-id", "x-trae-account-id"); v != "" {
		return v
	}
	return extraString(extras, "account_id", "accountId")
}

func clientName(r *http.Request) string {
	if r == nil {
		return "api"
	}
	if v := strings.TrimSpace(r.Header.Get("x-trae-client")); v != "" {
		return v
	}
	if v := strings.TrimSpace(r.Header.Get("x-client-name")); v != "" {
		return v
	}
	return "api"
}

// --- 响应输出 ---

var (
	streamFlushBytes    = 4096
	streamFlushInterval = 16 * time.Millisecond
)

// sseHeartbeatWriter 允许在正式响应写出前提前提交 SSE 响应并发送注释心跳，
// 用于换号重试期间保活连接；提交后后续写入沿用同一个 SSE 响应。
type sseHeartbeatWriter struct {
	mu        sync.Mutex
	w         http.ResponseWriter
	flusher   http.Flusher
	committed bool
	stopped   bool
}

func newSSEHeartbeatWriter(w http.ResponseWriter) *sseHeartbeatWriter {
	flusher, _ := w.(http.Flusher)
	return &sseHeartbeatWriter{w: w, flusher: flusher}
}

func (h *sseHeartbeatWriter) Header() http.Header { return h.w.Header() }

func (h *sseHeartbeatWriter) WriteHeader(status int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.committed {
		return
	}
	h.committed = true
	h.w.WriteHeader(status)
}

func (h *sseHeartbeatWriter) Write(p []byte) (int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.committed {
		h.committed = true
		h.w.WriteHeader(http.StatusOK)
	}
	return h.w.Write(p)
}

func (h *sseHeartbeatWriter) Flush() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.flusher != nil {
		h.flusher.Flush()
	}
}

// Ping 在首次调用时提交 SSE 响应头，随后写入注释心跳并立即 Flush。
func (h *sseHeartbeatWriter) Ping() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stopped {
		return
	}
	if !h.committed {
		header := h.w.Header()
		header.Set("Content-Type", "text/event-stream; charset=utf-8")
		header.Set("Cache-Control", "no-cache")
		header.Set("Connection", "keep-alive")
		header.Set("X-Accel-Buffering", "no")
		h.committed = true
		h.w.WriteHeader(http.StatusOK)
	}
	_, _ = h.w.Write([]byte(": ping\n\n"))
	if h.flusher != nil {
		h.flusher.Flush()
	}
}

func (h *sseHeartbeatWriter) Stop() {
	h.mu.Lock()
	h.stopped = true
	h.mu.Unlock()
}

func (h *sseHeartbeatWriter) Committed() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.committed
}

// writeStreamError 在已经提交 SSE 响应后，用协议对应的错误事件收尾。
func (g *Gateway) writeStreamError(w http.ResponseWriter, req *model.ChatRequest, opts chatOptions, apiErr *model.APIError) {
	enc := newStreamEncoder(req, opts)
	if b, err := enc.Encode(model.ChatEvent{Type: model.EventError, Err: apiErr}); err == nil {
		_, _ = w.Write(b)
	}
	if b, err := enc.Finish(); err == nil {
		_, _ = w.Write(b)
	}
	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}
}

func (g *Gateway) streamResponse(
	w http.ResponseWriter,
	r *http.Request,
	req *model.ChatRequest,
	prov provider.Provider,
	providerID string,
	acct *model.AccountRef,
	stream model.ChatStream,
	firstEv model.ChatEvent,
	started time.Time,
	auth *Auth,
	opts chatOptions,
	attempts int,
) {
	enc := newStreamEncoder(req, opts)
	var respResult protocol.ResponsesStreamResult
	if rr, ok := enc.(protocol.ResponsesStreamResult); ok {
		respResult = rr
	}
	header := w.Header()
	header.Set("Content-Type", "text/event-stream; charset=utf-8")
	header.Set("Cache-Control", "no-cache")
	header.Set("Connection", "keep-alive")
	header.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)

	firstTokenMS := 0
	contentFlushed := false
	// 首个可见内容事件立即写出并 Flush；后续事件按 4KB 或 16ms 批量 Flush，
	// 避免每个 token 事件一次 syscall，同时不增加首字延迟。
	// heartbeat ping 单独 flush，不得污染首字时间或阻止后续真正首 token 立即 flush。
	var pending []byte
	pendingContent := false
	var flushTimer *time.Timer
	var flushC <-chan time.Time
	stopFlushTimer := func() {
		if flushTimer != nil {
			flushTimer.Stop()
			flushTimer = nil
			flushC = nil
		}
	}
	defer stopFlushTimer()
	flushPending := func() {
		stopFlushTimer()
		if len(pending) == 0 {
			return
		}
		if !contentFlushed && pendingContent {
			contentFlushed = true
			firstTokenMS = int(time.Since(started).Milliseconds())
		}
		_, _ = w.Write(pending)
		if flusher != nil {
			flusher.Flush()
		}
		pending = pending[:0]
		pendingContent = false
	}
	writeChunk := func(data []byte, visible bool) {
		if len(data) == 0 {
			return
		}
		pending = append(pending, data...)
		if visible {
			pendingContent = true
		}
		if !contentFlushed || len(pending) >= streamFlushBytes {
			flushPending()
			return
		}
		if flushTimer == nil {
			flushTimer = time.NewTimer(streamFlushInterval)
			flushC = flushTimer.C
		}
	}
	finish := func() {
		if b, err := enc.Finish(); err == nil {
			writeChunk(b, false)
		}
		flushPending()
	}
	var rawUsage *model.Usage
	contextCompacted := false
	contextGatewayCompacted := false
	contextTrimmed := false
	toolCalls := 0
	status := http.StatusOK
	errorText := ""
	emittedContent := false
	emittedReasoning := false
	sawTool := false
	producedChars := 0
	emit := func(ev model.ChatEvent) {
		if ev.ContextCompacted {
			contextCompacted = true
		}
		if ev.ContextGatewayCompacted {
			contextGatewayCompacted = true
		}
		if ev.ContextTrimmed {
			contextTrimmed = true
		}
		if ev.Usage != nil {
			u := *ev.Usage
			rawUsage = &u
			ev.Usage = applyInputFloor(ev.Usage, opts.inputFloor, ev.ContextCompacted || ev.ContextPartial)
		}
		if ev.Truncated {
			opts.truncated = true
		}
		if ev.Type == model.EventTextDelta && ev.Text != "" {
			emittedContent = true
			producedChars += utf8.RuneCountInString(ev.Text)
		}
		if ev.Type == model.EventReasoningDelta && ev.Reasoning != "" && !ev.Synthetic {
			emittedReasoning = true
			producedChars += utf8.RuneCountInString(ev.Reasoning)
		}
		if ev.ToolCall != nil {
			sawTool = true
		}
		if isToolCallDoneEvent(ev) {
			toolCalls++
		}
		if b, err := enc.Encode(ev); err == nil {
			writeChunk(b, eventHasVisiblePayload(ev))
		}
	}

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	defer func() {
		_ = stream.Close()
		prov.ReleaseAccount(acct.ID)
		if respResult != nil && opts.storeResponses && !respResult.Failed() {
			if msg := assistantMapToMessage(respResult.AssistantMessage()); msg != nil {
				saveCtx, saveCancel := context.WithTimeout(context.Background(), 5*time.Second)
				g.saveResponseHistory(saveCtx, respResult.ResponseID(), opts.previousResponseID, opts.deltaMessages, msg, respResult.FinalResponse(), opts.apiKeyID)
				saveCancel()
			}
		}
		rawPrompt := 0
		if rawUsage != nil {
			rawPrompt = rawUsage.PromptTokens
		}
		produced := rawUsage != nil || emittedContent || emittedReasoning || sawTool || toolCalls > 0
		g.recordStreamUsage(req, opts, auth, acct.ID, status, rawUsage, rawPrompt, firstTokenMS, started, errorText, toolCalls, produced, producedChars, contextCompacted, contextGatewayCompacted, contextTrimmed)
		if status == http.StatusOK && providerID == "xhx" && rawUsage != nil {
			g.attachProviderRealtimeBilling(req, acct.ID, rawUsage)
		}
	}()

	if firstEv.Type == model.EventError {
		status = http.StatusBadGateway
		if firstEv.Err != nil && firstEv.Err.Status > 0 {
			status = firstEv.Err.Status
		}
		if firstEv.Err != nil {
			errorText = firstEv.Err.Message
			g.reportAccountFailure(prov, acct.ID, req.Model, firstEv.Err)
		} else {
			errorText = "upstream error"
		}
		emit(firstEv)
		finish()
		return
	}
	emit(firstEv)

	type evResult struct {
		ev  model.ChatEvent
		err error
	}
	ch := make(chan evResult, 32)
	go func() {
		for {
			ev, err := stream.Next(ctx)
			select {
			case ch <- evResult{ev: ev, err: err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()

	ticker := time.NewTicker(g.heartbeatInterval())
	defer ticker.Stop()
	for {
		select {
		case <-r.Context().Done():
			status = model.StatusClientClosedRequest
			errorText = "client disconnected"
			return
		case <-flushC:
			flushPending()
		case <-ticker.C:
			// heartbeat 立即写出，同时带走已缓冲的内容，避免被批量延迟拖住。
			pending = append(pending, ": ping\n\n"...)
			flushPending()
		case res := <-ch:
			if res.err != nil {
				if errors.Is(res.err, io.EOF) {
					finish()
					return
				}
				if r.Context().Err() != nil || errors.Is(res.err, context.Canceled) {
					// 客户端主动断开：归 499，不记账号故障。
					status = model.StatusClientClosedRequest
					errorText = "client disconnected"
					return
				}
				apiErr := toAPIError(res.err, http.StatusBadGateway)
				status = apiErr.Status
				errorText = apiErr.Message
				g.reportAccountFailure(prov, acct.ID, req.Model, apiErr)
				emit(model.ChatEvent{Type: model.EventError, Err: apiErr})
				finish()
				return
			}
			ev := res.ev
			if ev.Type == model.EventError {
				apiErr := ev.Err
				if apiErr == nil {
					apiErr = model.NewAPIError(http.StatusBadGateway, "upstream_error", "upstream error")
				}
				if apiErr.Status <= 0 {
					apiErr.Status = http.StatusBadGateway
				}
				g.reportAccountFailure(prov, acct.ID, req.Model, apiErr)
				if apiErr.Code == "tool_call_failed" && strings.Contains(strings.ToLower(apiErr.Message), "truncated") {
					opts.truncated = true
				}
				status = apiErr.Status
				errorText = apiErr.Message
				emit(ev)
				finish()
				return
			}
			emit(ev)
		}
	}
}

// eventHasVisiblePayload 判断事件是否包含对客户端可见的真实载荷；
// 仅这类事件的首个编码输出才计入 first_token_ms，元数据/错误/usage 不算。
func eventHasVisiblePayload(ev model.ChatEvent) bool {
	switch ev.Type {
	case model.EventTextDelta:
		return ev.Text != ""
	case model.EventReasoningDelta:
		return ev.Reasoning != ""
	case model.EventToolCallDelta, model.EventToolCallDone:
		return ev.ToolCall != nil
	}
	return false
}

func newStreamEncoder(req *model.ChatRequest, opts chatOptions) protocol.StreamEncoder {
	base := protocol.Options{
		RequestID: req.RequestID, Model: req.Model, Stream: true, MaxTokens: opts.maxTokens,
		PreviousResponseID: opts.previousResponseID, ParallelToolCalls: opts.parallelToolCalls,
		CustomTools: opts.customTools, Thinking: req.Thinking, Store: &opts.storeResponses,
	}
	if opts.responseModel != "" {
		base.Model = opts.responseModel
	}
	switch opts.endpoint {
	case "/v1/messages":
		return protocol.NewAnthropicStreamEncoder(base)
	case "/v1/responses":
		return protocol.NewResponsesStreamEncoderWithResult(base)
	default:
		return protocol.NewOpenAIStreamEncoder(base)
	}
}

func (g *Gateway) nonStreamResponse(
	w http.ResponseWriter,
	r *http.Request,
	req *model.ChatRequest,
	prov provider.Provider,
	acct *model.AccountRef,
	stream model.ChatStream,
	firstEv model.ChatEvent,
	started time.Time,
	auth *Auth,
	opts chatOptions,
	attempts int,
) {
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	defer func() {
		_ = stream.Close()
		prov.ReleaseAccount(acct.ID)
	}()
	events := make([]model.ChatEvent, 0, 16)
	var rawUsage *model.Usage
	contextCompacted := false
	contextGatewayCompacted := false
	contextTrimmed := false
	firstTokenMS := int(time.Since(started).Milliseconds())
	toolCalls := 0
	emittedContent := false
	emittedReasoning := false
	sawTool := false
	producedChars := 0
	appendEvent := func(ev model.ChatEvent) {
		if ev.ContextCompacted {
			contextCompacted = true
		}
		if ev.ContextGatewayCompacted {
			contextGatewayCompacted = true
		}
		if ev.ContextTrimmed {
			contextTrimmed = true
		}
		if ev.Usage != nil {
			u := *ev.Usage
			rawUsage = &u
			ev.Usage = applyInputFloor(ev.Usage, opts.inputFloor, ev.ContextCompacted || ev.ContextPartial)
		}
		if ev.Truncated {
			opts.truncated = true
		}
		if ev.Type == model.EventTextDelta && ev.Text != "" {
			emittedContent = true
			producedChars += utf8.RuneCountInString(ev.Text)
		}
		if ev.Type == model.EventReasoningDelta && ev.Reasoning != "" && !ev.Synthetic {
			emittedReasoning = true
			producedChars += utf8.RuneCountInString(ev.Reasoning)
		}
		if ev.ToolCall != nil {
			sawTool = true
		}
		if isToolCallDoneEvent(ev) {
			toolCalls++
		}
		events = append(events, ev)
	}
	appendEvent(firstEv)
	status := http.StatusOK
	errorText := ""
	rawPrompt := func() int {
		if rawUsage != nil {
			return rawUsage.PromptTokens
		}
		return 0
	}
	produced := func() bool {
		return rawUsage != nil || emittedContent || emittedReasoning || sawTool || toolCalls > 0
	}
	recordUsageNow := func(statusCode int, errText string) {
		g.recordStreamUsage(req, opts, auth, acct.ID, statusCode, rawUsage, rawPrompt(), firstTokenMS, started, errText, toolCalls, produced(), producedChars, contextCompacted, contextGatewayCompacted, contextTrimmed)
	}
	for {
		ev, err := stream.Next(ctx)
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			if r.Context().Err() != nil || errors.Is(err, context.Canceled) {
				// 客户端主动断开：归 499，不记账号故障。
				apiErr := model.NewAPIError(model.StatusClientClosedRequest, "client_disconnected", "client disconnected")
				recordUsageNow(model.StatusClientClosedRequest, apiErr.Message)
				return
			}
			apiErr := toAPIError(err, http.StatusBadGateway)
			status = apiErr.Status
			errorText = apiErr.Message
			g.reportAccountFailure(prov, acct.ID, req.Model, apiErr)
			g.metrics.ErrorsTotal.Add(1)
			g.writeError(w, r, apiErr)
			recordUsageNow(status, errorText)
			return
		}
		if ev.Type == model.EventError {
			apiErr := ev.Err
			if apiErr == nil {
				apiErr = model.NewAPIError(http.StatusBadGateway, "upstream_error", "upstream error")
			}
			if apiErr.Status <= 0 {
				apiErr.Status = http.StatusBadGateway
			}
			g.reportAccountFailure(prov, acct.ID, req.Model, apiErr)
			if apiErr.Code == "tool_call_failed" && strings.Contains(strings.ToLower(apiErr.Message), "truncated") {
				opts.truncated = true
			}
			status = apiErr.Status
			errorText = apiErr.Message
			g.metrics.ErrorsTotal.Add(1)
			g.writeError(w, r, apiErr)
			recordUsageNow(status, errorText)
			return
		}
		appendEvent(ev)
	}
	var body []byte
	var err error
	encReq := req
	if opts.responseModel != "" && opts.responseModel != req.Model {
		cp := *req
		cp.Model = opts.responseModel
		encReq = &cp
	}
	switch opts.endpoint {
	case "/v1/messages":
		body, err = protocol.EncodeAnthropicNonStream(encReq, events, opts.maxTokens)
	case "/v1/responses":
		result, encErr := protocol.EncodeResponsesNonStream(encReq, events, protocol.ResponsesNonStreamOptions{
			Model: encReq.Model, PreviousResponseID: opts.previousResponseID,
			CustomTools: opts.customTools, ParallelToolCalls: opts.parallelToolCalls,
			MaxOutputTokens: opts.maxTokens, Store: &opts.storeResponses,
		})
		if encErr != nil {
			err = encErr
			break
		}
		body = result.Body
		if opts.storeResponses {
			if msg := assistantMapToMessage(result.Assistant); msg != nil {
				saveCtx, saveCancel := context.WithTimeout(context.Background(), 5*time.Second)
				g.saveResponseHistory(saveCtx, result.ResponseID, opts.previousResponseID, opts.deltaMessages, msg, result.Response, opts.apiKeyID)
				saveCancel()
			}
		}
	default:
		var meta map[string]any
		if req.Provider == "trae" {
			meta = g.traeMeta(req, opts, acct, attempts)
		}
		body, err = protocol.EncodeOpenAINonStreamWithMeta(encReq, events, meta)
	}
	if err != nil {
		apiErr := toAPIError(err, http.StatusBadGateway)
		g.metrics.ErrorsTotal.Add(1)
		g.writeError(w, r, apiErr)
		recordUsageNow(apiErr.Status, apiErr.Message)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
	recordUsageNow(status, errorText)
	if status == http.StatusOK && req.Provider == "xhx" && rawUsage != nil {
		g.attachProviderRealtimeBilling(req, acct.ID, rawUsage)
	}
}

func (g *Gateway) recordStreamUsage(
	req *model.ChatRequest,
	opts chatOptions,
	auth *Auth,
	accountID string,
	status int,
	usage *model.Usage,
	rawPromptTokens int,
	firstTokenMS int,
	started time.Time,
	errorText string,
	toolCalls int,
	produced bool,
	producedChars int,
	contextCompacted bool,
	contextGatewayCompacted bool,
	contextTrimmed bool,
) {
	if status != http.StatusOK {
		g.metrics.ErrorsTotal.Add(1)
	}
	rec := usageRecord{
		RequestID:               req.RequestID,
		APIKeyID:                auth.KeyID,
		AccountID:               accountID,
		Provider:                req.Provider,
		Model:                   opts.responseModel,
		Endpoint:                opts.endpoint,
		Status:                  status,
		FirstToken:              firstTokenMS,
		LatencyMS:               int(time.Since(started).Milliseconds()),
		Error:                   errorText,
		SourceIP:                req.ClientIP,
		Client:                  opts.clientName,
		Reasoning:               req.ReasoningEffort,
		ToolCalls:               toolCalls,
		ConversationKey:         opts.conversationKey,
		ToolsUsed:               opts.toolsUsed,
		Transport:               opts.transport,
		ContextWindow:           opts.contextWindow,
		ContextCompacted:        contextCompacted,
		ContextGatewayCompacted: contextGatewayCompacted,
		ContextTrimmed:          contextTrimmed,
		Truncated:               opts.truncated,
		EstimateFailure:         status != http.StatusOK && produced,
		ProducedChars:           producedChars,
	}
	if rec.Model == "" {
		rec.Model = req.Model
	}
	if usage != nil {
		rec.PromptTokens = usage.PromptTokens
		rec.CompletionTokens = usage.CompletionTokens
		rec.TotalTokens = usage.TotalTokens
		rec.CachedTokens = usage.CachedTokens
		if usage.Credits != nil && *usage.Credits >= 0 {
			rec.Credits = *usage.Credits
			rec.CreditsKnown = true
		}
		if rec.TotalTokens == 0 {
			rec.TotalTokens = rec.PromptTokens + rec.CompletionTokens
		}
	}
	g.metrics.TokensTotal.Add(int64(rec.TotalTokens))
	g.recordUsage(rec)
}

type eventResult struct {
	ev  model.ChatEvent
	err error
}

func nextEventWithTimeout(ctx context.Context, stream model.ChatStream, timeout time.Duration) (model.ChatEvent, error) {
	ch := make(chan eventResult, 1)
	go func() {
		ev, err := stream.Next(ctx)
		ch <- eventResult{ev: ev, err: err}
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case res := <-ch:
		return res.ev, res.err
	case <-timer.C:
		return model.ChatEvent{}, context.DeadlineExceeded
	case <-ctx.Done():
		return model.ChatEvent{}, ctx.Err()
	}
}

func toAPIError(err error, fallbackStatus int) *model.APIError {
	if err == nil {
		return model.NewAPIError(fallbackStatus, "upstream_error", "upstream error")
	}
	var apiErr *model.APIError
	if errors.As(err, &apiErr) && apiErr != nil {
		if apiErr.Status <= 0 {
			apiErr.Status = fallbackStatus
		}
		if apiErr.Type == "" {
			if apiErr.Status >= http.StatusBadRequest && apiErr.Status < http.StatusInternalServerError {
				apiErr.Type = "invalid_request_error"
			} else {
				apiErr.Type = "api_error"
			}
		}
		if apiErr.Code == "" {
			apiErr.Code = "upstream_error"
		}
		return apiErr
	}
	// 兼容上游错误（StatusCode/ErrorCode 方法）。
	var statusErr interface{ StatusCode() int }
	if errors.As(err, &statusErr) {
		status := statusErr.StatusCode()
		if status <= 0 {
			status = fallbackStatus
		}
		code := "upstream_error"
		var codeErr interface{ ErrorCode() string }
		if errors.As(err, &codeErr) {
			if c := codeErr.ErrorCode(); c != "" {
				code = c
			}
		}
		typ := "api_error"
		if status >= http.StatusBadRequest && status < http.StatusInternalServerError {
			typ = "invalid_request_error"
		}
		return &model.APIError{Status: status, Code: code, Type: typ, Message: err.Error()}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return model.NewAPIError(http.StatusGatewayTimeout, "first_token_timeout", "upstream first token timeout")
	}
	if errors.Is(err, context.Canceled) {
		return model.NewAPIError(model.StatusClientClosedRequest, "client_disconnected", "client disconnected")
	}
	if errors.Is(err, io.EOF) {
		return model.NewAPIError(http.StatusBadGateway, "empty_response", "upstream returned an empty response")
	}
	return model.NewAPIError(fallbackStatus, "upstream_error", err.Error())
}

func shouldFailoverErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) {
		return false
	}
	var apiErr *model.APIError
	if errors.As(err, &apiErr) && apiErr != nil {
		return shouldFailoverAPI(apiErr)
	}
	var statusErr interface{ StatusCode() int }
	if errors.As(err, &statusErr) {
		return shouldFailoverStatus(statusErr.StatusCode())
	}
	return true
}

func shouldFailoverStatus(status int) bool {
	if status == 0 {
		return true
	}
	return status == http.StatusTooManyRequests || status == http.StatusUnauthorized ||
		status == http.StatusForbidden || status >= http.StatusInternalServerError
}

func shouldFailoverAPI(apiErr *model.APIError) bool {
	if apiErr == nil {
		return true
	}
	if isModelOutputFaultCode(apiErr) {
		return false
	}
	if isModelLevelFailureCode(apiErr.Code) {
		// 账号×模型级不可用（4023/1005/4031）：换号重试，不冷却账号。
		return true
	}
	if strings.TrimSpace(apiErr.Code) == "200114" {
		// Xhx 200114：模型服务无权限（服务级拒绝），不换号、不重试、不冷却，保留 403 原文。
		return false
	}
	if _, ok := buddyModelRateLimitUntil(apiErr); ok {
		// Buddy 账号×模型用量频控（6000-6004）：换号重试，不冷却账号。
		return true
	}
	return shouldFailoverStatus(apiErr.Status)
}

// isModelLevelFailureCode 判断是否「账号×模型」级不可用（模型不存在、套餐不支持、权益被摘除）。
func isModelLevelFailureCode(code string) bool {
	switch strings.TrimSpace(code) {
	case "4023", "1005", "4031", "xhx_model_unserved":
		return true
	}
	return false
}

// isModelOutputFaultCode 判断是否模型自身输出不可用（账号无故障，不换号也不冷却账号）。
func isModelOutputFaultCode(err *model.APIError) bool {
	if err == nil {
		return false
	}
	switch err.Code {
	case "reasoning_only", "tool_call_failed", "tool_required", "unrecognized_tool_call", "empty_response":
		return true
	}
	return false
}

func isToolCallDoneEvent(ev model.ChatEvent) bool {
	if ev.Type == model.EventToolCallDone {
		return true
	}
	return ev.Type == model.EventToolCallDelta && ev.ToolCall != nil && ev.ToolCall.Done
}

func eventsTextTokens(events []model.ChatEvent) int {
	total := 0
	for _, ev := range events {
		if ev.Type == model.EventTextDelta {
			total += protocol.EstimateTextTokens(ev.Text)
		}
	}
	return total
}

// traeMeta 构造非流式 /v1/chat/completions 响应里的 trae 元数据。
func (g *Gateway) traeMeta(req *model.ChatRequest, opts chatOptions, acct *model.AccountRef, attempts int) map[string]any {
	meta := map[string]any{
		"endpoint":                   nil,
		"channel":                    nil,
		"transport":                  opts.transport,
		"agent_type":                 nil,
		"config_name":                nil,
		"provider_model":             nil,
		"function":                   nil,
		"max_mode":                   false,
		"session_id":                 "",
		"account_id":                 "",
		"reasoning_effort_requested": opts.requestedReasoning,
		"reasoning_effort_applied":   req.ReasoningEffort,
		"failover":                   attempts > 1,
		"attempts":                   attempts,
	}
	if opts.resolved != nil {
		if opts.resolved.Endpoint != "" {
			meta["endpoint"] = opts.resolved.Endpoint
		}
		channel := opts.resolved.Channel
		if channel == "" {
			channel = opts.resolved.Endpoint
		}
		if channel != "" {
			meta["channel"] = channel
		}
		if opts.resolved.AgentType != "" {
			meta["agent_type"] = opts.resolved.AgentType
		}
		if opts.resolved.ConfigName != "" {
			meta["config_name"] = opts.resolved.ConfigName
		}
		if opts.resolved.ModelName != "" {
			meta["provider_model"] = opts.resolved.ModelName
		}
		if opts.resolved.RawChatFunction != "" {
			meta["function"] = opts.resolved.RawChatFunction
		}
		meta["max_mode"] = opts.resolved.MaxModeApplied
	}
	if acct != nil {
		meta["account_id"] = acct.ID
		meta["session_id"] = sessionHeaderID(acct.ID, opts)
	}
	return meta
}

func isDetachedAPIError(err error) bool {
	var apiErr *model.APIError
	if errors.As(err, &apiErr) && apiErr != nil {
		return apiErr.Code == "4031" || strings.Contains(apiErr.Message, "(code 4031)")
	}
	return false
}

// errorCode 取出错误里的业务码；没有时返回空串。
func errorCode(err error) string {
	if err == nil {
		return ""
	}
	var apiErr *model.APIError
	if errors.As(err, &apiErr) && apiErr != nil {
		return strings.TrimSpace(apiErr.Code)
	}
	if ec, ok := err.(interface{ ErrorCode() string }); ok {
		return strings.TrimSpace(ec.ErrorCode())
	}
	return ""
}

// prefixedStream 先吐出预检阶段已缓冲的事件，再继续读底层流。
type prefixedStream struct {
	buffered []model.ChatEvent
	inner    model.ChatStream
}

func (s *prefixedStream) Next(ctx context.Context) (model.ChatEvent, error) {
	if len(s.buffered) > 0 {
		ev := s.buffered[0]
		s.buffered = s.buffered[1:]
		return ev, nil
	}
	return s.inner.Next(ctx)
}

func (s *prefixedStream) Close() error {
	if s.inner != nil {
		return s.inner.Close()
	}
	return nil
}

func (s *prefixedStream) UsageSessionID() string {
	if p, ok := s.inner.(interface{ UsageSessionID() string }); ok {
		return p.UsageSessionID()
	}
	return ""
}

func (s *prefixedStream) ChannelHint() string {
	if p, ok := s.inner.(interface{ ChannelHint() string }); ok {
		return p.ChannelHint()
	}
	return ""
}

func (s *prefixedStream) AfterCompaction() bool {
	if p, ok := s.inner.(interface{ AfterCompaction() bool }); ok {
		return p.AfterCompaction()
	}
	return false
}

// preflightStream 最多预检 20 个事件：直到拿到可见载荷才算成功；
// 载荷前就遇到 done/finish 或 EOF 视为空响应，交给调用方换号。
// 收到 request_wait_in_queue 后取消首字超时继续等待；
// 排队的合成思考提示会立即返回并提前下发给客户端；queue_continue 按 503 处理。
func (g *Gateway) preflightStream(ctx context.Context, stream model.ChatStream, timeout time.Duration) ([]model.ChatEvent, bool, *model.APIError) {
	buffered := make([]model.ChatEvent, 0, 4)
	budget := 20
	guard := 0
	queueSeen := false
	for budget > 0 && guard < 500 {
		guard++
		var ev model.ChatEvent
		var err error
		if queueSeen {
			// 排队之后不再套首字超时：上游只是忙，继续等，不换号也不冷却。
			ev, err = stream.Next(ctx)
		} else {
			ev, err = nextEventWithTimeout(ctx, stream, timeout)
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return buffered, false, nil
			}
			if errors.Is(err, context.DeadlineExceeded) {
				apiErr := model.NewAPIError(http.StatusGatewayTimeout, "first_token_timeout", "upstream first token timeout")
				fault := true
				apiErr.AccountFault = &fault
				return buffered, false, apiErr
			}
			return buffered, false, toAPIError(err, http.StatusBadGateway)
		}
		buffered = append(buffered, ev)

		switch ev.Type {
		case model.EventQueueWait:
			queueSeen = true
			// 排队通知不占用预检预算，继续等真正的载荷。
			continue
		case model.EventQueueContinue:
			fault := false
			apiErr := &model.APIError{
				Status: http.StatusServiceUnavailable, Type: "api_error", Code: "queued",
				Message:      "upstream requested a queued retry before first token",
				AccountFault: &fault,
			}
			return buffered, false, apiErr
		case model.EventError:
			if isModelOutputFaultCode(ev.Err) {
				// 预检阶段模型输出类错误按空响应换号重试，但不冷却账号。
				apiErr := normalizePreflightError(ev.Err)
				fault := false
				apiErr.AccountFault = &fault
				return buffered, false, apiErr
			}
			apiErr := normalizePreflightError(ev.Err)
			return buffered, false, apiErr
		case model.EventFinish:
			return buffered, false, nil
		case model.EventTextDelta:
			if ev.Text != "" {
				return buffered, true, nil
			}
		case model.EventReasoningDelta:
			if ev.Synthetic {
				// 排队提示是网关注入的可见思考：立即交给客户端提前展示，
				// 同时提交当前账号并取消首字超时（后续不再 HTTP 层换号）。
				if ev.Reasoning != "" {
					return buffered, true, nil
				}
				budget--
				continue
			}
			if ev.Reasoning != "" {
				return buffered, true, nil
			}
		case model.EventToolCallDelta:
			if ev.ToolCall != nil && (ev.ToolCall.ID != "" || ev.ToolCall.Name != "" || ev.ToolCall.Arguments != "" || ev.ToolCall.Done) {
				return buffered, true, nil
			}
		case model.EventToolCallDone:
			if ev.ToolCall != nil {
				return buffered, true, nil
			}
		case model.EventUsage:
			// usage 不算可见载荷，继续预检
		}
		budget--
	}
	return buffered, true, nil
}

func normalizePreflightError(apiErr *model.APIError) *model.APIError {
	if apiErr == nil {
		return model.NewAPIError(http.StatusBadGateway, "upstream_error", "upstream error")
	}
	out := *apiErr
	if out.Status <= 0 {
		out.Status = http.StatusBadGateway
	}
	if out.Code == "" {
		out.Code = "upstream_error"
	}
	if out.Message == "" {
		out.Message = "upstream error"
	}
	lower := strings.ToLower(out.Message)
	if out.Code == "queue_continue" || out.Code == "queued" || strings.Contains(lower, "queued retry") || strings.Contains(lower, "request_wait_in_queue") {
		out.Status = http.StatusServiceUnavailable
		if out.Code == "queue_continue" || out.Code == "" {
			out.Code = "queued"
		}
		fault := false
		out.AccountFault = &fault
	}
	return &out
}

func errorStatus(err error) int {
	if err == nil {
		return 0
	}
	var apiErr *model.APIError
	if errors.As(err, &apiErr) && apiErr != nil {
		return apiErr.Status
	}
	var statusErr interface{ StatusCode() int }
	if errors.As(err, &statusErr) {
		return statusErr.StatusCode()
	}
	return 0
}

func isAuthStatus(status int) bool {
	return status == http.StatusUnauthorized || status == http.StatusForbidden
}

func (g *Gateway) refreshAccountToken(ctx context.Context, prov provider.Provider, accountID string) bool {
	if accountID == "" {
		return false
	}
	if g.cfg != nil && !g.cfg.TokenRefreshEnabled {
		return false
	}
	tr, ok := prov.(provider.TokenRefresher)
	if !ok {
		return false
	}
	refreshed, err := tr.ForceRefreshToken(ctx, accountID, true)
	return err == nil && refreshed
}

// isCreditsExhaustedAPIError 判断上游错误是否表示账号积分耗尽（4008/1008）。
func isCreditsExhaustedAPIError(apiErr *model.APIError) bool {
	if apiErr == nil {
		return false
	}
	if apiErr.Code == "4008" || apiErr.Code == "1008" {
		return true
	}
	return isCreditsExhaustedText(apiErr.Message)
}

func isCreditsExhaustedText(message string) bool {
	text := strings.ToLower(message)
	for _, marker := range []string{
		"exceeded the quota", "quota exceeded", "insufficient credit",
		"no credit", "积分不足", "额度不足", "code=4008", "code=1008",
		"code: 4008", "code: 1008", "(code 4008)", "(code 1008)",
	} {
		if strings.Contains(text, marker) {
			return true
		}
	}
	return false
}

// reportAccountFailure 按 4031 摘除模型、积分耗尽置零余额，
// AccountFault 默认 true 才 ReportFailure；非账号错误不冷却。
func (g *Gateway) reportAccountFailure(prov provider.Provider, accountID, modelName string, apiErr *model.APIError) {
	if prov == nil || accountID == "" || apiErr == nil {
		return
	}
	if apiErr.Status == model.StatusClientClosedRequest || apiErr.Code == "client_disconnected" {
		return
	}
	if prov.ID() == "buddy" {
		if until, ok := buddyModelRateLimitUntil(apiErr); ok {
			noteModelDetachedUntil(accountID, modelName, until)
			return
		}
	}
	if apiErr.Code == "4031" || strings.Contains(apiErr.Message, "(code 4031)") {
		noteModelDetached(accountID, modelName)
	}
	if isCreditsExhaustedAPIError(apiErr) {
		prov.ReportFailure(accountID, apiErr)
		return
	}
	if shouldReportFailure(apiErr) {
		prov.ReportFailure(accountID, apiErr)
	}
}

func (g *Gateway) reportErrorFailure(prov provider.Provider, accountID, modelName string, err error) {
	if prov == nil || accountID == "" || err == nil {
		return
	}
	var apiErr *model.APIError
	if errors.As(err, &apiErr) && apiErr != nil {
		g.reportAccountFailure(prov, accountID, modelName, apiErr)
		return
	}
	if shouldReportFailure(err) || isCreditsExhaustedText(err.Error()) {
		prov.ReportFailure(accountID, err)
	}
}

// shouldReportFailure 判断这次失败是否该记到账号头上（冷却/重登）。
func shouldReportFailure(err error) bool {
	if err == nil {
		return false
	}
	var apiErr *model.APIError
	if errors.As(err, &apiErr) && apiErr != nil {
		if apiErr.AccountFault != nil {
			return *apiErr.AccountFault
		}
		if apiErr.Status == model.StatusClientClosedRequest || apiErr.Code == "client_disconnected" {
			return false
		}
		lower := strings.ToLower(apiErr.Message)
		if strings.Contains(lower, "context canceled") {
			return false
		}
		if apiErr.Code == "queue_continue" || apiErr.Code == "queued" || strings.Contains(lower, "queued retry") {
			return false
		}
		return true
	}
	return true
}
