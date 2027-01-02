package buddy

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/many-mouth/many-mouth/internal/backends/buddy/account"
	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/credit"
	"github.com/many-mouth/many-mouth/internal/core/egress"
	"github.com/many-mouth/many-mouth/internal/core/model"
)

const (
	// nativeChatPath 是官方对话接口，相对账号的接口地址。
	nativeChatPath = "/v2/chat/completions"
	// nativeConversationTTL 是同一会话沿用同一账号的时长。
	nativeConversationTTL = 30 * time.Minute
	// nativeCooldown 是上游限流后账号的冷却时长；上游带了 Retry-After 时以它为准。
	nativeCooldown = time.Minute
	// nativeQuotaCooldown 是额度耗尽或未开通时的默认冷却时长；上游带了 Retry-After 时以它为准。
	nativeQuotaCooldown = 5 * time.Minute
	// nativeAuthRefreshWindow 是对话链路两次强制换票之间的最小间隔：
	// 同一账号的并发请求同时遇到鉴权失败时只换票一次，失败上报阶段也不再重复换票。
	nativeAuthRefreshWindow = 5 * time.Second
	// nativeAuthRecoveryTimeout 是鉴权失败后复核登录态的时间上限。
	nativeAuthRecoveryTimeout = 10 * time.Second
	// nativeConversationLimit 是会话归属记录的条数上限，超过后清空重建。
	nativeConversationLimit = 10000
)

// nativeStat 记录原生账号的在途请求数与最近使用时间，用于选号。
type nativeStat struct {
	inflight int64
	lastUsed int64
}

func (p *Provider) nativeReady() bool {
	return p != nil && p.accounts != nil && p.accounts.Ready()
}

// nativeUsable 判断账号能否参与对话选号：身份已确认、状态正常、允许模型请求。
func nativeUsable(rec account.Record) bool {
	return !account.PendingAccount(rec.ID) && rec.EffectiveStatus() == account.StatusActive && rec.ModelRequestsEnabled
}

// openNativeChat 用账号令牌直接请求官方对话接口。上游只支持流式响应，
// 非流式请求也以流式获取，由网关汇总后再返回给调用方。
func (p *Provider) openNativeChat(ctx context.Context, req *model.ChatRequest, acct *model.AccountRef) (model.ChatStream, error) {
	if req == nil {
		return nil, model.NewAPIError(http.StatusBadRequest, "invalid_request", "request is nil")
	}
	if !p.nativeReady() {
		return nil, model.NewAPIError(http.StatusServiceUnavailable, providerID+"_pool_unavailable", "buddy account pool unavailable")
	}
	ctx = egress.WithAccount(ctx, providerID, acct.ID)
	rec, err := p.accounts.Get(ctx, acct.ID)
	if err != nil {
		return nil, model.NewAPIError(http.StatusInternalServerError, providerID+"_store_error", err.Error())
	}
	if rec == nil {
		return nil, model.NewAPIError(http.StatusServiceUnavailable, "no_account", "account not found")
	}
	body, err := p.buildRequestBody(req, true, rec.ID)
	if err != nil {
		return nil, model.NewAPIError(http.StatusBadRequest, "invalid_request", err.Error())
	}
	payload, err := json.Marshal(body)
	if err != nil {
		return nil, model.NewAPIError(http.StatusInternalServerError, providerID+"_encode_error", err.Error())
	}

	resp, err := p.doNativeChat(ctx, rec, req, payload)
	if err != nil {
		return nil, err
	}
	// 访问令牌可能已过期：鉴权失败时强制换票一次再重试，换票失败的原因由续期器记入账号状态与日志。
	// 带风控码的 403 不是鉴权问题（官方客户端同样不按鉴权失败处理），不换票、不重试。
	if isAuthStatus(resp.StatusCode) {
		authErr := p.decodeNativeError(resp)
		if authErr.Status == http.StatusForbidden && account.IsRiskCode(nativeErrorCode(authErr)) {
			return nil, authErr
		}
		if p.forceRefreshForChat(ctx, acct.ID) {
			if rec, err = p.accounts.Get(ctx, acct.ID); err != nil || rec == nil {
				return nil, model.NewAPIError(http.StatusServiceUnavailable, "no_account", "account not found")
			}
			if resp, err = p.doNativeChat(ctx, rec, req, payload); err != nil {
				return nil, err
			}
		} else {
			return nil, authErr
		}
	}
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		defer resp.Body.Close()
		return nil, p.decodeNativeError(resp)
	}
	// 记录最近使用时间：一分钟内的重复调用不会写库，失败也不影响对话。
	_ = p.accounts.MarkUsed(ctx, acct.ID, time.Now())
	p.inflight.Add(1)
	return &inflightStream{ChatStream: newSSEStream(p.id, resp.Body), provider: p}, nil
}

// nativeClient 返回原生账号池共用的上游客户端；账号池尚未初始化时按环境变量临时建一个。
func (p *Provider) nativeClient() *account.Client {
	if p.acctClient != nil {
		return p.acctClient
	}
	cfg := accountConfigFromEnv()
	if resolver := buddyDeviceBucketResolver(p.db, buddyDeviceBucketShards()); resolver != nil {
		cfg.DeviceBucketOf = resolver
	}
	client := account.NewClient(cfg, p.client)
	return client
}

// nativeAuthRefresh 记录对话链路最近一次强制换票的结果；紧接着的失败上报据此决定是否复核登录态。
type nativeAuthRefresh struct {
	at        int64 // 发起换票的时间（秒）
	refreshed bool  // 是否真正换到了新令牌
}

// forceRefreshForChat 为对话链路强制换票：窗口期内已经换过时不再重复，直接沿用上次的结果。
// 只有真正换到新令牌才返回 true。
func (p *Provider) forceRefreshForChat(ctx context.Context, accountID string) bool {
	if p.refresher == nil || !p.refresher.Available() {
		return false
	}
	ctx = egress.WithAccount(ctx, providerID, accountID)
	if last, recent := p.nativeAuthRefresh(accountID); recent {
		return last.refreshed
	}
	res, err := p.refresher.Refresh(ctx, accountID, true)
	refreshed := err == nil && res.OK && !res.Skipped
	p.nativeMu.Lock()
	if p.nativeAuthRefreshes == nil {
		p.nativeAuthRefreshes = map[string]nativeAuthRefresh{}
	}
	p.nativeAuthRefreshes[accountID] = nativeAuthRefresh{at: time.Now().Unix(), refreshed: refreshed}
	p.nativeMu.Unlock()
	return refreshed
}

// nativeAuthRefresh 返回账号最近一次强制换票的记录，以及它是否发生在去重窗口内。
func (p *Provider) nativeAuthRefresh(accountID string) (nativeAuthRefresh, bool) {
	p.nativeMu.Lock()
	defer p.nativeMu.Unlock()
	last := p.nativeAuthRefreshes[accountID]
	return last, time.Since(time.Unix(last.at, 0)) < nativeAuthRefreshWindow
}

// nativeInflight 返回账号当前在途的其它请求数（不含本次）。
func (p *Provider) nativeInflight(accountID string) int {
	p.nativeMu.Lock()
	defer p.nativeMu.Unlock()
	inflight := int64(0)
	if st := p.nativeStats[accountID]; st != nil {
		inflight = st.inflight
	}
	if inflight > 0 {
		inflight--
	}
	return int(inflight)
}

// doNativeChat 发起一次官方对话请求：先按账号节奏等待，再带上按官方顺序构造的请求头，
// 经统一的故障转移与熔断通道发出。令牌只在内存里使用，不写日志。
func (p *Provider) doNativeChat(ctx context.Context, rec *account.Record, req *model.ChatRequest, payload []byte) (*http.Response, error) {
	ctx = egress.WithAccount(ctx, providerID, rec.ID)
	tokens, err := p.accounts.LoadTokens(ctx, rec.ID)
	if err != nil || tokens.AccessToken == "" {
		return nil, model.NewAPIError(http.StatusServiceUnavailable, providerID+"_no_token", "buddy account has no access token")
	}
	client := p.nativeClient()
	// 同一账号的两次上游调用之间保持最小间隔，避免连发请求触发上游频控或风控。
	if _, err := client.WaitTurn(ctx, rec.ID, p.nativeInflight(rec.ID)); err != nil {
		return nil, model.NewAPIError(http.StatusGatewayTimeout, providerID+"_timeout", err.Error())
	}
	domain := rec.Domain
	if domain == "" {
		domain = client.Domain()
	}
	conversationKey := firstNonEmpty(req.ConversationID, req.ConversationFamily)
	// 会话 id 按账号隔离并保持同一会话内稳定；父会话无元数据时不发。
	conversationID := account.DialogEgressSessionID(rec.ID, conversationKey)
	headers := client.ChatHeaders(account.ChatHeadersInput{
		AccessToken: tokens.AccessToken, UID: rec.UID, UIN: rec.UID,
		EnterpriseID: rec.EnterpriseID, Domain: domain,
		DepartmentFullName: rec.DepartmentFullName, IDSource: rec.IDSource, AuthMethod: rec.AuthMethod,
		AccountID: rec.ID, Model: req.Model, ConversationID: conversationID,
		Auxiliary: requestAuxiliary(req),
	})
	// 首选账号保存的接口地址；没有时用最近一次正常应答的来源。
	endpoint := strings.TrimRight(strings.TrimSpace(rec.Endpoint), "/")
	if endpoint == "" {
		endpoint = client.PreferredEndpoint()
	}
	resp, attempts, err := client.Exchange(ctx, account.EndpointChat, http.MethodPost, endpoint+client.ChatPath(), payload, headers)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, model.NewAPIError(http.StatusGatewayTimeout, providerID+"_timeout", err.Error())
		}
		message := err.Error()
		if len(attempts) > 1 {
			message += " (" + account.AttemptsDesc(attempts) + ")"
		}
		return nil, model.NewAPIError(http.StatusBadGateway, providerID+"_upstream_unreachable", message)
	}
	p.rememberRetryAfter(rec.ID, resp)
	return resp, nil
}

// rememberRetryAfter 记下错误响应里的 Retry-After，失败上报时据此确定冷却时长。
func (p *Provider) rememberRetryAfter(accountID string, resp *http.Response) {
	if resp.StatusCode < http.StatusBadRequest {
		return
	}
	if seconds := account.RetryAfterSeconds(resp.Header.Get("Retry-After")); seconds > 0 {
		p.nativeRetryAfter.Store(accountID, seconds)
	}
}

// retryAfterFor 返回并清除账号最近一次错误响应里的 Retry-After；没有时为 0。
func (p *Provider) retryAfterFor(accountID string) int64 {
	value, ok := p.nativeRetryAfter.LoadAndDelete(accountID)
	if !ok {
		return 0
	}
	seconds, _ := value.(int64)
	return seconds
}

// decodeNativeError 把官方对话接口的错误响应转换为统一 APIError。
// 错误信封形如 {"code":11101,"msg":"..."}；兼容 OpenAI 的 error 结构
// 与 {"error":{"data":{"code":14018,"msg":"..."}}} 嵌套信封。
func (p *Provider) decodeNativeError(resp *http.Response) *model.APIError {
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	msg, code := "", providerID+"_upstream_error"
	var env struct {
		Code    *int         `json:"code"`
		Msg     string       `json:"msg"`
		Message string       `json:"message"`
		Error   *openAIError `json:"error"`
	}
	if json.Unmarshal(raw, &env) == nil {
		msg = firstNonEmpty(env.Msg, env.Message)
		if env.Code != nil {
			code = strconv.Itoa(*env.Code)
		}
		if env.Error != nil {
			if m := env.Error.messageText(); m != "" {
				msg = m
			}
			if c := env.Error.codeText(); c != "" {
				code = c
			}
		}
	}
	if msg == "" {
		msg = strings.TrimSpace(string(raw))
	}
	if msg == "" {
		msg = resp.Status
	}
	status := resp.StatusCode
	if status < http.StatusBadRequest {
		status = http.StatusBadGateway
	}
	return model.NewAPIError(status, code, msg)
}

// nativeErrorCode 取出错误里的业务码；没有或无法解析时为 0。
func nativeErrorCode(err *model.APIError) int {
	if err == nil {
		return 0
	}
	code, parseErr := strconv.Atoi(strings.TrimSpace(err.Code))
	if parseErr != nil {
		return 0
	}
	return code
}

func isAuthStatus(status int) bool {
	return status == http.StatusUnauthorized || status == http.StatusForbidden
}

// releaseNativeAccount 释放选号时占用的在途计数。
func (p *Provider) releaseNativeAccount(accountID string) {
	if accountID == "" {
		return
	}
	p.nativeMu.Lock()
	if st := p.nativeStats[accountID]; st != nil && st.inflight > 0 {
		st.inflight--
	}
	p.nativeMu.Unlock()
}

// reportNativeFailure 按上游错误更新原生账号状态，分类取自官方错误码表：
// 风控码标记为风控；会话被吊销标记为需要重新登录；鉴权类失败先强制换票并复核登录态，
// 复核仍不通过才要求重新登录；限流与额度类失败进入冷却，冷却时长优先取上游的 Retry-After。
// 许可席位已满 / 许可过期 / 试用到期属于停用类，直接标记停用。
// 额度耗尽（14001 等）与 Trae 积分耗尽一致：把积分快照压到 0，并写一条 credit_exhausted 事件。
func (p *Provider) reportNativeFailure(ctx context.Context, accountID string, err error) {
	if !p.nativeReady() || accountID == "" || err == nil {
		return
	}
	apiErr, ok := err.(*model.APIError)
	if !ok {
		return
	}
	code := nativeErrorCode(apiErr)
	reason := rawAPIErrorReason(apiErr)
	if account.IsLicenseFatalCode(code) {
		_ = p.accounts.SetStatus(ctx, accountID, account.StatusDisabled, reason, 0)
		return
	}
	if account.IsModelRateLimitCode(code) || strings.Contains(apiErr.Message, "切换其他模型") {
		_ = p.accounts.LogEvent(ctx, accountID, "model_rate_limited", reason)
		return
	}
	if account.IsCreditsExhausted(code, apiErr.Message) {
		// 积分/额度耗尽：余额压 0、写 credit_exhausted 事件、按停用保存并记录冷却到期时间（与 Trae 一致）。
		if p.db != nil {
			_ = credit.SetZero(ctx, p.db, credit.ProviderBuddy, accountID)
		}
		p.saveZeroBilling(ctx, accountID)
		_ = p.accounts.LogEvent(ctx, accountID, "credit_exhausted", reason)
		_ = p.accounts.SetStatus(ctx, accountID, account.StatusDisabled, reason, time.Now().Unix()+p.creditExhaustedCooldownSeconds())
		return
	}
	kind, accountWide := account.ClassifyFailure(apiErr.Status, code)
	if !accountWide {
		return
	}
	switch kind {
	case account.FailureRisk:
		_ = p.accounts.SetStatus(ctx, accountID, account.StatusRisk, reason, 0)
	case account.FailureRevoked:
		_ = p.accounts.SetStatus(ctx, accountID, account.StatusRelogin, reason, 0)
	case account.FailureAuthExpired, account.FailureAuthForbidden:
		p.recoverNativeAuth(ctx, accountID, reason)
	case account.FailureRateLimit, account.FailureQuotaExhausted:
		fallback := nativeCooldown
		if kind == account.FailureQuotaExhausted {
			fallback = nativeQuotaCooldown
		}
		retryAfter := p.retryAfterFor(accountID)
		if retryAfter <= 0 {
			retryAfter = int64(fallback.Seconds())
		}
		_ = p.accounts.SetStatus(ctx, accountID, account.StatusCooldown, reason, time.Now().Unix()+retryAfter)
	}
}

// rawAPIErrorReason 保留上游原文（业务码与说明），不做中文归因改写。
func rawAPIErrorReason(apiErr *model.APIError) string {
	if apiErr == nil {
		return ""
	}
	reason := strings.TrimSpace(apiErr.Message)
	if code := strings.TrimSpace(apiErr.Code); code != "" && !strings.Contains(reason, code) {
		if reason == "" {
			return "code=" + code
		}
		return "code=" + code + ": " + reason
	}
	return reason
}

// saveZeroBilling 把 buddy_billing 快照余额同步压到 0，供账号页与临期面板立即反映耗尽。
// MarkSnapshotCreditExhausted 在积分快照可用余额归零或上游刷新可用积分归零时直接进入积分耗尽停用，
// 保留自动签到与后续积分刷新，按通用积分耗尽冻结设置到期恢复；手动停用与待重登账号不受影响。
func (p *Provider) MarkSnapshotCreditExhausted(ctx context.Context, accountID string) {
	if !p.nativeReady() || accountID == "" {
		return
	}
	cctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	rec, err := p.accounts.Get(cctx, accountID)
	if err != nil || rec == nil {
		return
	}
	if rec.Status != account.StatusActive && rec.Status != account.StatusCooldown {
		return
	}
	if p.db != nil {
		_ = credit.SetZero(cctx, p.db, credit.ProviderBuddy, accountID)
	}
	reason := "积分快照余额归零"
	_ = p.accounts.LogEvent(cctx, accountID, "credit_exhausted", reason)
	_ = p.accounts.SetStatus(cctx, accountID, account.StatusDisabled, reason, time.Now().Unix()+p.creditExhaustedCooldownSeconds())
}

func (p *Provider) saveZeroBilling(ctx context.Context, accountID string) {
	if p == nil || p.accounts == nil {
		return
	}
	snap, err := p.accounts.LoadBilling(ctx, accountID)
	if err != nil || snap == nil {
		return
	}
	snap.Available = 0
	snap.Total = 0
	snap.Expiring = nil
	snap.SyncedAt = time.Now().Unix()
	_ = p.accounts.SaveBilling(ctx, accountID, *snap)
}

// creditExhaustedCooldownSeconds 返回积分耗尽后的冷却秒数，取通用设置里的 Buddy 配置，未配置回退默认值。
func (p *Provider) creditExhaustedCooldownSeconds() int64 {
	if p == nil {
		return int64(config.DefaultCreditExhaustedCooldownSeconds)
	}
	p.mu.RLock()
	cfg := p.cfg
	p.mu.RUnlock()
	return int64(cfg.CreditExhaustedCooldownFor(providerID))
}

// recoverNativeAuth 处理对话链路的鉴权类失败：先强制换票，再用账号列表复核登录态；
// 只有复核明确不通过才标记需要重新登录，复核请求本身失败时不改状态。
func (p *Provider) recoverNativeAuth(ctx context.Context, accountID, reason string) {
	rec, err := p.accounts.Get(ctx, accountID)
	if err != nil || rec == nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, nativeAuthRecoveryTimeout)
	defer cancel()
	_ = p.accounts.MarkError(ctx, accountID, reason)
	if p.refresher == nil || !p.refresher.Available() {
		// 无法换票：直接复核登录态。
		p.markReloginIfInvalid(ctx, rec, reason)
		return
	}
	if _, recent := p.nativeAuthRefresh(accountID); !recent {
		p.forceRefreshForChat(ctx, accountID)
	}
	last, _ := p.nativeAuthRefresh(accountID)
	if last.refreshed {
		// 换到了新令牌仍然鉴权失败：复核登录态，确认是登录态失效而不是对话接口单独拒绝。
		p.markReloginIfInvalid(ctx, rec, reason)
		return
	}
	// 没有换到新令牌：吊销、过期、风控、缺少刷新令牌这类终态已由续期器写入账号状态。
	// 访问令牌按本地记录已经到期的，换票失败多半是一时故障，等待下次续期，不判死。
	if rec.TokenExpiresAt > 0 && rec.TokenExpiresAt <= time.Now().Unix() {
		return
	}
	// 访问令牌尚未到期却被拒，换票也没有成功：复核登录态，区分登录态失效与换票接口一时故障。
	p.markReloginIfInvalid(ctx, rec, reason)
}

// markReloginIfInvalid 复核登录态，上游明确拒绝时才标记需要重新登录。
func (p *Provider) markReloginIfInvalid(ctx context.Context, rec *account.Record, reason string) {
	state, _ := p.revalidateNativeSession(ctx, rec.ID)
	if state == account.SessionInvalid {
		if strings.TrimSpace(reason) == "" {
			reason = "buddy: upstream unauthorized"
		}
		_ = p.accounts.SetStatus(ctx, rec.ID, account.StatusRelogin, reason, 0)
	}
}

// revalidateNativeSession 用账号当前的访问令牌复核登录态（GET /console/accounts）。
func (p *Provider) revalidateNativeSession(ctx context.Context, accountID string) (account.SessionState, error) {
	rec, err := p.accounts.Get(ctx, accountID)
	if err != nil || rec == nil {
		return account.SessionUnknown, err
	}
	tokens, err := p.accounts.LoadTokens(ctx, accountID)
	if err != nil || tokens.AccessToken == "" {
		return account.SessionUnknown, err
	}
	domain := rec.Domain
	if domain == "" {
		domain = p.nativeClient().Domain()
	}
	return p.nativeClient().Revalidate(ctx, tokens.AccessToken, rec.UID, rec.EnterpriseID, domain)
}
