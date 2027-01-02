package account

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/egress"
)

// 令牌只剩这么多时间时紧急刷新。
const UrgentWindow = 600

// 刷新失败后的退避时长（秒）。
var FailureBackoff = []int64{300, 900, 3600, 21600}

// 上游判定令牌与设备不匹配的原因文本。
const MismatchReason = "native: token device not match"

// RefreshResult 描述一次账号令牌刷新结果。
type RefreshResult struct {
	AccountID  string
	OK         bool
	Skipped    bool
	Message    string
	Endpoint   string
	RetryAfter int64
}

// Refresher 负责账号令牌续期（参考 app/accounts/refresher.py）。
type Refresher struct {
	store          *Store
	client         *http.Client
	refreshWindow  int64
	interval       int64
	clientID       string
	appVersion     string
	ideVersion     string
	ideVersionCode string
	useDeviceInfo  bool
	enabled        bool
	shared         bool

	mu    sync.Mutex
	locks map[string]*sync.Mutex
}

// RefresherOptions 配置续期器。
type RefresherOptions struct {
	RefreshWindow int64
	Interval      int64
	ClientID      string
	AppVersion    string
	IDVersion     string
	IDVersionCode string
	UseDeviceInfo bool
	Enabled       bool
	Shared        bool
	HTTPClient    *http.Client
}

func NewRefresherWithOptions(store *Store, opts RefresherOptions) *Refresher {
	client := opts.HTTPClient
	if client == nil {
		client = egress.NewHTTPClient(30 * time.Second)
	}
	if opts.RefreshWindow < 60 {
		opts.RefreshWindow = 60
	}
	if opts.Interval < 30 {
		opts.Interval = 300
	}
	def := config.DefaultTraeProfile()
	if opts.ClientID == "" {
		opts.ClientID = def.ClientID
	}
	if opts.AppVersion == "" {
		opts.AppVersion = def.LoginAppVersion
	}
	if opts.IDVersion == "" {
		opts.IDVersion = opts.AppVersion
	}
	if opts.IDVersionCode == "" {
		opts.IDVersionCode = def.IDEVersionCode
	}
	return &Refresher{
		store: store, client: client, refreshWindow: opts.RefreshWindow, interval: opts.Interval,
		clientID: opts.ClientID, appVersion: opts.AppVersion, ideVersion: opts.IDVersion,
		ideVersionCode: opts.IDVersionCode, useDeviceInfo: opts.UseDeviceInfo, enabled: opts.Enabled,
		shared: opts.Shared, locks: map[string]*sync.Mutex{},
	}
}

func (r *Refresher) Enabled() bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.enabled
}

// Configure 热更新续期参数。
func (r *Refresher) Configure(opts RefresherOptions) {
	if r == nil {
		return
	}
	if opts.RefreshWindow < 60 {
		opts.RefreshWindow = 60
	}
	if opts.Interval < 30 {
		opts.Interval = 300
	}
	def := config.DefaultTraeProfile()
	if opts.ClientID == "" {
		opts.ClientID = def.ClientID
	}
	if opts.AppVersion == "" {
		opts.AppVersion = def.LoginAppVersion
	}
	if opts.IDVersion == "" {
		opts.IDVersion = opts.AppVersion
	}
	if opts.IDVersionCode == "" {
		opts.IDVersionCode = def.IDEVersionCode
	}
	r.mu.Lock()
	r.refreshWindow = opts.RefreshWindow
	r.interval = opts.Interval
	r.clientID = opts.ClientID
	r.appVersion = opts.AppVersion
	r.ideVersion = opts.IDVersion
	r.ideVersionCode = opts.IDVersionCode
	r.useDeviceInfo = opts.UseDeviceInfo
	r.enabled = opts.Enabled
	r.shared = opts.Shared
	r.mu.Unlock()
}

func (r *Refresher) lockFor(accountID string) *sync.Mutex {
	r.mu.Lock()
	defer r.mu.Unlock()
	lock := r.locks[accountID]
	if lock == nil {
		lock = &sync.Mutex{}
		r.locks[accountID] = lock
	}
	return lock
}

func (r *Refresher) setting(ctx context.Context, key, accountID string) string {
	return r.store.GetSetting(ctx, "refresh:"+key+":"+accountID)
}

func (r *Refresher) setSetting(ctx context.Context, key, accountID, value string) {
	_ = r.store.SetSetting(ctx, "refresh:"+key+":"+accountID, value)
}

func (r *Refresher) legacyOnly(ctx context.Context, accountID string) bool {
	return r.setting(ctx, "endpoint", accountID) == "legacy"
}

func (r *Refresher) retryAt(ctx context.Context, accountID string) int64 {
	n, _ := strconv.ParseInt(r.setting(ctx, "retry_at", accountID), 10, 64)
	return n
}

func (r *Refresher) noteFailure(ctx context.Context, accountID string) int64 {
	failures, _ := strconv.Atoi(r.setting(ctx, "failures", accountID))
	failures++
	idx := failures - 1
	if idx >= len(FailureBackoff) {
		idx = len(FailureBackoff) - 1
	}
	if idx < 0 {
		idx = 0
	}
	delay := FailureBackoff[idx]
	r.setSetting(ctx, "failures", accountID, strconv.Itoa(failures))
	r.setSetting(ctx, "retry_at", accountID, strconv.FormatInt(time.Now().Unix()+delay, 10))
	return delay
}

func (r *Refresher) noteSuccess(ctx context.Context, accountID string) {
	r.setSetting(ctx, "failures", accountID, "0")
	r.setSetting(ctx, "retry_at", accountID, "0")
}

// Refresh 刷新指定账号令牌。
func (r *Refresher) Refresh(ctx context.Context, accountID string, force bool) (RefreshResult, error) {
	return r.refresh(ctx, accountID, force, false)
}

// RefreshIgnoringEnabled 与 Refresh 行为一致，但不受全局 token_refresh_enabled 开关限制。
// 供管理端账号测试/Playground 等显式临期刷新场景使用。
func (r *Refresher) RefreshIgnoringEnabled(ctx context.Context, accountID string, force bool) (RefreshResult, error) {
	return r.refresh(ctx, accountID, force, true)
}

func (r *Refresher) refresh(ctx context.Context, accountID string, force, ignoreEnabled bool) (RefreshResult, error) {
	ctx = egress.WithAccount(ctx, "trae", accountID)
	res := RefreshResult{AccountID: accountID}
	record, err := r.store.Get(ctx, accountID)
	if err != nil {
		return res, err
	}
	if record == nil {
		res.Message = "account not found"
		return res, nil
	}
	if record.Status == StatusDisabled && record.CooldownUntil <= 0 {
		// 手动停用不续期；积分耗尽停用带冷却到期时间，令牌续期照常进行。
		res.OK, res.Skipped, res.Message = true, true, "disabled"
		return res, nil
	}
	if !ignoreEnabled && !r.Enabled() {
		res.OK, res.Skipped, res.Message = true, true, "token refresh disabled"
		return res, nil
	}
	lock := r.lockFor(accountID)
	deadline := time.Now().Add(45 * time.Second)
	for !lock.TryLock() {
		if time.Now().After(deadline) || ctx.Err() != nil {
			res.Message = "refresh already running"
			return res, nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	defer lock.Unlock()
	lease := ""
	if r.shared {
		name := "refresh:" + accountID
		owner := RuntimeOwnerID("refresh-" + accountID + ":")
		if !r.store.AcquireRuntimeLock(ctx, name, owner, 120*time.Second, 45*time.Second) {
			res.Message = "refresh already running"
			return res, nil
		}
		lease = owner
		defer r.store.ReleaseRuntimeLock(ctx, name, lease)
	}
	record, err = r.store.Get(ctx, accountID)
	if err != nil {
		return res, err
	}
	if record == nil {
		res.Message = "account removed"
		return res, nil
	}
	secrets, err := r.store.Secrets(ctx, accountID)
	if err != nil {
		return res, err
	}
	now := time.Now().Unix()
	if !force && secrets.TokenExpiresAt > 0 && secrets.TokenExpiresAt-now > r.refreshWindow {
		res.OK, res.Skipped, res.Message = true, true, "not due"
		return res, nil
	}
	retryAt := r.retryAt(ctx, accountID)
	if !force && retryAt > now {
		res.OK, res.Skipped, res.Message, res.RetryAfter = true, true, "waiting to retry", retryAt-now
		return res, nil
	}
	if secrets.RefreshToken == "" {
		if secrets.TokenExpiresAt > now {
			res.OK, res.Skipped, res.Message = true, true, "no refresh token; current token still valid"
			return res, nil
		}
		_ = r.store.SetStatus(ctx, accountID, StatusRelogin, "no refresh token", 0)
		res.Message = "refresh token missing; re-login required"
		return res, nil
	}
	device, err := r.store.Device(ctx, accountID)
	if err != nil {
		return res, err
	}
	privateKey, err := r.store.DevicePrivateKey(ctx, accountID)
	if err != nil {
		return res, err
	}
	var devPtr *DeviceProfile
	if device != nil {
		device.PrivateKeyPEM = privateKey
		devPtr = device
	}
	if devPtr == nil || device.DeviceName == "" || device.DeviceModel == "" || device.PublicKey == "" || privateKey == "" {
		norm := NormalizeDevice(devPtr, r.appVersion, r.ideVersion, r.ideVersionCode)
		if norm.PrivateKeyPEM == "" && privateKey != "" && norm.PublicKey != "" {
			norm.PrivateKeyPEM = privateKey
		}
		if norm.PublicKey == "" || norm.PrivateKeyPEM == "" {
			norm.PublicKey, norm.PrivateKeyPEM = GenerateKeypair()
		}
		if err := r.store.SetDevice(ctx, accountID, norm); err != nil {
			return res, err
		}
		device = &norm
		privateKey = norm.PrivateKeyPEM
		if privateKey == "" {
			privateKey, _ = r.store.DevicePrivateKey(ctx, accountID)
		}
	}
	host := record.Host
	if host == "" {
		host = DefaultAuthHost
	}
	clientID := record.ClientID
	if clientID == "" {
		clientID = r.clientID
	}
	exchanged, exErr := ExchangeRefreshToken(ctx, secrets.RefreshToken, ExchangeOptions{
		ClientID: clientID, UserID: record.UserID, Host: host,
		Device: device, PrivateKeyPEM: privateKey, IDEVersion: r.appVersion,
		UseDeviceInfo: r.useDeviceInfo, SkipNative: r.legacyOnly(ctx, accountID),
		HTTPClient: r.client, AccessToken: secrets.Token,
	})
	if exErr != nil {
		message := exErr.Error()
		retryAfter := r.noteFailure(ctx, accountID)
		authFailure := false
		for _, marker := range []string{"HTTP 400", "HTTP 401", "HTTP 403", "invalid_grant", "did not return a token"} {
			if strings.Contains(message, marker) {
				authFailure = true
				break
			}
		}
		switch {
		case strings.Contains(message, "HTTP 429"):
			_ = r.store.SetStatus(ctx, accountID, StatusCooldown, message, now+300)
		case authFailure:
			_ = r.store.SetStatus(ctx, accountID, StatusRelogin, message, 0)
		default:
			_ = r.store.MarkError(ctx, accountID, message)
		}
		detail := truncate(message, 500)
		if retryAfter > 0 {
			mins := retryAfter / 60
			if mins < 1 {
				mins = 1
			}
			detail += fmt.Sprintf("（%d 分钟后重试）", mins)
		}
		_ = r.store.LogEvent(ctx, accountID, "token_refresh_failed", detail)
		res.Message, res.RetryAfter = message, retryAfter
		return res, nil
	}
	endpoint := exchanged.Endpoint
	if endpoint == "" {
		endpoint = "legacy"
	}
	if endpoint == "native" {
		r.setSetting(ctx, "endpoint", accountID, "native")
	} else if exchanged.NativeError == MismatchReason {
		// 令牌不是用本设备密钥签发的：以后直接走旧接口，不再反复尝试原生接口。
		r.setSetting(ctx, "endpoint", accountID, "legacy")
	}
	r.noteSuccess(ctx, accountID)
	tokens := TokenBundle{
		Token:            exchanged.Token,
		RefreshToken:     firstNonEmpty(exchanged.RefreshToken, secrets.RefreshToken),
		TokenExpiresAt:   exchanged.TokenExpiresAt,
		RefreshExpiresAt: exchanged.RefreshExpiresAt,
	}
	if tokens.TokenExpiresAt == 0 {
		tokens.TokenExpiresAt = secrets.TokenExpiresAt
	}
	if tokens.RefreshExpiresAt == 0 {
		tokens.RefreshExpiresAt = secrets.RefreshExpiresAt
	}
	if err := r.store.UpdateTokens(ctx, accountID, tokens); err != nil {
		return res, err
	}
	if record.Status == StatusRelogin || record.Status == StatusCooldown {
		_ = r.store.SetStatus(ctx, accountID, StatusActive, "", 0)
	}
	// 官方刷新成功后立即 GetUserInfo 更新账号资料与区域；失败不影响刷新结果。
	r.refreshUserInfo(ctx, accountID, host, exchanged.Token)
	detail := "endpoint=" + endpoint
	if endpoint == "legacy" && exchanged.NativeError == MismatchReason {
		detail = "endpoint=legacy (token not bound to this device)"
	} else if endpoint == "legacy" && exchanged.NativeError != "" {
		nerr := exchanged.NativeError
		if len(nerr) > 160 {
			nerr = nerr[:160]
		}
		detail = fmt.Sprintf("endpoint=legacy (%s)", nerr)
	}
	_ = r.store.LogEvent(ctx, accountID, "token_refresh_ok", detail)
	res.OK, res.Message, res.Endpoint = true, "refreshed", endpoint
	return res, nil
}

// refreshUserInfo 在刷新成功后同步 GetUserInfo 资料；任何失败只跳过，不影响刷新。
func (r *Refresher) refreshUserInfo(ctx context.Context, accountID, host, token string) {
	result, err := FetchUserInfo(ctx, r.client, host, token, r.ideVersion)
	if err != nil || result == nil {
		return
	}
	profile := parseUserInfoProfile(result)
	if profile.Username != "" || profile.AvatarURL != "" || profile.Plan != "" {
		_ = r.store.UpdateProfile(ctx, accountID, profile.Username, profile.AvatarURL, profile.Plan)
	}
	if profile.UserTag != "" || profile.StoreRegion != "" || profile.StoreCountry != "" {
		_ = r.store.UpdateUserMeta(ctx, accountID, profile.UserTag, profile.StoreRegion, profile.StoreCountry)
	}
}

// DueAccounts 返回进入续期窗口的账号。
func (r *Refresher) DueAccounts(ctx context.Context) ([]AccountRecord, error) {
	if !r.enabled {
		return nil, nil
	}
	records, err := r.store.List(ctx)
	if err != nil {
		return nil, err
	}
	now := time.Now().Unix()
	var due []AccountRecord
	for _, rec := range records {
		if (rec.Status == StatusDisabled && rec.CooldownUntil <= 0) || rec.Status == StatusRelogin || rec.Status == StatusInvalid {
			continue
		}
		if !rec.HasRefreshToken {
			continue
		}
		if rec.TokenExpiresAt == 0 || rec.TokenExpiresAt-now <= r.refreshWindow {
			due = append(due, rec)
		}
	}
	return due, nil
}

// RefreshDue 依次刷新进入窗口的账号。
func (r *Refresher) RefreshDue(ctx context.Context) ([]RefreshResult, error) {
	due, err := r.DueAccounts(ctx)
	if err != nil {
		return nil, err
	}
	results := make([]RefreshResult, 0, len(due))
	for _, rec := range due {
		res, _ := r.Refresh(ctx, rec.ID, false)
		results = append(results, res)
	}
	return results, nil
}

// UrgentAccounts 返回令牌即将过期的账号。
func (r *Refresher) UrgentAccounts(ctx context.Context) ([]AccountRecord, error) {
	if !r.enabled {
		return nil, nil
	}
	records, err := r.store.List(ctx)
	if err != nil {
		return nil, err
	}
	now := time.Now().Unix()
	var due []AccountRecord
	for _, rec := range records {
		if (rec.Status == StatusDisabled && rec.CooldownUntil <= 0) || rec.Status == StatusRelogin || rec.Status == StatusInvalid {
			continue
		}
		if !rec.HasRefreshToken || rec.TokenExpiresAt == 0 {
			continue
		}
		if rec.TokenExpiresAt-now <= UrgentWindow {
			due = append(due, rec)
		}
	}
	return due, nil
}

// ClearExpiredCooldowns 把冷却到期的账号恢复为 active。
func (r *Refresher) ClearExpiredCooldowns(ctx context.Context) error {
	records, err := r.store.List(ctx)
	if err != nil {
		return err
	}
	now := time.Now().Unix()
	for _, rec := range records {
		if (rec.Status == StatusCooldown || rec.Status == StatusDisabled) && rec.CooldownUntil > 0 && rec.CooldownUntil <= now {
			_ = r.store.SetStatus(ctx, rec.ID, StatusActive, "", 0)
		}
	}
	return nil
}
