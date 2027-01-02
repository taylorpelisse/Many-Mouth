package trae

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/backends/trae/maintenance"
	"github.com/many-mouth/many-mouth/internal/backends/trae/media"
	"github.com/many-mouth/many-mouth/internal/backends/trae/upstream"
	"github.com/many-mouth/many-mouth/internal/core/checkinslot"
	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/credit"
	"github.com/many-mouth/many-mouth/internal/core/egress"
	"github.com/many-mouth/many-mouth/internal/core/model"
	"github.com/many-mouth/many-mouth/internal/core/security"
	"github.com/many-mouth/many-mouth/internal/core/store"
)

// --- 账号管理 ---

// ListAccounts 返回全部账号。
func (p *Provider) ListAccounts(ctx context.Context) ([]account.AccountRecord, error) {
	return p.accounts.List(ctx)
}

// GetAccount 返回单个账号。
func (p *Provider) GetAccount(ctx context.Context, accountID string) (*account.AccountRecord, error) {
	return p.accounts.Get(ctx, accountID)
}

// ExportAllAccounts 导出全部 Trae 账号为扁平 JSON（可回导结构），供卸载备份使用。
// 只构造账号存储，不启动 provider 的后台循环。
func ExportAllAccounts(ctx context.Context, cfg *config.Config, db *store.DB) ([]map[string]any, error) {
	var codec account.Codec
	conc := 0
	if cfg != nil {
		conc = cfg.DefaultConcurrency
		if box, err := security.NewSecretBox(cfg.MasterKey); err == nil && box != nil {
			codec = box
		}
	}
	return exportAccountsFrom(ctx, account.NewStore(db, codec, conc))
}

// ExportAccounts 导出全部账号为扁平 JSON 可回导结构。
func (p *Provider) ExportAccounts(ctx context.Context) ([]map[string]any, error) {
	return exportAccountsFrom(ctx, p.accounts)
}

func exportAccountsFrom(ctx context.Context, st *account.Store) ([]map[string]any, error) {
	records, err := st.List(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]map[string]any, 0, len(records))
	for _, rec := range records {
		secrets, _ := st.Secrets(ctx, rec.ID)
		device, _ := st.Device(ctx, rec.ID)
		privateKey, _ := st.DevicePrivateKey(ctx, rec.ID)
		item := map[string]any{
			"uid": rec.UserID, "accountId": rec.Username, "access": secrets.Token,
			"refresh": secrets.RefreshToken, "expires": secrets.TokenExpiresAt,
			"refreshExpires": secrets.RefreshExpiresAt, "host": rec.Host, "clientId": rec.ClientID,
			"label": rec.Label, "note": rec.Note, "plan": rec.Plan, "source": rec.Source,
			"status": rec.Status, "concurrencyLimit": rec.ConcurrencyLimit,
			"modelRequestsEnabled": rec.ModelRequestsEnabled, "poolId": rec.PoolID,
		}
		if device != nil {
			item["machineId"] = device.MachineID
			item["deviceId"] = device.DeviceID
			item["deviceBrand"] = device.Brand
			item["deviceCPU"] = device.CPU
			item["osInfo"] = device.OSName
			item["osVersion"] = device.OSRelease
			item["osVersionName"] = device.OSVersion
			item["devicePublicKey"] = device.PublicKey
			item["devicePrivateKey"] = privateKey
		}
		out = append(out, item)
	}
	return out, nil
}

// DeleteAccount 删除账号；删除前尽力吊销服务端 refresh token。
func (p *Provider) DeleteAccount(ctx context.Context, accountID, actor string) error {
	if actor == "" {
		actor = "admin"
	}
	p.revokeAccountRefreshToken(ctx, accountID)
	return p.accounts.Delete(ctx, accountID, actor)
}

func (p *Provider) revokeAccountRefreshToken(ctx context.Context, accountID string) {
	rec, err := p.accounts.Get(ctx, accountID)
	if err != nil || rec == nil {
		return
	}
	secrets, err := p.accounts.Secrets(ctx, accountID)
	if err != nil || (secrets.RefreshToken == "" && secrets.Token == "") {
		return
	}
	device, _ := p.accounts.Device(ctx, accountID)
	host, clientID := rec.Host, rec.ClientID
	if p.cfg != nil {
		if host == "" {
			host = p.cfg.TraeAuthHost
		}
		if clientID == "" {
			clientID = p.cfg.TraeClientID
		}
	}
	opts := account.ClearRefreshTokenOptions{
		Host: host, AccessToken: secrets.Token, ClientID: firstNonEmpty(clientID, account.DefaultClientID),
		PlatformCode: "TRAE", HTTPClient: p.client, Timeout: 5 * time.Second,
	}
	if device != nil {
		opts.DeviceID = device.DeviceID
		opts.MachineID = device.MachineID
	}
	revokeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := account.ClearRefreshToken(revokeCtx, secrets.RefreshToken, opts); err != nil {
		log.Printf("[trae] ClearRefreshToken %s failed: %v", accountID, err)
	}
}

// SetAccountDisabled 启用/停用账号。
func (p *Provider) SetAccountDisabled(ctx context.Context, accountID string, disabled bool) error {
	if disabled {
		return p.accounts.SetStatus(ctx, accountID, account.StatusDisabled, "disabled by admin", 0)
	}
	return p.accounts.SetStatus(ctx, accountID, account.StatusActive, "", 0)
}

// UpdateAccount 更新账号资料字段（空串表示不改）。
type AccountUpdate struct {
	Label            *string
	Note             *string
	Username         string
	AvatarURL        string
	Plan             string
	ConcurrencyLimit *int
	ModelRequests    *bool
	PoolID           *string
}

func (p *Provider) UpdateAccount(ctx context.Context, accountID string, update AccountUpdate) error {
	if update.Username != "" || update.AvatarURL != "" || update.Plan != "" {
		if err := p.accounts.UpdateProfile(ctx, accountID, update.Username, update.AvatarURL, update.Plan); err != nil {
			return err
		}
	}
	if update.Label != nil {
		if err := p.accounts.SetLabel(ctx, accountID, *update.Label); err != nil {
			return err
		}
	}
	if update.Note != nil {
		if err := p.accounts.SetNote(ctx, accountID, *update.Note); err != nil {
			return err
		}
	}
	if update.ConcurrencyLimit != nil {
		if err := p.accounts.SetConcurrency(ctx, accountID, *update.ConcurrencyLimit); err != nil {
			return err
		}
	}
	if update.ModelRequests != nil {
		if err := p.accounts.SetModelRequests(ctx, accountID, *update.ModelRequests); err != nil {
			return err
		}
	}
	if update.PoolID != nil {
		if err := p.accounts.SetPool(ctx, accountID, *update.PoolID); err != nil {
			return err
		}
	}
	return nil
}

// SetAccountOrder 重排全部账号的展示顺序。
func (p *Provider) SetAccountOrder(ctx context.Context, accountIDs []string) ([]string, error) {
	return p.accounts.SetOrder(ctx, accountIDs)
}

// SetAccountPoolOrder 只重排某个账号池内的展示顺序，不影响全局和其他池。
func (p *Provider) SetAccountPoolOrder(ctx context.Context, poolID string, accountIDs []string) ([]string, error) {
	return p.accounts.SetPoolOrder(ctx, poolID, accountIDs)
}

// SetAccountModelRequests 开启/关闭账号模型请求。
func (p *Provider) SetAccountModelRequests(ctx context.Context, accountID string, enabled bool) error {
	return p.accounts.SetModelRequests(ctx, accountID, enabled)
}

// SetAccountPool 设置账号所属池。
func (p *Provider) SetAccountPool(ctx context.Context, accountID, poolID string) error {
	return p.accounts.SetPool(ctx, accountID, poolID)
}

// AccountEvents 查询账号事件。
func (p *Provider) AccountEvents(ctx context.Context, accountID string, limit int, before int64, category string) ([]account.Event, error) {
	return p.accounts.Events(ctx, accountID, limit, before, category)
}

// AccountEventCounts 统计账号事件分类条数。
func (p *Provider) AccountEventCounts(ctx context.Context, accountID string) (map[string]int, error) {
	return p.accounts.EventCounts(ctx, accountID)
}

// AccountCredits 返回本地缓存积分信息。
func (p *Provider) AccountCredits(ctx context.Context, accountID string) map[string]any {
	return p.accounts.CachedCredit(ctx, accountID, 7*config.SecondsPerDay, 12)
}

func (p *Provider) setDeviceMarkers(ctx context.Context, accountID, mode, registered string) {
	if p == nil || p.accounts == nil || accountID == "" {
		return
	}
	_ = p.accounts.SetSetting(ctx, "device:mode:"+accountID, mode)
	_ = p.accounts.SetSetting(ctx, "device:registered:"+accountID, registered)
}

type importOptions struct {
	label          string
	actor          string
	poolID         string
	replaceDevice  bool
	keepRealDevice bool
}

type importResult struct {
	record           *account.AccountRecord
	created          bool
	deviceRegistered bool
	deviceError      string
}

// importAccount 是所有导入路径共用的唯一入口：写入账号与设备后统一完成设备注册。
func (p *Provider) importAccount(ctx context.Context, imported *account.ImportedAccount, opts importOptions) (*importResult, error) {
	if imported == nil {
		return nil, errors.New("trae: nil imported account")
	}
	appVersion, ideVersion, ideVersionCode := p.importVersions()
	device := imported.Device
	if device.MachineID == "" && device.DeviceID == "" {
		device = account.BuildDevice(appVersion, ideVersion, ideVersionCode, imported.Profile.UserID, "")
	}
	imported.Device = device
	imported.Profile.Device = &device
	if opts.actor == "" {
		opts.actor = firstNonEmpty(imported.Profile.Source, "import")
	}
	rec, created, err := p.accounts.AddImported(ctx, imported, opts.label, opts.actor, opts.replaceDevice)
	if err != nil {
		return nil, err
	}
	// 所有导入路径都在注册设备前统一落账号池，后续抖动与补注册按池内账号判断。
	if opts.poolID != "" {
		if err := p.accounts.SetPool(ctx, rec.ID, opts.poolID); err == nil {
			if updated, _ := p.accounts.Get(ctx, rec.ID); updated != nil {
				rec = updated
			}
		}
	}
	result := &importResult{record: rec, created: created}
	needRegister := true
	if opts.keepRealDevice {
		// OAuth PKCE 令牌绑定真实登录设备：保留导入设备并视为已注册，不做 AHA 模拟设备注册。
		p.setDeviceMarkers(ctx, rec.ID, "imported", "1")
		result.deviceRegistered = true
		needRegister = false
	} else if !opts.replaceDevice {
		marker := p.accounts.GetSetting(ctx, "device:mode:"+rec.ID)
		registered := p.accounts.GetSetting(ctx, "device:registered:"+rec.ID)
		current, _ := p.accounts.Device(ctx, rec.ID)
		if marker == "simulate" && registered == "1" && isSimulatedDevice(current) {
			result.deviceRegistered = true
			needRegister = false
		}
	}
	p.waitImportRegisterJitter(ctx, rec.PoolID)
	if needRegister {
		if _, regErr := p.registerAccountDevice(ctx, rec.ID); regErr != nil {
			p.setDeviceMarkers(ctx, rec.ID, "simulate", "0")
			result.deviceError = regErr.Error()
		} else {
			p.setDeviceMarkers(ctx, rec.ID, "simulate", "1")
			result.deviceRegistered = true
		}
	}
	// 导入/更新账号后顺带刷新一次积分，失败不影响导入结果；与注册共用上面的 1-5 秒池内抖动。
	if p != nil {
		if result.created {
			_ = credit.SetPendingReason(ctx, p.db, credit.ProviderTrae, rec.ID, "account_add")
		}
		creditCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		_, _ = p.RefreshAccountCredits(creditCtx, rec.ID)
		cancel()
	}
	return result, nil
}

// importRegisterDelayWithSettings 按设置的账号间隔与随机抖动计算批量导入注册前的等待。
func importRegisterDelayWithSettings(count, base, jitter int) time.Duration {
	if count <= 2 {
		return 0
	}
	if base < 0 {
		base = 0
	}
	if jitter < 0 {
		jitter = 0
	}
	if base == 0 && jitter == 0 {
		return 0
	}
	delay := time.Duration(base) * time.Second
	if jitter > 0 {
		delay += time.Duration(rand.Float64() * float64(jitter) * float64(time.Second))
	}
	return delay
}

// waitImportRegisterJitter 在对应账号池 1 分钟内新出现账号超过 2 个时，为导入后的设备注册/积分刷新加入 1-5 秒随机抖动，避免突发风控。
func (p *Provider) waitImportRegisterJitter(ctx context.Context, poolID string) {
	if p == nil || p.db == nil || p.db.Read() == nil {
		return
	}
	var count int
	since := time.Now().Add(-time.Minute).Unix()
	if err := p.db.Read().QueryRowContext(ctx,
		"SELECT COUNT(*) FROM accounts WHERE created_at >= ? AND COALESCE(pool_id, '') = ?", since, poolID).Scan(&count); err != nil {
		return
	}
	base, jitter := 1, 4
	if p.cfg != nil {
		base, jitter = p.cfg.AccountStaggerSeconds, p.cfg.AccountJitterSeconds
	}
	delay := importRegisterDelayWithSettings(count, base, jitter)
	if delay <= 0 {
		return
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

// registerAccountDevice 把账号设备整理为可注册的模拟设备并向 AHA 注册，成功后写回合法 device_id。
func (p *Provider) registerAccountDevice(ctx context.Context, accountID string) (string, error) {
	device, err := p.accounts.Device(ctx, accountID)
	if err != nil {
		return "", err
	}
	privateKey, _ := p.accounts.DevicePrivateKey(ctx, accountID)
	appVersion, ideVersion, ideVersionCode := p.importVersions()
	var source account.DeviceProfile
	if device != nil {
		source = *device
	}
	if source.PrivateKeyPEM == "" {
		source.PrivateKeyPEM = privateKey
	}
	normalized := account.EnsureSimulatedDevice(source, appVersion, ideVersion, ideVersionCode)
	if err := p.accounts.SetDevice(ctx, accountID, normalized); err != nil {
		return "", err
	}
	deviceID, err := account.RegisterDevice(ctx, normalized, p.client)
	if err != nil {
		return "", err
	}
	normalized.DeviceID = deviceID
	if err := p.accounts.SetDevice(ctx, accountID, normalized); err != nil {
		return "", err
	}
	_ = p.accounts.LogEvent(ctx, accountID, "account_device_registered", "device_id="+deviceID)
	return deviceID, nil
}

// importVersions 返回导入设备/账号使用的客户端版本配置。
func (p *Provider) importVersions() (string, string, string) {
	var cfg *config.Config
	if p != nil {
		cfg = p.cfg
	}
	profile := cfg.TraeProfile()
	return profile.LoginAppVersion, profile.IDEVersion, profile.IDEVersionCode
}

func (p *Provider) buildDevice(userID string) account.DeviceProfile {
	appVersion, ideVersion, ideVersionCode := p.importVersions()
	return account.BuildDevice(appVersion, ideVersion, ideVersionCode, userID, "")
}

// ImportManual 手动导入账号。
func (p *Provider) ImportManual(ctx context.Context, in account.ManualAccount, poolID string) (*account.AccountRecord, bool, error) {
	appVersion, ideVersion, ideVersionCode := p.importVersions()
	device := in.Device
	if device == nil || (device.MachineID == "" && device.DeviceID == "") {
		d := account.BuildDevice(appVersion, ideVersion, ideVersionCode, in.UserID, "")
		device = &d
	}
	imported := &account.ImportedAccount{
		Profile: in,
		Tokens: account.TokenBundle{
			Token: in.Token, RefreshToken: in.RefreshToken,
			TokenExpiresAt: in.TokenExpiresAt, RefreshExpiresAt: in.RefreshExpiresAt,
		},
		Device: *device,
	}
	res, err := p.importAccount(ctx, imported, importOptions{label: in.Label, actor: firstNonEmpty(in.Source, "manual"), poolID: poolID})
	if err != nil {
		return nil, false, err
	}
	return res.record, res.created, nil
}

// ImportJSON 导入扁平导出 JSON（支持 {"accounts":[...]} 或数组）。
func (p *Provider) ImportJSON(ctx context.Context, data []byte, label, poolID string) ([]map[string]any, error) {
	var raw any
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("JSON 格式不正确：%w", err)
	}
	items, err := account.FlatImportAccounts(raw)
	if err != nil {
		return nil, err
	}
	results := make([]map[string]any, 0, len(items))
	appVersion, ideVersion, ideVersionCode := p.importVersions()
	for idx, item := range items {
		imported, realDevice, err := account.ParseFlatAccount(item, appVersion, ideVersion, ideVersionCode)
		if err != nil {
			results = append(results, map[string]any{"index": idx, "ok": false, "error": err.Error()})
			continue
		}
		res, err := p.importAccount(ctx, imported, importOptions{
			label: label, actor: "json_import", poolID: poolID, replaceDevice: realDevice,
		})
		if err != nil {
			results = append(results, map[string]any{"index": idx, "ok": false, "error": err.Error()})
			continue
		}
		entry := map[string]any{
			"index": idx, "ok": true, "account_id": res.record.ID,
			"user_id": res.record.UserID, "created": res.created,
			"device_registered": res.deviceRegistered,
		}
		if res.deviceError != "" {
			entry["device_error"] = res.deviceError
		}
		results = append(results, entry)
	}
	return results, nil
}

// ImportLocal 扫描并导入本机 Trae 客户端账号。
func (p *Provider) ImportLocal(ctx context.Context, poolID string) ([]map[string]any, error) {
	appVersion, ideVersion, ideVersionCode := p.importVersions()
	found := account.DiscoverLocalAccounts(appVersion, ideVersion, ideVersionCode)
	results := make([]map[string]any, 0, len(found))
	for _, item := range found {
		res, err := p.importAccount(ctx, item.Account, importOptions{actor: "local_import", poolID: poolID})
		if err != nil {
			results = append(results, map[string]any{"edition": item.Edition, "storage_path": item.StoragePath, "ok": false, "error": err.Error()})
			continue
		}
		entry := map[string]any{
			"edition": item.Edition, "storage_path": item.StoragePath, "ok": true,
			"account_id": res.record.ID, "user_id": res.record.UserID, "created": res.created,
			"device_registered": res.deviceRegistered,
		}
		if res.deviceError != "" {
			entry["device_error"] = res.deviceError
		}
		results = append(results, entry)
	}
	return results, nil
}

// ImportFromStorage 从指定 storage.json 路径或目录导入。
func (p *Provider) ImportFromStorage(ctx context.Context, path, edition, poolID string) (*account.AccountRecord, bool, error) {
	if edition == "" {
		edition = "cn"
	}
	appVersion, ideVersion, ideVersionCode := p.importVersions()
	imported, err := account.ImportFromPath(path, edition, account.DefaultClientID, account.DefaultAuthHost, appVersion, ideVersion, ideVersionCode, "local_import")
	if err != nil {
		return nil, false, err
	}
	res, err := p.importAccount(ctx, imported, importOptions{actor: "storage_import", poolID: poolID})
	if err != nil {
		return nil, false, err
	}
	return res.record, res.created, nil
}

// ImportFromOAuth 从 OAuth 回调参数导入账号（授权码链路令牌绑定真实登录设备）。
func (p *Provider) ImportFromOAuth(ctx context.Context, callback map[string]any, deviceData map[string]any, poolID string) (*account.AccountRecord, bool, error) {
	imported, err := account.ImportFromCallback(ctx, callback, account.CallbackOptions{
		DeviceData: deviceData, DefaultClientID: p.cfg.TraeClientID, DefaultHost: p.cfg.TraeAuthHost,
		AppVersion: p.cfg.LoginAppVersion, IDEVersion: p.cfg.IDEVersion, IDEVersionCode: p.cfg.IDEVersionCode,
		HTTPClient: p.client,
	})
	if err != nil {
		return nil, false, err
	}
	res, err := p.importAccount(ctx, imported, importOptions{actor: "web_oauth", poolID: poolID, keepRealDevice: true})
	if err != nil {
		return nil, false, err
	}
	return res.record, res.created, nil
}

// CreateImportCode 签发导入码。
func (p *Provider) CreateImportCode(ctx context.Context, createdBy string, ttl int, poolID string) (string, int64, error) {
	if createdBy == "" {
		createdBy = "admin"
	}
	if ttl <= 0 {
		ttl = p.cfg.ImportCodeTTL
	}
	return p.accounts.CreateImportCode(ctx, createdBy, ttl, poolID)
}

// RevokeImportCodes 作废所有未使用的导入码，关闭当前登录助手。
func (p *Provider) RevokeImportCodes(ctx context.Context) error {
	return p.accounts.RevokeImportCodes(ctx)
}

// ValidateImportCode 校验导入码。
func (p *Provider) ValidateImportCode(ctx context.Context, code string) bool {
	return p.accounts.ValidateImportCode(ctx, code)
}

// ConsumeImportCode 核销导入码。
func (p *Provider) ConsumeImportCode(ctx context.Context, code string) bool {
	return p.accounts.ConsumeImportCode(ctx, code)
}

// RefreshAccountToken 刷新指定账号令牌。
func (p *Provider) RefreshAccountToken(ctx context.Context, accountID string, force bool) (account.RefreshResult, error) {
	if p.refresher == nil {
		return account.RefreshResult{AccountID: accountID, Message: "refresher unavailable"}, nil
	}
	return p.refresher.Refresh(ctx, accountID, force)
}

// RefreshAllTokens 刷新所有到期账号令牌。
func (p *Provider) RefreshAllTokens(ctx context.Context) ([]account.RefreshResult, error) {
	if p.refresher == nil {
		return nil, nil
	}
	return p.refresher.RefreshDue(ctx)
}

// RefreshAccountCredits 从上游刷新单个账号积分。
func (p *Provider) RefreshAccountCredits(ctx context.Context, accountID string) (map[string]any, error) {
	rec, err := p.accounts.Get(ctx, accountID)
	if err != nil || rec == nil {
		return nil, errors.New("account not found")
	}
	secrets, err := p.accounts.Secrets(ctx, accountID)
	if err != nil || secrets.Token == "" {
		return nil, errors.New("account has no token")
	}
	device, _ := p.accounts.Device(ctx, accountID)
	opts := p.activityOptions()
	res := upstream.CreditUsage(ctx, p.client, opts, secrets.Token, device)
	if !res.OK || res.Raw == nil {
		_ = p.accounts.LogEvent(ctx, accountID, "credit_refresh_failed", res.Message)
		return nil, errors.New(firstNonEmpty(res.Message, "credit refresh failed"))
	}
	balance, used, err := p.accounts.ApplyCreditUsage(ctx, accountID, res.Raw)
	if err != nil {
		return nil, err
	}
	// 积分刷新后按余额同步账号状态：0 积分立刻进入「用尽·仅签到」停用（与 4008 同一冷却，默认 7 天），
	// 停用模型请求但继续自动签到；只有刷新余额大于 500 才自动解除。
	if balance != nil {
		_ = p.accounts.MarkCreditsExhaustedIfZero(ctx, accountID, *balance, int64(p.cfg.CreditExhaustedCooldownFor(providerID)))
	}
	plan := account.ExtractPlan(res.Raw, rec.Plan)
	if plan != "" && plan != rec.Plan {
		_ = p.accounts.UpdateProfile(ctx, accountID, "", "", plan)
	}
	result := map[string]any{"balance": nil, "used_today": nil, "plan": plan}
	if balance != nil {
		result["balance"] = *balance
	}
	if used != nil {
		result["used_today"] = *used
	}
	_ = p.accounts.LogEvent(ctx, accountID, "credit_refresh_ok", fmt.Sprintf("balance=%v", result["balance"]))
	return result, nil
}

// MarkSnapshotCreditExhausted 在积分快照可用余额归零时直接把账号置为「积分用尽」停用（用尽·仅签到），
// 冷却秒数取通用积分耗尽冻结设置，与上游刷新余额为 0 的处理一致；手动停用、待重登等状态不受影响。
func (p *Provider) MarkSnapshotCreditExhausted(ctx context.Context, accountID string) {
	if p == nil || p.accounts == nil || accountID == "" {
		return
	}
	cctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if p.db != nil {
		_ = credit.SetZero(cctx, p.db, credit.ProviderTrae, accountID)
	}
	cooldown := int64(p.cfg.CreditExhaustedCooldownFor(providerID))
	_ = p.accounts.MarkCreditsExhaustedIfZero(cctx, accountID, 0, cooldown)
}

// TestAccount 测试账号可用性（原生 IDE/SOLO 配置）。
func (p *Provider) TestAccount(ctx context.Context, accountID string) (map[string]any, error) {
	rec, err := p.accounts.Get(ctx, accountID)
	if err != nil || rec == nil {
		return nil, errors.New("account not found")
	}
	secrets, err := p.accounts.Secrets(ctx, accountID)
	if err != nil || secrets.Token == "" {
		return nil, errors.New("account has no token")
	}
	device, _ := p.accounts.Device(ctx, accountID)
	if device == nil {
		d := p.buildDevice(rec.UserID)
		device = &d
	}
	detail, ideErr := upstream.IDEDetailParam(ctx, p.client, p.endpoints, secrets.Token, rec.UserID, *device, "chat_v3")
	ide := map[string]any{"ok": ideErr == nil}
	if ideErr != nil {
		ide["error"] = ideErr.Error()
	} else {
		ide["configs"] = parseIDEDetailConfigs(detail)
	}
	return map[string]any{"ok": ideErr == nil, "ide": ide}, nil
}

func parseIDEDetailConfigs(raw json.RawMessage) []map[string]any {
	configs := []map[string]any{}
	var data map[string]any
	if len(raw) == 0 || json.Unmarshal(raw, &data) != nil || data == nil {
		return configs
	}
	rows, _ := data["config_info_list"].([]any)
	if rows == nil {
		if nested, ok := data["data"].(map[string]any); ok {
			rows, _ = nested["config_info_list"].([]any)
		}
	}
	for _, item := range rows {
		row, ok := item.(map[string]any)
		if !ok {
			continue
		}
		configName := stringValue(row["config_name"])
		if configName == "" {
			configName = stringValue(row["name"])
		}
		modelNames := []string{}
		if details, ok := row["model_detail_list"].([]any); ok {
			for _, rawDetail := range details {
				if detail, ok := rawDetail.(map[string]any); ok {
					if name := stringValue(detail["model_name"]); name != "" {
						modelNames = append(modelNames, name)
					}
				}
			}
		}
		configs = append(configs, map[string]any{
			"config_name": configName, "usage": stringValue(row["usage"]), "model_names": modelNames,
		})
	}
	return configs
}

// DeviceStatus 返回账号设备状态。
func (p *Provider) DeviceStatus(ctx context.Context, accountID string) (map[string]any, error) {
	rec, err := p.accounts.Get(ctx, accountID)
	if err != nil || rec == nil {
		return nil, errors.New("account not found")
	}
	device, err := p.accounts.Device(ctx, accountID)
	if err != nil {
		return nil, err
	}
	privateKey, _ := p.accounts.DevicePrivateKey(ctx, accountID)
	return map[string]any{
		"account_id": accountID, "has_device": device != nil, "device": device,
		"has_private_key": privateKey != "", "has_public_key": device != nil && device.PublicKey != "",
	}, nil
}

// EnsureAccountDevice 补齐/规范化账号设备指纹。
func (p *Provider) EnsureAccountDevice(ctx context.Context, accountID string) (*account.DeviceProfile, error) {
	rec, err := p.accounts.Get(ctx, accountID)
	if err != nil || rec == nil {
		return nil, errors.New("account not found")
	}
	device, _ := p.accounts.Device(ctx, accountID)
	privateKey, _ := p.accounts.DevicePrivateKey(ctx, accountID)
	var ptr *account.DeviceProfile
	if device != nil {
		device.PrivateKeyPEM = privateKey
		ptr = device
	}
	if device == nil || device.MachineID == "" || device.DeviceID == "" || device.PublicKey == "" || device.PrivateKeyPEM == "" {
		appVersion, ideVersion, ideVersionCode := p.importVersions()
		norm := account.NormalizeDevice(ptr, appVersion, ideVersion, ideVersionCode)
		if norm.PrivateKeyPEM == "" && privateKey != "" {
			norm.PrivateKeyPEM = privateKey
		}
		if norm.PublicKey == "" || norm.PrivateKeyPEM == "" {
			norm.PublicKey, norm.PrivateKeyPEM = account.GenerateKeypair()
		}
		if err := p.accounts.SetDevice(ctx, accountID, norm); err != nil {
			return nil, err
		}
		return &norm, nil
	}
	return device, nil
}

// RegisterAccountDevice 为账号设备调用 AHA 注册接口并写入 device_id。
func (p *Provider) RegisterAccountDevice(ctx context.Context, accountID string) (string, error) {
	if _, err := p.EnsureAccountDevice(ctx, accountID); err != nil {
		return "", err
	}
	poolID := ""
	if rec, err := p.accounts.Get(ctx, accountID); err == nil && rec != nil {
		poolID = rec.PoolID
	}
	p.waitImportRegisterJitter(ctx, poolID)
	deviceID, err := p.registerAccountDevice(ctx, accountID)
	if err != nil {
		p.setDeviceMarkers(ctx, accountID, "simulate", "0")
		return "", err
	}
	p.setDeviceMarkers(ctx, accountID, "simulate", "1")
	return deviceID, nil
}

// AccountModels 返回指定账号可见的模型列表。
func (p *Provider) AccountModels(ctx context.Context, accountID string) ([]model.Model, error) {
	return p.Models(ctx)
}

// --- 目录 ---

// RefreshCatalog 主动拉取模型目录并写入快照。
func (p *Provider) RefreshCatalog(ctx context.Context, force bool) (map[string]any, error) {
	if p.maintenance != nil {
		if target := p.maintenance.CatalogAccount(ctx, true); target != nil {
			return p.RefreshCatalogForAccount(ctx, target.ID, force)
		}
		return p.loadCatalog(ctx)
	}
	records, err := p.accounts.List(ctx)
	if err != nil {
		return nil, err
	}
	var target *account.AccountRecord
	for i := range records {
		if records[i].Status == account.StatusActive && records[i].ModelRequestsEnabled {
			target = &records[i]
			break
		}
	}
	if target == nil {
		return p.loadCatalog(ctx)
	}
	return p.RefreshCatalogForAccount(ctx, target.ID, force)
}

// RefreshCatalogForAccount 使用指定账号拉取目录快照并落库，参考 main.py refresh_catalog。
func (p *Provider) RefreshCatalogForAccount(ctx context.Context, accountID string, force bool) (map[string]any, error) {
	if p == nil || p.accounts == nil {
		return nil, errors.New("account store unavailable")
	}
	needIDE := force || p.catalogCache == nil || !p.catalogCache.Fresh(upstream.IDEScope) || !p.catalogVersionMatches(upstream.IDEScope)
	if !needIDE {
		merged, err := p.loadCatalog(ctx)
		if err != nil {
			return nil, err
		}
		return merged, nil
	}
	var rec *account.AccountRecord
	if accountID != "" {
		rec, _ = p.accounts.Get(ctx, accountID)
	}
	if rec == nil {
		if p.maintenance != nil {
			rec = p.maintenance.CatalogAccount(ctx, true)
		}
	}
	if rec == nil {
		merged, err := p.loadCatalog(ctx)
		if err != nil {
			return nil, err
		}
		return merged, nil
	}
	secrets, err := p.accounts.Secrets(ctx, rec.ID)
	if err != nil {
		return nil, err
	}
	if secrets.TokenExpiresAt > 0 && secrets.TokenExpiresAt <= time.Now().Unix()+60 && secrets.RefreshToken != "" && p.refresher != nil {
		_, _ = p.refresher.Refresh(ctx, rec.ID, true)
		if latest, lerr := p.accounts.Get(ctx, rec.ID); lerr == nil && latest != nil {
			rec = latest
		}
		secrets, err = p.accounts.Secrets(ctx, rec.ID)
		if err != nil {
			return nil, err
		}
	}
	if secrets.Token == "" {
		return nil, errors.New("account has no token")
	}
	device, err := p.EnsureAccountDevice(ctx, rec.ID)
	if err != nil || device == nil {
		d := p.buildDevice(rec.UserID)
		device = &d
	}
	payload := upstream.FetchCatalog(ctx, p.endpoints, secrets.Token, rec.UserID, *device, upstream.CatalogFetchOptions{
		IncludeIDE: needIDE, Client: p.client, Config: p.cfg,
	})
	groups, _ := payload["groups"].(map[string]any)
	ideGroups := map[string]any{}
	for key, group := range groups {
		if key != "remote" && key != "work" {
			ideGroups[key] = group
		}
	}
	countModels := func(items map[string]any) int {
		total := 0
		for _, raw := range items {
			if group, ok := raw.(map[string]any); ok {
				total += intValue(group["model_count"])
			}
		}
		return total
	}
	errorsMap := normalizeCatalogErrors(payload["errors"])
	fetchedAt := payload["fetched_at"]
	if p.catalogCache != nil && needIDE && len(ideGroups) > 0 {
		p.catalogCache.Put(ctx, upstream.IDEScope, map[string]any{
			"groups": ideGroups, "errors": errorsMap, "fetched_at": fetchedAt,
			"version_codes": p.catalogVersionCodes(), "model_count": countModels(ideGroups),
		}, rec.ID)
	}
	merged, err := p.loadCatalog(ctx)
	if err != nil {
		return nil, err
	}
	if _, ok := merged["errors"]; !ok {
		merged["errors"] = errorsMap
	}
	if _, ok := merged["fetched_at"]; !ok {
		merged["fetched_at"] = fetchedAt
	}
	if _, ok := merged["model_count"]; !ok {
		groups, _ := merged["groups"].(map[string]any)
		merged["model_count"] = countModels(groups)
	}
	merged["ok"] = len(mapKeysOf(merged["groups"])) > 0
	merged["account_id"] = rec.ID
	merged["account"] = accountPublicMap(rec)
	return merged, nil
}

func (p *Provider) catalogVersionCodes() map[string]any {
	cfg := p.cfg
	if cfg == nil {
		return map[string]any{}
	}
	return map[string]any{"ide_version_code": cfg.IDEVersionCode, "visibility_filter": "v1"}
}

func (p *Provider) catalogVersionMatches(scope string) bool {
	if p == nil || p.catalogCache == nil {
		return true
	}
	cached := p.catalogCache.Get(scope)
	if cached == nil {
		return true
	}
	codes, ok := cached["version_codes"].(map[string]any)
	if !ok || len(codes) == 0 {
		return false
	}
	current := p.catalogVersionCodes()
	if len(codes) != len(current) {
		return false
	}
	for key, value := range current {
		if fmt.Sprint(codes[key]) != fmt.Sprint(value) {
			return false
		}
	}
	return true
}

func accountPublicMap(rec *account.AccountRecord) map[string]any {
	if rec == nil {
		return map[string]any{}
	}
	return map[string]any{
		"id": rec.ID, "user_id": rec.UserID, "label": rec.Label,
		"username": rec.Username, "avatar_url": rec.AvatarURL, "edition": rec.Edition,
		"host": rec.Host, "client_id": rec.ClientID, "plan": rec.Plan,
		"status": rec.Status, "status_reason": rec.StatusReason,
		"cooldown_until": rec.CooldownUntil, "concurrency_limit": rec.ConcurrencyLimit,
		"model_requests_enabled": rec.ModelRequestsEnabled, "pool_id": rec.PoolID,
		"last_used_at": rec.LastUsedAt, "last_refreshed_at": rec.LastRefreshedAt,
		"last_error": rec.LastError, "source": rec.Source, "note": rec.Note,
		"created_at": rec.CreatedAt, "updated_at": rec.UpdatedAt,
		"token_expires_at": rec.TokenExpiresAt, "refresh_expires_at": rec.RefreshExpiresAt,
		"has_refresh_token": rec.HasRefreshToken,
	}
}

func mapKeysOf(v any) []string {
	m, _ := v.(map[string]any)
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

// GetModelCatalog 返回目录快照（scope 为空时合并 ide/web）。
func (p *Provider) GetModelCatalog(ctx context.Context, scope string) (map[string]any, error) {
	if scope == "" {
		return p.loadCatalog(ctx)
	}
	if p.catalogCache != nil {
		if payload := p.catalogCache.Get(scope); payload != nil {
			return cloneCatalogMapDeep(payload), nil
		}
	}
	if p.db == nil {
		return map[string]any{"groups": map[string]any{}}, nil
	}
	var payload string
	err := p.db.Read().QueryRowContext(ctx, "SELECT payload FROM model_catalog_snapshot WHERE scope = ?", scope).Scan(&payload)
	if err != nil {
		return map[string]any{"groups": map[string]any{}}, nil
	}
	var parsed map[string]any
	if json.Unmarshal([]byte(payload), &parsed) != nil {
		return map[string]any{"groups": map[string]any{}}, nil
	}
	return parsed, nil
}

// GetModelAliases 返回模型别名映射（channel-config_name -> display_name）。
func (p *Provider) GetModelAliases(ctx context.Context) (map[string]string, error) {
	catalog, err := p.loadCatalog(ctx)
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	groups, _ := catalog["groups"].(map[string]any)
	for channel, rawGroup := range groups {
		group, _ := rawGroup.(map[string]any)
		for _, entry := range mapSliceAny(group["models"]) {
			configName := stringValue(entry["config_name"])
			if configName == "" {
				continue
			}
			id := channel + "-" + configName
			name := stringValue(entry["display_name"])
			if name == "" {
				name = configName
			}
			out[id] = name
		}
	}
	return out, nil
}

func mapSliceAny(v any) []map[string]any {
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

// --- 签到 / 维护 / 模型健康 ---

// traeCheckinSkipMessage 说明账号为何不参与签到：停用、需重登、失效的账号不请求上游。
func traeCheckinSkipMessage(rec *account.AccountRecord) (string, bool) {
	switch rec.Status {
	case account.StatusDisabled:
		// 积分耗尽停用带冷却到期时间，签到仍照常进行；手动停用才跳过。
		if rec.CooldownUntil > 0 {
			return "", false
		}
		return "账号已停用，未签到", true
	case account.StatusRelogin:
		return "账号需要重新登录，未签到", true
	case account.StatusInvalid:
		return "账号已失效，未签到", true
	}
	return "", false
}

func traeCheckinLabel(rec *account.AccountRecord) string {
	if rec.Username != "" {
		return rec.Username
	}
	return rec.ID
}

// CheckinAccount 给单个账号签到。
func (p *Provider) CheckinAccount(ctx context.Context, accountID string) (maintenance.CheckinResult, error) {
	if p.checkin == nil {
		return maintenance.CheckinResult{}, errors.New("checkin unavailable")
	}
	rec, err := p.accounts.Get(ctx, accountID)
	if err != nil {
		return maintenance.CheckinResult{}, err
	}
	if rec == nil {
		return maintenance.CheckinResult{}, errors.New("account not found")
	}
	if msg, skip := traeCheckinSkipMessage(rec); skip {
		return maintenance.CheckinResult{
			AccountID:    rec.ID,
			AccountLabel: traeCheckinLabel(rec),
			Skipped:      true,
			Message:      msg,
		}, nil
	}
	result := p.checkin.Run(ctx, rec)
	if (result.Claimed || result.Already) && p.maintenance != nil {
		// 签到后刷新积分，确保余额增量按 checkin 写入统一快照。
		p.maintenance.StartManual(ctx, "credits", false, map[string]bool{accountID: true})
	}
	return result, nil
}

// CheckinAutoStatus 返回自动签到状态。
func (p *Provider) CheckinAutoStatus(ctx context.Context) map[string]any {
	if p.autoCheckin == nil {
		return map[string]any{"enabled": false}
	}
	now := time.Now()
	timeText := p.cfg.CheckinAutoTime
	if timeText == "" {
		timeText = checkinslot.DefaultText
	}
	slots, timeValid := checkinslot.NormalizeTimes(timeText)
	if !timeValid {
		slots = checkinslot.DefaultTimes()
	}
	return map[string]any{
		"ok": true, "enabled": p.autoCheckin.Enabled(), "running": p.autoCheckin.Running(),
		"next_run":     p.autoCheckin.NextRun(ctx, now),
		"signed_today": p.checkin.SignedTodayIDs(ctx), "time": strings.Join(slots, ","),
		"times": slots, "time_valid": timeValid,
	}
}

// CheckinToday 返回今日签到结果。
func (p *Provider) CheckinToday(ctx context.Context) map[string]any {
	if p.checkin == nil {
		return map[string]any{"signed": []string{}}
	}
	return map[string]any{"signed": p.checkin.SignedTodayIDs(ctx)}
}

// CheckinAutoTick 触发一次自动签到调度检查。
func (p *Provider) CheckinAutoTick(ctx context.Context) bool {
	if p.autoCheckin == nil {
		return false
	}
	return p.autoCheckin.Tick(ctx, time.Now())
}

// MaintenanceStatus 返回维护状态。
func (p *Provider) MaintenanceStatus(ctx context.Context) map[string]any {
	if p.maintenance == nil {
		return map[string]any{}
	}
	return p.maintenance.Status(ctx)
}

// StartMaintenance 后台启动维护任务。
// only 为 nil 表示全部账号；非 nil 空切片表示 0 个账号（与 pool_scope 语义一致）。
func (p *Provider) StartMaintenance(ctx context.Context, job string, force bool, only []string) bool {
	if p.maintenance == nil {
		return false
	}
	var set map[string]bool
	if only != nil {
		set = make(map[string]bool, len(only))
		for _, id := range only {
			set[id] = true
		}
	}
	return p.maintenance.StartManual(ctx, job, force, set)
}

// RunMaintenance 同步执行维护任务并返回汇总。
// only 为 nil 表示全部账号；非 nil 空切片表示 0 个账号。
func (p *Provider) RunMaintenance(ctx context.Context, job string, only []string) map[string]any {
	if p.maintenance == nil {
		return map[string]any{"error": "maintenance unavailable"}
	}
	var set map[string]bool
	if only != nil {
		set = make(map[string]bool, len(only))
		for _, id := range only {
			set[id] = true
		}
	}
	return p.maintenance.Run(ctx, job, "manual", set)
}

// MaintenanceTick 定时调度入口。
func (p *Provider) MaintenanceTick(ctx context.Context) []string {
	if p.maintenance == nil {
		return nil
	}
	return p.maintenance.Tick(ctx, time.Now())
}

// --- 媒体生成 ---

// GenerateImage 创建图片生成任务。
func (p *Provider) GenerateImage(ctx context.Context, req media.ImageRequest) (map[string]any, error) {
	if p.media == nil {
		return nil, errors.New("media unavailable")
	}
	return p.media.StartImage(ctx, req)
}

// GenerateVideo 创建视频生成任务。
func (p *Provider) GenerateVideo(ctx context.Context, req media.VideoRequest) (map[string]any, error) {
	if p.media == nil {
		return nil, errors.New("media unavailable")
	}
	return p.media.StartVideo(ctx, req)
}

// MediaHistory 查询媒体任务历史。
func (p *Provider) MediaHistory(ctx context.Context, kind string, limit, offset int, query, status string) map[string]any {
	if p.media == nil {
		return map[string]any{"items": []any{}, "total": 0}
	}
	items := p.media.Store.List(ctx, kind, limit, offset, query, status)
	public := make([]map[string]any, 0, len(items))
	for _, job := range items {
		public = append(public, p.media.Public(job))
	}
	return map[string]any{"items": public, "total": p.media.Store.Count(ctx, kind, query, status)}
}

// MediaCancel 取消媒体任务。
func (p *Provider) MediaCancel(ctx context.Context, jobID string) map[string]any {
	if p.media == nil {
		return nil
	}
	job := p.media.Cancel(ctx, jobID)
	if job == nil {
		return nil
	}
	return p.media.Public(job)
}

// MediaRetry 重试媒体任务。
func (p *Provider) MediaRetry(ctx context.Context, jobID string) (map[string]any, error) {
	if p.media == nil {
		return nil, errors.New("media unavailable")
	}
	job, err := p.media.Retry(ctx, jobID)
	if err != nil {
		return nil, err
	}
	return p.media.Public(job), nil
}

// MediaDelete 删除媒体任务及文件。
func (p *Provider) MediaDelete(ctx context.Context, jobID string) bool {
	if p.media == nil {
		return false
	}
	return p.media.Delete(ctx, jobID)
}

// MediaUpload 保存参考素材文件。
func (p *Provider) MediaUpload(kind string, raw []byte) (map[string]any, error) {
	if p.media == nil {
		return nil, errors.New("media unavailable")
	}
	return p.media.SaveUpload(kind, raw)
}

// MediaStats 返回媒体任务统计。
func (p *Provider) MediaStats(ctx context.Context) map[string]map[string]int {
	if p.media == nil {
		return map[string]map[string]int{}
	}
	return p.media.Store.Stats(ctx)
}

// MediaFile 返回媒体文件路径（poster=true 返回封面）。
func (p *Provider) MediaFile(ctx context.Context, jobID string, poster bool) string {
	if p.media == nil {
		return ""
	}
	return p.media.MediaPath(ctx, jobID, poster)
}

// --- Playground ---

// PlaygroundChat 以指定账号发起一次对话。
func (p *Provider) PlaygroundChat(ctx context.Context, req *model.ChatRequest, accountID string) (model.ChatStream, error) {
	if req == nil {
		return nil, model.NewAPIError(http.StatusBadRequest, "invalid_request", "missing request")
	}
	explicitAccount := accountID != ""
	ref := &model.AccountRef{ID: accountID, Provider: providerID}
	if accountID == "" {
		picked, err := p.PickAccount(ctx, req, model.PickPolicy{Model: req.Model})
		if err != nil {
			return nil, err
		}
		ref = picked
	} else {
		rec, err := p.accounts.Get(ctx, accountID)
		if err != nil || rec == nil {
			return nil, model.NewAPIError(http.StatusNotFound, "account_not_found", "account not found")
		}
		ref.UserID, ref.Label, ref.Status = rec.UserID, rec.Label, rec.Status
	}
	ctx = egress.WithAccount(ctx, providerID, ref.ID)
	if p.db != nil {
		if catalog, cerr := p.loadCatalog(ctx); cerr == nil {
			groups, _ := catalog["groups"].(map[string]any)
			if len(groups) == 0 {
				_, _ = p.RefreshCatalogForAccount(ctx, ref.ID, false)
			}
		}
	}
	stream, err := p.OpenChat(ctx, req, ref)
	if err != nil {
		if !explicitAccount {
			p.ReleaseAccount(ref.ID)
		}
		return nil, err
	}
	if explicitAccount {
		return stream, nil
	}
	return &accountReleasingStream{ChatStream: stream, provider: p, accountID: ref.ID}, nil
}

type accountReleasingStream struct {
	model.ChatStream
	provider  *Provider
	accountID string
	released  bool
}

func (s *accountReleasingStream) Close() error {
	err := s.ChatStream.Close()
	if !s.released {
		s.released = true
		s.provider.ReleaseAccount(s.accountID)
	}
	return err
}

// PlaygroundToolProbe 通过探测对话验证模型能否正确发起工具调用。
func (p *Provider) PlaygroundToolProbe(ctx context.Context, modelID, prompt string, accountID string) (map[string]any, error) {
	if prompt == "" {
		prompt = "请调用 echo 工具，参数 text 为 hello。"
	}
	tool := model.Tool{Type: "function", Function: model.ToolFunctionDefinition{
		Name: "echo", Description: "echo text",
		Parameters: json.RawMessage(`{"type":"object","properties":{"text":{"type":"string"}},"required":["text"]}`),
	}}
	req := &model.ChatRequest{
		RequestID: "probe-" + strconv.FormatInt(time.Now().UnixNano(), 10), Model: modelID,
		Messages: []model.Message{{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: prompt}}}},
		Tools:    []model.Tool{tool}, ToolChoice: &model.ToolChoice{Mode: "auto"},
	}
	stream, err := p.PlaygroundChat(ctx, req, accountID)
	if err != nil {
		return nil, err
	}
	defer stream.Close()
	var text strings.Builder
	var toolCalls []map[string]any
	for {
		ev, err := stream.Next(ctx)
		if err != nil {
			if errors.Is(err, model.ErrStreamDone) || errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
		if ev.Type == model.EventTextDelta {
			text.WriteString(ev.Text)
		} else if ev.Type == model.EventToolCallDelta && ev.ToolCall != nil {
			toolCalls = append(toolCalls, map[string]any{
				"name": ev.ToolCall.Name, "arguments": ev.ToolCall.Arguments,
			})
		} else if ev.Type == model.EventError && ev.Err != nil {
			return map[string]any{"ok": false, "error": ev.Err.Message, "text": text.String()}, nil
		}
	}
	ok := false
	for _, call := range toolCalls {
		if call["name"] == "echo" {
			ok = true
		}
	}
	return map[string]any{"ok": ok, "text": text.String(), "tool_calls": toolCalls}, nil
}

// PlaygroundProbe1M 用超长输入验证模型上下文承载能力。
func (p *Provider) PlaygroundProbe1M(ctx context.Context, modelID, accountID string) (map[string]any, error) {
	if modelID == "" {
		return nil, errors.New("model is required")
	}
	catalog, _ := p.loadCatalog(ctx)
	resolved := upstream.ResolveModel(catalog, modelID, false, "")
	if resolved == nil {
		return nil, fmt.Errorf("model %q not found", modelID)
	}
	contextLen := 1_000_000
	if resolved.Entry != nil {
		if n := intValue(resolved.Entry["max_context"]); n > 0 {
			contextLen = n
		}
	}
	targetChars := contextLen * 3
	if targetChars > 1_600_000 {
		targetChars = 1_600_000
	}
	filler := strings.Repeat("测", targetChars)
	prompt := "以下是一段很长的填充文本：\n" + filler + "\n请只回答：收到"
	start := time.Now()
	req := &model.ChatRequest{
		RequestID: "probe1m-" + strconv.FormatInt(time.Now().UnixNano(), 10), Model: modelID,
		Messages: []model.Message{{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: prompt}}}},
	}
	stream, err := p.PlaygroundChat(ctx, req, accountID)
	if err != nil {
		return nil, err
	}
	defer stream.Close()
	var text strings.Builder
	var usage *model.Usage
	for {
		ev, err := stream.Next(ctx)
		if err != nil {
			if errors.Is(err, model.ErrStreamDone) || errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
		if ev.Type == model.EventTextDelta {
			text.WriteString(ev.Text)
		} else if ev.Type == model.EventUsage && ev.Usage != nil {
			usage = ev.Usage
		} else if ev.Type == model.EventError && ev.Err != nil {
			return map[string]any{"ok": false, "error": ev.Err.Message, "latency_ms": time.Since(start).Milliseconds()}, nil
		}
	}
	return map[string]any{
		"ok": strings.Contains(text.String(), "收到"), "text": text.String(),
		"usage": usage, "latency_ms": time.Since(start).Milliseconds(), "chars": len([]rune(prompt)),
	}, nil
}

// SaveUploadFromFile 读取文件并保存为参考素材。
func (p *Provider) SaveUploadFromFile(kind, path string) (map[string]any, error) {
	raw, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return nil, err
	}
	return p.MediaUpload(kind, raw)
}
