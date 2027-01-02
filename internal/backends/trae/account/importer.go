package account

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"time"

	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/storage"
)

// ManualAccount 是手动导入/登录回调写入账号所需的最小字段集。
type ManualAccount struct {
	UserID           string
	Token            string
	RefreshToken     string
	Username         string
	AvatarURL        string
	Label            string
	Edition          string
	Host             string
	ClientID         string
	Plan             string
	Source           string
	TokenExpiresAt   int64
	RefreshExpiresAt int64
	Device           *DeviceProfile
	ReplaceDevice    bool
}

// AddManual 手动导入账号（按 user_id 去重，已存在则更新并恢复为 active）。
func (s *Store) AddManual(ctx context.Context, in ManualAccount) (*AccountRecord, bool, error) {
	if strings.TrimSpace(in.UserID) == "" {
		return nil, false, errors.New("trae: account has no user id")
	}
	if strings.TrimSpace(in.Token) == "" {
		return nil, false, errors.New("trae: account has no access token")
	}
	if s.codec == nil {
		return nil, false, errors.New("trae: secret box unavailable")
	}
	db, err := s.writer()
	if err != nil {
		return nil, false, err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now().Unix()
	device := in.Device
	if device == nil {
		d := defaultDevice(in.UserID)
		device = &d
	}
	if in.Edition == "" {
		in.Edition = "cn"
	}
	if in.Host == "" {
		in.Host = "https://api.trae.cn"
	}
	if in.Source == "" {
		in.Source = "manual"
	}

	var existingID string
	err = tx.QueryRowContext(ctx, "SELECT id FROM accounts WHERE user_id = ?", in.UserID).Scan(&existingID)
	created := false
	accountID := existingID
	switch {
	case errors.Is(err, sql.ErrNoRows):
		accountID = randomTokenID()
		var nextOrder int
		_ = tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(sort_order), -1) + 1 FROM accounts").Scan(&nextOrder)
		if _, err := tx.ExecContext(ctx, `
INSERT INTO accounts(
 id, user_id, label, username, avatar_url, edition, host, client_id, plan,
 status, status_reason, cooldown_until, concurrency_limit, last_used_at,
 last_refreshed_at, last_error, source, created_at, updated_at, sort_order
) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
			accountID, in.UserID, truncate(in.Label, 120), in.Username, in.AvatarURL,
			in.Edition, in.Host, in.ClientID, in.Plan, StatusActive, "", nil,
			s.DefaultConcurrency(), nil, nil, "", in.Source, now, now, nextOrder,
		); err != nil {
			return nil, false, err
		}
		created = true
	case err != nil:
		return nil, false, err
	default:
		if _, err := tx.ExecContext(ctx, `
UPDATE accounts SET updated_at = ?, username = CASE WHEN ? <> '' THEN ? ELSE username END,
 avatar_url = CASE WHEN ? <> '' THEN ? ELSE avatar_url END,
 edition = CASE WHEN ? <> '' THEN ? ELSE edition END,
 host = CASE WHEN ? <> '' THEN ? ELSE host END,
 client_id = CASE WHEN ? <> '' THEN ? ELSE client_id END,
 plan = CASE WHEN ? <> '' THEN ? ELSE plan END,
 source = CASE WHEN ? <> '' THEN ? ELSE source END,
 label = CASE WHEN ? <> '' THEN ? ELSE label END,
 last_error = '' WHERE id = ?`,
			now,
			in.Username, in.Username,
			in.AvatarURL, in.AvatarURL,
			in.Edition, in.Edition,
			in.Host, in.Host,
			in.ClientID, in.ClientID,
			in.Plan, in.Plan,
			in.Source, in.Source,
			truncate(in.Label, 120), truncate(in.Label, 120),
			accountID,
		); err != nil {
			return nil, false, err
		}
		var status string
		_ = tx.QueryRowContext(ctx, "SELECT status FROM accounts WHERE id = ?", accountID).Scan(&status)
		if status == StatusRelogin || status == StatusCooldown || status == StatusInvalid {
			if _, err := tx.ExecContext(ctx,
				"UPDATE accounts SET status = ?, status_reason = '', cooldown_until = NULL, last_error = '' WHERE id = ?",
				StatusActive, accountID); err != nil {
				return nil, false, err
			}
		}
	}

	// 清掉刷新器留下的记录（新令牌重新尝试原生接口）
	_, _ = tx.ExecContext(ctx, "DELETE FROM settings WHERE key LIKE 'refresh:%' AND substr(key, -?) = ?",
		len(":"+accountID), ":"+accountID)
	if err := writeSecretsTx(ctx, tx, s.codec, accountID, TokenBundle{
		Token:            in.Token,
		RefreshToken:     in.RefreshToken,
		TokenExpiresAt:   in.TokenExpiresAt,
		RefreshExpiresAt: in.RefreshExpiresAt,
	}, now); err != nil {
		return nil, false, err
	}
	// 已有设备指纹时保留原值，只有显式 replace_device 或缺少设备行才写入。
	writeDevice := created || in.ReplaceDevice
	if !writeDevice {
		var existingDevice string
		if derr := tx.QueryRowContext(ctx, "SELECT account_id FROM account_devices WHERE account_id = ?", accountID).Scan(&existingDevice); errors.Is(derr, sql.ErrNoRows) {
			writeDevice = true
		} else if derr != nil {
			return nil, false, derr
		}
	}
	if writeDevice {
		if err := upsertDeviceTx(ctx, tx, accountID, *device, now); err != nil {
			return nil, false, err
		}
		if device.PrivateKeyPEM != "" {
			enc, err := s.codec.Encrypt(device.PrivateKeyPEM)
			if err != nil {
				return nil, false, err
			}
			if _, err := tx.ExecContext(ctx, `
INSERT INTO account_device_keys(account_id, private_key_enc, created_at) VALUES(?,?,?)
ON CONFLICT(account_id) DO UPDATE SET private_key_enc=excluded.private_key_enc, created_at=excluded.created_at`,
				accountID, enc, now); err != nil {
				return nil, false, err
			}
			if err := writeCredentialTx(ctx, tx, accountID, storage.CredentialDevicePrivateKey, device.PrivateKeyPEM, enc, 0, now); err != nil {
				return nil, false, err
			}
		}
	}
	if _, err := tx.ExecContext(ctx,
		"INSERT INTO account_events(account_id, event, detail, created_at) VALUES(?,?,?,?)",
		accountID, map[bool]string{true: "account_imported", false: "account_reimported"}[created], "manual", now,
	); err != nil {
		return nil, false, err
	}
	if err := tx.Commit(); err != nil {
		return nil, false, err
	}
	rec, err := s.Get(ctx, accountID)
	if err != nil {
		return nil, false, err
	}
	return rec, created, nil
}

// SetDisabled 启用/停用账号（停用后不参与选号）。
func (s *Store) SetDisabled(ctx context.Context, accountID string, disabled bool) error {
	if disabled {
		return s.SetStatus(ctx, accountID, StatusDisabled, "手动停用", 0)
	}
	return s.SetStatus(ctx, accountID, StatusActive, "", 0)
}

func writeSecretsTx(ctx context.Context, tx *sql.Tx, codec Codec, accountID string, tokens TokenBundle, now int64) error {
	tokenEnc, err := codec.Encrypt(tokens.Token)
	if err != nil {
		return fmt.Errorf("trae: encrypt token: %w", err)
	}
	refreshEnc, err := codec.Encrypt(tokens.RefreshToken)
	if err != nil {
		return fmt.Errorf("trae: encrypt refresh token: %w", err)
	}
	var tokenExp, refreshExp any
	if tokens.TokenExpiresAt > 0 {
		tokenExp = tokens.TokenExpiresAt
	}
	if tokens.RefreshExpiresAt > 0 {
		refreshExp = tokens.RefreshExpiresAt
	}
	_, err = tx.ExecContext(ctx, `
INSERT INTO account_secrets(account_id, token_enc, refresh_token_enc, token_expires_at, refresh_expires_at, updated_at)
VALUES(?,?,?,?,?,?) ON CONFLICT(account_id) DO UPDATE SET
 token_enc=excluded.token_enc, refresh_token_enc=excluded.refresh_token_enc,
 token_expires_at=excluded.token_expires_at, refresh_expires_at=excluded.refresh_expires_at,
 updated_at=excluded.updated_at`,
		accountID, tokenEnc, refreshEnc, tokenExp, refreshExp, now,
	)
	if err != nil {
		return err
	}
	if err := writeCredentialTx(ctx, tx, accountID, storage.CredentialAccessToken, tokens.Token, tokenEnc, tokens.TokenExpiresAt, now); err != nil {
		return err
	}
	return writeCredentialTx(ctx, tx, accountID, storage.CredentialRefreshToken, tokens.RefreshToken, refreshEnc, tokens.RefreshExpiresAt, now)
}

func writeCredentialTx(ctx context.Context, tx *sql.Tx, accountID, kind, secret, secretEnc string, expiresAt, now int64) error {
	if secret == "" {
		_, err := tx.ExecContext(ctx,
			"DELETE FROM account_credentials WHERE provider = ? AND account_id = ? AND kind = ?",
			providerTrae, accountID, kind)
		return err
	}
	_, err := tx.ExecContext(ctx, `
INSERT INTO account_credentials(provider, account_id, kind, secret_enc, expires_at, updated_at)
VALUES(?,?,?,?,?,?)
ON CONFLICT(provider, account_id, kind) DO UPDATE SET
  secret_enc=excluded.secret_enc, expires_at=excluded.expires_at, updated_at=excluded.updated_at`,
		providerTrae, accountID, kind, secretEnc, expiresAt, now)
	return err
}

func upsertDeviceTx(ctx context.Context, tx *sql.Tx, accountID string, d DeviceProfile, now int64) error {
	_, err := tx.ExecContext(ctx, `
INSERT INTO account_devices(
 account_id, machine_id, device_id, brand, cpu, device_type, os_version,
 app_version, ide_version, ide_version_code, web_id, device_name, device_model,
 device_manufacturer, cpu_manufacturer, cpu_brand, cpu_model, cpu_family,
 cpu_stepping, cpu_speed, cpu_count, memory, os_name, os_release, os_kernel,
 platform, platform_code, device_class, screen_width, screen_height, language,
 public_key, updated_at
) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
ON CONFLICT(account_id) DO UPDATE SET
 machine_id=excluded.machine_id, device_id=excluded.device_id, brand=excluded.brand,
 cpu=excluded.cpu, device_type=excluded.device_type, os_version=excluded.os_version,
 app_version=excluded.app_version, ide_version=excluded.ide_version,
 ide_version_code=excluded.ide_version_code, web_id=excluded.web_id,
 device_name=excluded.device_name, device_model=excluded.device_model,
 device_manufacturer=excluded.device_manufacturer, cpu_manufacturer=excluded.cpu_manufacturer,
 cpu_brand=excluded.cpu_brand, cpu_model=excluded.cpu_model, cpu_family=excluded.cpu_family,
 cpu_stepping=excluded.cpu_stepping, cpu_speed=excluded.cpu_speed, cpu_count=excluded.cpu_count,
 memory=excluded.memory, os_name=excluded.os_name, os_release=excluded.os_release,
 os_kernel=excluded.os_kernel, platform=excluded.platform, platform_code=excluded.platform_code,
 device_class=excluded.device_class, screen_width=excluded.screen_width,
 screen_height=excluded.screen_height, language=excluded.language,
 public_key=excluded.public_key, updated_at=excluded.updated_at`,
		accountID, d.MachineID, d.DeviceID, d.Brand, d.CPU, d.DeviceType, d.OSVersion,
		d.AppVersion, d.IDEVersion, d.IDEVersionCode, d.WebID, d.DeviceName, d.DeviceModel,
		d.DeviceManufacturer, d.CPUManufacturer, d.CPUBrand, d.CPUModel, d.CPUFamily,
		d.CPUStepping, d.CPUSpeed, d.CPUCount, d.Memory, d.OSName, d.OSRelease, d.OSKernel,
		d.Platform, d.PlatformCode, d.DeviceClass, d.ScreenWidth, d.ScreenHeight, d.Language,
		d.PublicKey, now,
	)
	return err
}

// defaultDevice 在导入未携带设备信息时生成一份 Windows 桌面客户端指纹。
func defaultDevice(userID string) DeviceProfile {
	def := config.DefaultTraeProfile()
	return BuildDevice(def.NativeAppVersion, def.IDEVersion, def.IDEVersionCode, userID, "")
}

func randomTokenID() string {
	b := make([]byte, 18)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("acc_%d", time.Now().UnixNano())
	}
	return base64.RawURLEncoding.EncodeToString(b)
}

func randomAlphaNum(n int) string {
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	b := make([]byte, n)
	for i := range b {
		idx, err := rand.Int(rand.Reader, big.NewInt(int64(len(alphabet))))
		if err != nil {
			b[i] = '0'
			continue
		}
		b[i] = alphabet[idx.Int64()]
	}
	return string(b)
}
