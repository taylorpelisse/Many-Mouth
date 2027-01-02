package store

import (
	"context"
	cryptorand "crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "modernc.org/sqlite"
)

// DB 封装 SQLite 连接、迁移与批量写入。
// 约定：Read() 走只读连接池，Write()/Tx() 走单写连接；WAL + busy_timeout。
type DB struct {
	db        *sql.DB
	readDB    *sql.DB
	path      string
	migrateMu sync.Mutex
}

var ErrNotImplemented = errors.New("not implemented")

var memoryDBSeq atomic.Uint64

// Open 打开 SQLite 数据库文件（不存在则创建）。
func Open(path string) (*DB, error) {
	if path == "" {
		path = ":memory:"
	}
	isMemory := path == ":memory:"
	if !isMemory {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return nil, err
		}
	}

	const commonPragmas = "_pragma=busy_timeout(10000)&_pragma=foreign_keys(1)&_pragma=synchronous(NORMAL)" +
		"&_pragma=cache_size(-20000)&_pragma=temp_store(MEMORY)"
	// mmap 仅用于文件库，内存库不支持。
	const filePragmas = commonPragmas + "&_pragma=mmap_size(268435456)"
	var writeDSN, readDSN string
	if isMemory {
		// 每次打开独立的命名共享内存库，避免同进程/同包测试共用 file::memory: 串库。
		suffix := ""
		var buf [8]byte
		if _, err := cryptorand.Read(buf[:]); err == nil {
			suffix = hex.EncodeToString(buf[:])
		} else {
			suffix = fmt.Sprintf("%d-%d", os.Getpid(), memoryDBSeq.Add(1))
		}
		writeDSN = "file:memdb-" + suffix + "?mode=memory&cache=shared&_txlock=immediate&" + commonPragmas
		readDSN = writeDSN
	} else {
		base := "file:" + filepath.ToSlash(path)
		writeDSN = base + "?_txlock=immediate&_pragma=journal_mode(WAL)&" + filePragmas
		readDSN = base + "?" + filePragmas
	}

	writeDB, err := sql.Open("sqlite", writeDSN)
	if err != nil {
		return nil, err
	}
	// 单写连接：所有写入与事务串行执行，避免 SQLITE_BUSY 与锁升级死锁
	writeDB.SetMaxOpenConns(1)
	writeDB.SetMaxIdleConns(1)
	if err := writeDB.Ping(); err != nil {
		_ = writeDB.Close()
		return nil, err
	}
	var journalMode string
	if err := writeDB.QueryRow("PRAGMA journal_mode = WAL").Scan(&journalMode); err != nil {
		_ = writeDB.Close()
		return nil, err
	}
	applyPragmas := []string{
		"PRAGMA busy_timeout = 10000",
		"PRAGMA foreign_keys = ON",
		"PRAGMA synchronous = NORMAL",
		"PRAGMA cache_size = -20000",
		"PRAGMA temp_store = MEMORY",
	}
	if !isMemory {
		applyPragmas = append(applyPragmas, "PRAGMA mmap_size = 268435456")
	}
	for _, pragma := range applyPragmas {
		if _, err := writeDB.Exec(pragma); err != nil {
			_ = writeDB.Close()
			return nil, err
		}
	}

	if isMemory {
		return &DB{db: writeDB, readDB: writeDB, path: path}, nil
	}

	readDB, err := sql.Open("sqlite", readDSN)
	if err != nil {
		_ = writeDB.Close()
		return nil, err
	}
	maxRead := runtime.NumCPU()
	if maxRead < 4 {
		maxRead = 4
	}
	if maxRead > 8 {
		maxRead = 8
	}
	readDB.SetMaxOpenConns(maxRead)
	readDB.SetMaxIdleConns(maxRead)
	if err := readDB.Ping(); err != nil {
		_ = readDB.Close()
		_ = writeDB.Close()
		return nil, err
	}
	return &DB{db: writeDB, readDB: readDB, path: path}, nil
}

func (d *DB) Close() error {
	if d == nil {
		return nil
	}
	var firstErr error
	if d.readDB != nil && d.readDB != d.db {
		if err := d.readDB.Close(); err != nil {
			firstErr = err
		}
	}
	if d.db != nil {
		if err := d.db.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// Migrate 创建/升级所有表，必须兼容现有 Trae Mouth 表结构。
func (d *DB) Migrate(ctx context.Context) error {
	if d == nil || d.db == nil {
		return errors.New("store: nil db")
	}
	d.migrateMu.Lock()
	defer d.migrateMu.Unlock()

	var release func()
	if d.path != "" && d.path != ":memory:" {
		release = acquireFileLock(d.path+".migrate.lock", 60*time.Second)
	}
	if release != nil {
		defer release()
	}

	if err := execScript(ctx, d.db, schemaSQL); err != nil {
		return err
	}
	if err := rebuildNativeSlots(ctx, d.db); err != nil {
		return err
	}
	if err := addMissingColumns(ctx, d.db, "account_devices", deviceColumns); err != nil {
		return err
	}
	for _, spec := range []struct {
		table string
		cols  []columnDef
	}{
		{"accounts", accountColumns},
		{"xhx_accounts", []columnDef{{"pool_id", "TEXT NOT NULL DEFAULT ''"}, {"model_disabled", "INTEGER NOT NULL DEFAULT 0"}, {"sort_order", "INTEGER NOT NULL DEFAULT 0"}, {"pool_sort_order", "INTEGER NOT NULL DEFAULT 0"}, {"note", "TEXT NOT NULL DEFAULT ''"}}},
		{"account_pools", poolColumns},
		{"api_keys", apiKeyColumns},
		{"admin_tokens", adminTokenColumns},
		{"usage_events", usageColumns},
		{"usage_daily", usageDailyColumns},
		{"media_jobs", mediaColumns},
		{"import_codes", importCodeColumns},
		{"credit_balance", creditColumns},
		{"response_history", []columnDef{{"api_key_id", "TEXT NOT NULL DEFAULT ''"}}},
		{"native_sessions", nativeSessionColumns},
	} {
		if err := addMissingColumns(ctx, d.db, spec.table, spec.cols); err != nil {
			return err
		}
	}
	// usage_daily 从按天合并改为按 (day, provider) 存储，避免 Trae 仪表盘串入其他后端的消耗。
	if err := migrateUsageDailyProvider(ctx, d.db); err != nil {
		return err
	}
	// 把旧表凭据/粘性会话/目录快照增量同步到通用存储表，保留旧表以兼容回滚。
	if err := migrateProviderStorage(ctx, d.db); err != nil {
		return err
	}

	// 索引依赖上面补的列，必须等 ALTER 之后再建
	for _, stmt := range []string{
		"CREATE INDEX IF NOT EXISTS idx_media_idempotency ON media_jobs(api_key_id, idempotency_key)",
		"CREATE INDEX IF NOT EXISTS idx_accounts_pool ON accounts(pool_id)",
		"CREATE INDEX IF NOT EXISTS idx_account_pools_provider ON account_pools(provider)",
		// 账号池按后端隔离：旧池只被 xhx 账号引用时归到 xhx，其余保留 trae
		"UPDATE account_pools SET provider = 'xhx' WHERE provider = 'trae' AND id IN (SELECT DISTINCT pool_id FROM xhx_accounts WHERE pool_id <> '') AND id NOT IN (SELECT DISTINCT pool_id FROM accounts WHERE pool_id <> '')",
		// 旧版全后端 Key 的单池绑定迁移到 pool_ids，按池所属后端写入
		"UPDATE api_keys SET pool_ids = '{\"' || COALESCE((SELECT p.provider FROM account_pools p WHERE p.id = api_keys.pool_id), 'trae') || '\":\"' || pool_id || '\"}' WHERE COALESCE(pool_ids, '') = '' AND pool_id <> '' AND COALESCE(service_backend, '') = ''",
		"CREATE INDEX IF NOT EXISTS idx_sessions_family ON native_sessions(family, updated_at DESC)",
		"UPDATE usage_events SET billing_type = 'bill' WHERE billing_type = '' AND billing_ok = 1",
		"UPDATE usage_events SET billing_type = 'unknown' WHERE billing_type = ''",
		// 触发器含分号，不能走 splitStatements，整条交给 SQLite 解析。
		"CREATE TRIGGER IF NOT EXISTS trg_usage_events_minute AFTER INSERT ON usage_events " +
			"BEGIN " +
			"INSERT OR IGNORE INTO usage_minutes(minute, requests) VALUES (CAST(NEW.created_at / 60 AS INTEGER), 0); " +
			"UPDATE usage_minutes SET requests = requests + 1 WHERE minute = CAST(NEW.created_at / 60 AS INTEGER); " +
			"END",
	} {
		if _, err := d.db.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}

	// 小浣熊模拟设备统一为 Windows 桌面档案：一次性清空旧设备并重置绑定，重新生成/绑定
	if err := migrateXhxDevicesWindowsV2(ctx, d.db); err != nil {
		return err
	}

	// 首次建 usage_daily 时用现存的调用日志回填一次
	var exists int
	err := d.db.QueryRowContext(ctx, "SELECT 1 FROM settings WHERE key = 'usage_daily_backfill_v1'").Scan(&exists)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if errors.Is(err, sql.ErrNoRows) {
		now := time.Now().Unix()
		billed := "billing_ok = 1 AND prompt_tokens > 0"
		backfill := "INSERT INTO usage_daily(day, provider, requests, errors, prompt_tokens, " +
			"completion_tokens, total_tokens, cached_tokens, credits, " +
			"billed_cached, billed_prompt, billed_count, " +
			"first_token_total, first_token_count, updated_at) " +
			"SELECT date(created_at, 'unixepoch', 'localtime'), COALESCE(NULLIF(provider, ''), 'trae'), COUNT(*), " +
			"SUM(CASE WHEN status >= 400 THEN 1 ELSE 0 END), " +
			"SUM(prompt_tokens), SUM(completion_tokens), SUM(total_tokens), " +
			"SUM(cached_tokens), SUM(credits), " +
			"SUM(CASE WHEN " + billed + " THEN cached_tokens ELSE 0 END), " +
			"SUM(CASE WHEN " + billed + " THEN prompt_tokens ELSE 0 END), " +
			"SUM(CASE WHEN " + billed + " THEN 1 ELSE 0 END), " +
			"SUM(CASE WHEN first_token_ms > 0 THEN first_token_ms ELSE 0 END), " +
			"SUM(CASE WHEN first_token_ms > 0 THEN 1 ELSE 0 END), ? " +
			"FROM usage_events GROUP BY 1, 2 " +
			"ON CONFLICT(day, provider) DO NOTHING"
		if _, err := d.db.ExecContext(ctx, backfill, now); err != nil {
			return err
		}
		if _, err := d.db.ExecContext(ctx,
			"INSERT INTO settings(key, value, updated_at) VALUES(?,?,?)",
			"usage_daily_backfill_v1", "1", now); err != nil {
			return err
		}
	}

	// 首次补 generation_ms / generation_tokens，用于今日平均输出速率。
	err = d.db.QueryRowContext(ctx, "SELECT 1 FROM settings WHERE key = 'usage_daily_generation_backfill_v1'").Scan(&exists)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if errors.Is(err, sql.ErrNoRows) {
		now := time.Now().Unix()
		if _, err := d.db.ExecContext(ctx,
			"UPDATE usage_daily SET "+
				"generation_tokens = COALESCE((SELECT SUM(e.completion_tokens) FROM usage_events e "+
				"WHERE date(e.created_at, 'unixepoch', 'localtime') = usage_daily.day "+
				"AND COALESCE(NULLIF(e.provider, ''), 'trae') = usage_daily.provider "+
				"AND e.status >= 200 AND e.status < 400 AND e.completion_tokens > 0 AND e.latency_ms > 0), 0), "+
				"generation_ms = COALESCE((SELECT SUM(CASE WHEN e.first_token_ms > 0 AND e.latency_ms > e.first_token_ms "+
				"THEN e.latency_ms - e.first_token_ms ELSE e.latency_ms END) FROM usage_events e "+
				"WHERE date(e.created_at, 'unixepoch', 'localtime') = usage_daily.day "+
				"AND COALESCE(NULLIF(e.provider, ''), 'trae') = usage_daily.provider "+
				"AND e.status >= 200 AND e.status < 400 AND e.completion_tokens > 0 AND e.latency_ms > 0), 0) "+
				"WHERE generation_ms = 0 AND generation_tokens = 0"); err != nil {
			return err
		}
		if _, err := d.db.ExecContext(ctx,
			"INSERT INTO settings(key, value, updated_at) VALUES(?,?,?)",
			"usage_daily_generation_backfill_v1", "1", now); err != nil {
			return err
		}
	}

	// 首次建 usage_minutes 时用现存调用日志回填一次，后续由触发器维护。
	err = d.db.QueryRowContext(ctx, "SELECT 1 FROM settings WHERE key = 'usage_minutes_backfill_v1'").Scan(&exists)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if errors.Is(err, sql.ErrNoRows) {
		now := time.Now().Unix()
		if _, err := d.db.ExecContext(ctx, "DELETE FROM usage_minutes"); err != nil {
			return err
		}
		if _, err := d.db.ExecContext(ctx,
			"INSERT INTO usage_minutes(minute, requests) SELECT CAST(created_at / 60 AS INTEGER), COUNT(*) FROM usage_events GROUP BY 1"); err != nil {
			return err
		}
		if _, err := d.db.ExecContext(ctx,
			"INSERT INTO settings(key, value, updated_at) VALUES(?,?,?)",
			"usage_minutes_backfill_v1", "1", now); err != nil {
			return err
		}
	}
	if err := backfillUnifiedCredit(ctx, d.db); err != nil {
		return err
	}
	return nil
}

// migrateProviderStorage 把旧表里的加密凭据、粘性会话、目录快照同步到通用存储表。
// 只做加法：旧表和旧列全部保留，回滚旧版本仍可读取；已存在的新表数据按时间较新者保留。
func migrateProviderStorage(ctx context.Context, db *sql.DB) error {
	stmts := []string{
		`INSERT INTO account_credentials(provider, account_id, kind, secret_enc, expires_at, updated_at)
SELECT 'trae', account_id, 'access_token', token_enc, COALESCE(token_expires_at, 0), COALESCE(updated_at, 0)
FROM account_secrets WHERE COALESCE(token_enc, '') <> ''
ON CONFLICT(provider, account_id, kind) DO UPDATE SET
secret_enc=excluded.secret_enc, expires_at=excluded.expires_at, updated_at=excluded.updated_at
WHERE excluded.updated_at >= account_credentials.updated_at`,
		`INSERT INTO account_credentials(provider, account_id, kind, secret_enc, expires_at, updated_at)
SELECT 'trae', account_id, 'refresh_token', refresh_token_enc, COALESCE(refresh_expires_at, 0), COALESCE(updated_at, 0)
FROM account_secrets WHERE COALESCE(refresh_token_enc, '') <> ''
ON CONFLICT(provider, account_id, kind) DO UPDATE SET
secret_enc=excluded.secret_enc, expires_at=excluded.expires_at, updated_at=excluded.updated_at
WHERE excluded.updated_at >= account_credentials.updated_at`,
		`INSERT INTO account_credentials(provider, account_id, kind, secret_enc, expires_at, updated_at)
SELECT 'trae', account_id, 'device_private_key', private_key_enc, 0, COALESCE(created_at, 0)
FROM account_device_keys WHERE COALESCE(private_key_enc, '') <> ''
ON CONFLICT(provider, account_id, kind) DO UPDATE SET
secret_enc=excluded.secret_enc, expires_at=excluded.expires_at, updated_at=excluded.updated_at
WHERE excluded.updated_at >= account_credentials.updated_at`,
		`INSERT INTO account_credentials(provider, account_id, kind, secret_enc, expires_at, updated_at)
SELECT 'xhx', uid, 'access_token', access_token_enc, COALESCE(expires_at, 0), COALESCE(updated_at, 0)
FROM xhx_accounts WHERE COALESCE(access_token_enc, '') <> ''
ON CONFLICT(provider, account_id, kind) DO UPDATE SET
secret_enc=excluded.secret_enc, expires_at=excluded.expires_at, updated_at=excluded.updated_at
WHERE excluded.updated_at >= account_credentials.updated_at`,
		`INSERT INTO account_credentials(provider, account_id, kind, secret_enc, expires_at, updated_at)
SELECT 'xhx', uid, 'refresh_token', refresh_token_enc, 0, COALESCE(updated_at, 0)
FROM xhx_accounts WHERE COALESCE(refresh_token_enc, '') <> ''
ON CONFLICT(provider, account_id, kind) DO UPDATE SET
secret_enc=excluded.secret_enc, expires_at=excluded.expires_at, updated_at=excluded.updated_at
WHERE excluded.updated_at >= account_credentials.updated_at`,
		`INSERT INTO account_credentials(provider, account_id, kind, secret_enc, expires_at, updated_at)
SELECT 'xhx', uid, 'password', password_enc, 0, COALESCE(updated_at, 0)
FROM xhx_accounts WHERE COALESCE(password_enc, '') <> ''
ON CONFLICT(provider, account_id, kind) DO UPDATE SET
secret_enc=excluded.secret_enc, expires_at=excluded.expires_at, updated_at=excluded.updated_at
WHERE excluded.updated_at >= account_credentials.updated_at`,
		`INSERT INTO conversation_affinity(provider, conversation_key, account_id, updated_at)
SELECT 'trae', conversation_key, account_id, updated_at FROM conversation_accounts WHERE true
ON CONFLICT(provider, conversation_key) DO UPDATE SET
account_id=excluded.account_id, updated_at=excluded.updated_at
WHERE excluded.updated_at >= conversation_affinity.updated_at`,
		`INSERT INTO conversation_affinity(provider, conversation_key, account_id, updated_at)
SELECT 'xhx', CASE WHEN conversation_key LIKE 'xhx:%' THEN substr(conversation_key, 5) ELSE conversation_key END, uid, updated_at
FROM xhx_conversation_accounts WHERE true
ON CONFLICT(provider, conversation_key) DO UPDATE SET
account_id=excluded.account_id, updated_at=excluded.updated_at
WHERE excluded.updated_at >= conversation_affinity.updated_at`,
		`INSERT INTO provider_catalog(provider, payload, fetched_at)
SELECT 'xhx', payload, fetched_at FROM xhx_catalog WHERE id = 1
ON CONFLICT(provider) DO UPDATE SET
payload=excluded.payload, fetched_at=excluded.fetched_at
WHERE excluded.fetched_at >= provider_catalog.fetched_at`,
	}
	for _, stmt := range stmts {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}

// migrateXhxDevicesWindowsV2 把小浣熊旧设备档案（可能包含 linux 模拟信息）一次性清理，
// 后续由新的 Windows 桌面档案重新生成并重新绑定。
func migrateXhxDevicesWindowsV2(ctx context.Context, db *sql.DB) error {
	const key = "xhx_device_windows_v2"
	var exists int
	err := db.QueryRowContext(ctx, "SELECT 1 FROM settings WHERE key = ?", key).Scan(&exists)
	if err == nil {
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	now := time.Now().Unix()
	if _, err := tx.ExecContext(ctx, "DELETE FROM xhx_devices"); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		"UPDATE xhx_accounts SET client_device_id = '', device_id = '', device_bound = 'unbound', "+
			"device_checked_at = '', device_bound_at = '', device_session_id = '', device_needs_bind = 1, updated_at = ?",
		now); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		"INSERT INTO settings(key, value, updated_at) VALUES(?,?,?)", key, "1", now); err != nil {
		return err
	}
	return tx.Commit()
}

// migrateUsageDailyProvider 把旧的按天合并 usage_daily 迁移为按 (day, provider) 存储。
// 旧行先整体归入 trae；usage_events 仍覆盖的日期按后端从事件重算并替换，
// 避免迁移后 Trae 仪表盘继续把其他后端的消耗计入 trae。
func migrateUsageDailyProvider(ctx context.Context, db *sql.DB) error {
	const key = "usage_daily_provider_v1"
	var exists int
	err := db.QueryRowContext(ctx, "SELECT 1 FROM settings WHERE key = ?", key).Scan(&exists)
	if err == nil {
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	info, err := tableInfo(ctx, db, "usage_daily")
	if err != nil {
		return err
	}
	hasProvider := false
	for _, col := range info {
		if col.name == "provider" {
			hasProvider = true
			break
		}
	}
	now := time.Now().Unix()
	if hasProvider {
		_, err = db.ExecContext(ctx, "INSERT INTO settings(key, value, updated_at) VALUES(?,?,?)", key, "1", now)
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, "ALTER TABLE usage_daily RENAME TO usage_daily_legacy"); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `CREATE TABLE usage_daily (
		day TEXT NOT NULL,
		provider TEXT NOT NULL DEFAULT 'trae',
		requests INTEGER NOT NULL DEFAULT 0,
		errors INTEGER NOT NULL DEFAULT 0,
		prompt_tokens INTEGER NOT NULL DEFAULT 0,
		completion_tokens INTEGER NOT NULL DEFAULT 0,
		total_tokens INTEGER NOT NULL DEFAULT 0,
		cached_tokens INTEGER NOT NULL DEFAULT 0,
		credits REAL NOT NULL DEFAULT 0,
		billed_cached INTEGER NOT NULL DEFAULT 0,
		billed_prompt INTEGER NOT NULL DEFAULT 0,
		billed_count INTEGER NOT NULL DEFAULT 0,
		first_token_total INTEGER NOT NULL DEFAULT 0,
		first_token_count INTEGER NOT NULL DEFAULT 0,
		generation_ms INTEGER NOT NULL DEFAULT 0,
		generation_tokens INTEGER NOT NULL DEFAULT 0,
		updated_at INTEGER NOT NULL,
		PRIMARY KEY(day, provider)
	)`); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		"INSERT OR IGNORE INTO usage_daily(day, provider, requests, errors, prompt_tokens, completion_tokens, total_tokens, cached_tokens, credits, "+
			"billed_cached, billed_prompt, billed_count, first_token_total, first_token_count, generation_ms, generation_tokens, updated_at) "+
			"SELECT day, 'trae', requests, errors, prompt_tokens, completion_tokens, total_tokens, cached_tokens, credits, "+
			"billed_cached, billed_prompt, billed_count, first_token_total, first_token_count, generation_ms, generation_tokens, updated_at "+
			"FROM usage_daily_legacy"); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		"DELETE FROM usage_daily WHERE day IN (SELECT DISTINCT date(created_at, 'unixepoch', 'localtime') FROM usage_events)"); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		"INSERT INTO usage_daily(day, provider, requests, errors, prompt_tokens, completion_tokens, total_tokens, cached_tokens, credits, "+
			"billed_cached, billed_prompt, billed_count, first_token_total, first_token_count, generation_ms, generation_tokens, updated_at) "+
			"SELECT date(created_at, 'unixepoch', 'localtime') AS day, COALESCE(NULLIF(provider, ''), 'trae') AS provider, COUNT(*), "+
			"SUM(CASE WHEN status >= 400 THEN 1 ELSE 0 END), SUM(prompt_tokens), SUM(completion_tokens), SUM(total_tokens), SUM(cached_tokens), SUM(credits), "+
			"SUM(CASE WHEN billing_ok = 1 AND prompt_tokens > 0 THEN cached_tokens ELSE 0 END), "+
			"SUM(CASE WHEN billing_ok = 1 AND prompt_tokens > 0 THEN prompt_tokens ELSE 0 END), "+
			"SUM(CASE WHEN billing_ok = 1 AND prompt_tokens > 0 THEN 1 ELSE 0 END), "+
			"SUM(CASE WHEN first_token_ms > 0 THEN first_token_ms ELSE 0 END), "+
			"SUM(CASE WHEN first_token_ms > 0 THEN 1 ELSE 0 END), "+
			"SUM(CASE WHEN status >= 200 AND status < 400 AND completion_tokens > 0 AND latency_ms > 0 THEN "+
			"CASE WHEN first_token_ms > 0 AND latency_ms > first_token_ms THEN latency_ms - first_token_ms ELSE latency_ms END ELSE 0 END), "+
			"SUM(CASE WHEN status >= 200 AND status < 400 AND completion_tokens > 0 AND latency_ms > 0 THEN completion_tokens ELSE 0 END), ? "+
			"FROM usage_events GROUP BY day, provider", now); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "DROP TABLE usage_daily_legacy"); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO settings(key, value, updated_at) VALUES(?,?,?)", key, "1", now); err != nil {
		return err
	}
	return tx.Commit()
}

// AccountPoolSize 返回三端账号池（Trae / Xhx / Buddy）的账号总数。
func (d *DB) AccountPoolSize(ctx context.Context) int {
	if d == nil || d.Read() == nil {
		return 0
	}
	total := 0
	for _, query := range []string{
		"SELECT COUNT(*) FROM accounts",
		"SELECT COUNT(*) FROM xhx_accounts",
		"SELECT COUNT(*) FROM buddy_accounts",
	} {
		var n int
		if err := d.Read().QueryRowContext(ctx, query).Scan(&n); err == nil {
			total += n
		}
	}
	return total
}

func (d *DB) Read() *sql.DB {
	if d == nil {
		return nil
	}
	if d.readDB != nil {
		return d.readDB
	}
	return d.db
}

func (d *DB) Write() *sql.DB {
	if d == nil {
		return nil
	}
	return d.db
}

func (d *DB) Tx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	if d == nil || d.db == nil {
		return errors.New("store: nil db")
	}
	tx, err := d.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func (d *DB) GetSetting(ctx context.Context, key string) (string, bool, error) {
	if d == nil || d.Read() == nil {
		return "", false, errors.New("store: nil db")
	}
	var value string
	err := d.Read().QueryRowContext(ctx, "SELECT value FROM settings WHERE key = ?", key).Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return value, true, nil
}

func (d *DB) SetSetting(ctx context.Context, key, value string) error {
	now := time.Now().Unix()
	return d.Tx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx,
			"INSERT INTO settings(key, value, updated_at) VALUES(?,?,?) "+
				"ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
			key, value, now)
		return err
	})
}

// acquireFileLock 以 O_EXCL 方式抢迁移锁，超时返回 nil（与 Python 版一致：拿不到也继续）。
func acquireFileLock(path string, timeout time.Duration) func() {
	deadline := time.Now().Add(timeout)
	for {
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err == nil {
			_ = f.Close()
			return func() { _ = os.Remove(path) }
		}
		if !errors.Is(err, os.ErrExist) {
			return nil
		}
		if time.Now().After(deadline) {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
}

type columnDef struct {
	name string
	decl string
}

type tableColumn struct {
	name string
	pk   int
}

func tableInfo(ctx context.Context, db *sql.DB, table string) ([]tableColumn, error) {
	rows, err := db.QueryContext(ctx, "PRAGMA table_info("+table+")")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []tableColumn
	for rows.Next() {
		var (
			cid       int
			name      string
			colType   string
			notNull   int
			dfltValue sql.NullString
			pk        int
		)
		if err := rows.Scan(&cid, &name, &colType, &notNull, &dfltValue, &pk); err != nil {
			return nil, err
		}
		out = append(out, tableColumn{name: name, pk: pk})
	}
	return out, rows.Err()
}

func addMissingColumns(ctx context.Context, db *sql.DB, table string, cols []columnDef) error {
	info, err := tableInfo(ctx, db, table)
	if err != nil {
		return err
	}
	present := make(map[string]bool, len(info))
	for _, col := range info {
		present[col.name] = true
	}
	for _, col := range cols {
		if present[col.name] {
			continue
		}
		stmt := fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s", table, col.name, col.decl)
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}

// rebuildNativeSlots 旧版 native_* 单槽表改成按上游会话分行。
func rebuildNativeSlots(ctx context.Context, db *sql.DB) error {
	info, err := tableInfo(ctx, db, "native_sessions")
	if err != nil {
		return err
	}
	if len(info) == 0 {
		return nil
	}
	var pk []string
	for _, col := range info {
		if col.pk != 0 {
			pk = append(pk, col.name)
		}
	}
	if len(pk) == 2 && pk[0] == "conversation_key" && pk[1] == "conversation_id" {
		return nil
	}
	if _, err := db.ExecContext(ctx, "DROP TABLE IF EXISTS native_sessions_single"); err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx, "ALTER TABLE native_sessions RENAME TO native_sessions_single"); err != nil {
		return err
	}
	if err := execScript(ctx, db, schemaSQL); err != nil {
		return err
	}
	const cols = "conversation_key, conversation_id, task_id, agent_run_id, account_id, request_seq, pending, updated_at"
	if _, err := db.ExecContext(ctx,
		"INSERT OR REPLACE INTO native_sessions("+cols+") SELECT "+cols+" FROM native_sessions_single"); err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx, "DROP TABLE native_sessions_single"); err != nil {
		return err
	}
	return nil
}

func execScript(ctx context.Context, db *sql.DB, script string) error {
	for _, stmt := range splitStatements(script) {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}

// splitStatements 按分号拆分 SQL 脚本，忽略引号与 -- 行注释内的分号。
func splitStatements(script string) []string {
	var out []string
	var b strings.Builder
	inSingle, inDouble, inLineComment := false, false, false
	for i := 0; i < len(script); i++ {
		c := script[i]
		if inLineComment {
			b.WriteByte(c)
			if c == '\n' {
				inLineComment = false
			}
			continue
		}
		if !inSingle && !inDouble && c == '-' && i+1 < len(script) && script[i+1] == '-' {
			inLineComment = true
			b.WriteByte(c)
			continue
		}
		if c == '\'' && !inDouble {
			inSingle = !inSingle
		} else if c == '"' && !inSingle {
			inDouble = !inDouble
		}
		if c == ';' && !inSingle && !inDouble {
			if stmt := strings.TrimSpace(b.String()); stmt != "" && !onlyComments(stmt) {
				out = append(out, stmt)
			}
			b.Reset()
			continue
		}
		b.WriteByte(c)
	}
	if stmt := strings.TrimSpace(b.String()); stmt != "" && !onlyComments(stmt) {
		out = append(out, stmt)
	}
	return out
}

func onlyComments(stmt string) bool {
	for _, line := range strings.Split(stmt, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "--") {
			continue
		}
		return false
	}
	return true
}

var deviceColumns = []columnDef{
	{"device_name", "TEXT NOT NULL DEFAULT ''"},
	{"device_model", "TEXT NOT NULL DEFAULT ''"},
	{"device_manufacturer", "TEXT NOT NULL DEFAULT ''"},
	{"cpu_manufacturer", "TEXT NOT NULL DEFAULT ''"},
	{"cpu_brand", "TEXT NOT NULL DEFAULT ''"},
	{"cpu_model", "TEXT NOT NULL DEFAULT ''"},
	{"cpu_family", "TEXT NOT NULL DEFAULT ''"},
	{"cpu_stepping", "TEXT NOT NULL DEFAULT ''"},
	{"cpu_speed", "REAL NOT NULL DEFAULT 0"},
	{"cpu_count", "INTEGER NOT NULL DEFAULT 0"},
	{"memory", "INTEGER NOT NULL DEFAULT 0"},
	{"os_name", "TEXT NOT NULL DEFAULT ''"},
	{"os_release", "TEXT NOT NULL DEFAULT ''"},
	{"os_kernel", "TEXT NOT NULL DEFAULT ''"},
	{"platform", "TEXT NOT NULL DEFAULT ''"},
	{"platform_code", "TEXT NOT NULL DEFAULT ''"},
	{"device_class", "TEXT NOT NULL DEFAULT ''"},
	{"screen_width", "INTEGER NOT NULL DEFAULT 0"},
	{"screen_height", "INTEGER NOT NULL DEFAULT 0"},
	{"language", "TEXT NOT NULL DEFAULT ''"},
	{"public_key", "TEXT NOT NULL DEFAULT ''"},
}

var accountColumns = []columnDef{
	{"note", "TEXT NOT NULL DEFAULT ''"},
	{"sort_order", "INTEGER NOT NULL DEFAULT 0"},
	{"pool_sort_order", "INTEGER NOT NULL DEFAULT 0"},
	{"model_requests_enabled", "INTEGER NOT NULL DEFAULT 1"},
	{"pool_id", "TEXT NOT NULL DEFAULT ''"},
}

var poolColumns = []columnDef{
	{"checkin_enabled", "INTEGER NOT NULL DEFAULT 1"},
	{"provider", "TEXT NOT NULL DEFAULT 'trae'"},
	{"disabled", "INTEGER NOT NULL DEFAULT 0"},
	{"disable_mode", "TEXT NOT NULL DEFAULT ''"},
}

var apiKeyColumns = []columnDef{
	{"note", "TEXT NOT NULL DEFAULT ''"},
	{"allowed_accounts", "TEXT NOT NULL DEFAULT ''"},
	{"pool_id", "TEXT NOT NULL DEFAULT ''"},
	{"pool_ids", "TEXT NOT NULL DEFAULT ''"},
	{"key_secret", "TEXT NOT NULL DEFAULT ''"},
	{"provider", "TEXT NOT NULL DEFAULT 'trae'"},
	{"service_backend", "TEXT NOT NULL DEFAULT ''"},
}

var adminTokenColumns = []columnDef{
	{"service_backend", "TEXT NOT NULL DEFAULT ''"},
}

var usageDailyColumns = []columnDef{
	{"generation_ms", "INTEGER NOT NULL DEFAULT 0"},
	{"generation_tokens", "INTEGER NOT NULL DEFAULT 0"},
}

var importCodeColumns = []columnDef{
	{"pool_id", "TEXT NOT NULL DEFAULT ''"},
}

var creditColumns = []columnDef{
	{"spent", "REAL NOT NULL DEFAULT 0"},
}

var mediaColumns = []columnDef{
	{"api_key_id", "TEXT NOT NULL DEFAULT ''"},
	{"idempotency_key", "TEXT NOT NULL DEFAULT ''"},
}

var usageColumns = []columnDef{
	{"provider", "TEXT NOT NULL DEFAULT 'trae'"},
	{"source_ip", "TEXT NOT NULL DEFAULT ''"},
	{"client", "TEXT NOT NULL DEFAULT ''"},
	{"reasoning_effort", "TEXT NOT NULL DEFAULT ''"},
	{"context_window", "INTEGER NOT NULL DEFAULT 0"},
	{"cached_tokens", "INTEGER NOT NULL DEFAULT 0"},
	{"credits", "REAL NOT NULL DEFAULT 0"},
	{"billing_ok", "INTEGER NOT NULL DEFAULT 0"},
	{"conversation_key", "TEXT NOT NULL DEFAULT ''"},
	{"tools_used", "INTEGER NOT NULL DEFAULT 0"},
	{"tool_calls", "INTEGER NOT NULL DEFAULT 0"},
	{"transport", "TEXT NOT NULL DEFAULT ''"},
	{"truncated", "INTEGER NOT NULL DEFAULT 0"},
	{"billing_type", "TEXT NOT NULL DEFAULT ''"},
	{"context_compacted", "INTEGER NOT NULL DEFAULT 0"},
	{"context_gateway_compacted", "INTEGER NOT NULL DEFAULT 0"},
	{"context_trimmed", "INTEGER NOT NULL DEFAULT 0"},
	// cached_inferred：0=非反推（默认/旧行），1=标准精度反推或上报，2=高精度反推；供缓存率先验筛选干净样本。
	{"cached_inferred", "INTEGER NOT NULL DEFAULT 0"},
}

var nativeSessionColumns = []columnDef{
	{"protocol", "TEXT NOT NULL DEFAULT 'v3'"},
	{"context_id", "TEXT NOT NULL DEFAULT ''"},
	{"user_message_id", "TEXT NOT NULL DEFAULT ''"},
	{"history_ids", "TEXT NOT NULL DEFAULT '[]'"},
	{"histories", "TEXT NOT NULL DEFAULT '[]'"},
	{"auto_results", "TEXT NOT NULL DEFAULT '[]'"},
	{"after_compaction", "INTEGER NOT NULL DEFAULT 0"},
	{"family", "TEXT NOT NULL DEFAULT ''"},
	{"model", "TEXT NOT NULL DEFAULT ''"},
	{"cont_sig", "TEXT NOT NULL DEFAULT ''"},
	{"chain_sig", "TEXT NOT NULL DEFAULT ''"},
	{"deferred_followup", "TEXT NOT NULL DEFAULT ''"},
}

const schemaSQL = `
CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS model_health (
    model TEXT PRIMARY KEY,
    name TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT '',
    first_token_ms INTEGER,
    queue_position INTEGER,
    error TEXT NOT NULL DEFAULT '',
    checked_at INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS conversation_images (
    conversation_key TEXT NOT NULL,
    seq INTEGER NOT NULL,
    image_id TEXT NOT NULL,
    media_type TEXT NOT NULL DEFAULT 'image/png',
    created_at INTEGER NOT NULL,
    PRIMARY KEY (conversation_key, seq)
);

CREATE TABLE IF NOT EXISTS admin_users (
    id TEXT PRIMARY KEY,
    username TEXT NOT NULL UNIQUE,
    password_hash TEXT NOT NULL,
    created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS admin_sessions (
    token_hash TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    last_seen_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS admin_audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id TEXT NOT NULL DEFAULT '',
    username TEXT NOT NULL DEFAULT '',
    action TEXT NOT NULL,
    detail TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS accounts (
    id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL UNIQUE,
    label TEXT NOT NULL DEFAULT '',
    note TEXT NOT NULL DEFAULT '',
    username TEXT NOT NULL DEFAULT '',
    avatar_url TEXT NOT NULL DEFAULT '',
    edition TEXT NOT NULL DEFAULT 'cn',
    host TEXT NOT NULL DEFAULT 'https://api.trae.cn',
    client_id TEXT NOT NULL DEFAULT '',
    plan TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'active',
    status_reason TEXT NOT NULL DEFAULT '',
    cooldown_until INTEGER,
    concurrency_limit INTEGER NOT NULL DEFAULT 2,
    last_used_at INTEGER,
    last_refreshed_at INTEGER,
    last_error TEXT NOT NULL DEFAULT '',
    source TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS account_secrets (
    account_id TEXT PRIMARY KEY REFERENCES accounts(id) ON DELETE CASCADE,
    token_enc TEXT NOT NULL,
    refresh_token_enc TEXT NOT NULL DEFAULT '',
    token_expires_at INTEGER,
    refresh_expires_at INTEGER,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS account_devices (
    account_id TEXT PRIMARY KEY REFERENCES accounts(id) ON DELETE CASCADE,
    machine_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    brand TEXT NOT NULL,
    cpu TEXT NOT NULL,
    device_type TEXT NOT NULL,
    os_version TEXT NOT NULL,
    app_version TEXT NOT NULL,
    ide_version TEXT NOT NULL,
    ide_version_code TEXT NOT NULL,
    web_id TEXT NOT NULL DEFAULT '',
    device_name TEXT NOT NULL DEFAULT '',
    device_model TEXT NOT NULL DEFAULT '',
    device_manufacturer TEXT NOT NULL DEFAULT '',
    cpu_manufacturer TEXT NOT NULL DEFAULT '',
    cpu_brand TEXT NOT NULL DEFAULT '',
    cpu_model TEXT NOT NULL DEFAULT '',
    cpu_family TEXT NOT NULL DEFAULT '',
    cpu_stepping TEXT NOT NULL DEFAULT '',
    cpu_speed REAL NOT NULL DEFAULT 0,
    cpu_count INTEGER NOT NULL DEFAULT 0,
    memory INTEGER NOT NULL DEFAULT 0,
    os_name TEXT NOT NULL DEFAULT '',
    os_release TEXT NOT NULL DEFAULT '',
    os_kernel TEXT NOT NULL DEFAULT '',
    platform TEXT NOT NULL DEFAULT '',
    platform_code TEXT NOT NULL DEFAULT '',
    device_class TEXT NOT NULL DEFAULT '',
    screen_width INTEGER NOT NULL DEFAULT 0,
    screen_height INTEGER NOT NULL DEFAULT 0,
    language TEXT NOT NULL DEFAULT '',
    public_key TEXT NOT NULL DEFAULT '',
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS account_device_keys (
    account_id TEXT PRIMARY KEY REFERENCES accounts(id) ON DELETE CASCADE,
    private_key_enc TEXT NOT NULL,
    created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS account_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    account_id TEXT,
    event TEXT NOT NULL,
    detail TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS model_detached (
    account_id TEXT NOT NULL,
    model TEXT NOT NULL,
    until INTEGER NOT NULL,
    PRIMARY KEY (account_id, model)
);

CREATE INDEX IF NOT EXISTS idx_model_detached_until ON model_detached(until);

CREATE TABLE IF NOT EXISTS import_codes (
    code_hash TEXT PRIMARY KEY,
    created_by TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    used_at INTEGER
);

-- 账号池：一组账号的命名分组。密钥选定池后只在该池的账号里选号。
CREATE TABLE IF NOT EXISTS account_pools (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    note TEXT NOT NULL DEFAULT '',
    sort_order INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    provider TEXT NOT NULL DEFAULT 'trae'
);

CREATE TABLE IF NOT EXISTS conversation_accounts (
    conversation_key TEXT PRIMARY KEY,
    account_id TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    updated_at INTEGER NOT NULL
);

-- 对话曾绑定过的账号集合（按 conversation_key + account_id 去重），
-- 用于限制单个对话生命周期内最多绑定多少个不同账号。
CREATE TABLE IF NOT EXISTS conversation_account_history (
    conversation_key TEXT NOT NULL,
    account_id TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (conversation_key, account_id)
);

CREATE TABLE IF NOT EXISTS api_keys (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL DEFAULT '',
    note TEXT NOT NULL DEFAULT '',
    key_hash TEXT NOT NULL UNIQUE,
    prefix TEXT NOT NULL DEFAULT '',
    provider TEXT NOT NULL DEFAULT 'trae',
    service_backend TEXT NOT NULL DEFAULT '',
    scopes TEXT NOT NULL DEFAULT 'chat,models',
    allowed_ips TEXT NOT NULL DEFAULT '',
    pool_id TEXT NOT NULL DEFAULT '',
    pool_ids TEXT NOT NULL DEFAULT '',
    quota_tokens INTEGER NOT NULL DEFAULT 0,
    quota_requests INTEGER NOT NULL DEFAULT 0,
    used_tokens INTEGER NOT NULL DEFAULT 0,
    used_requests INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    last_used_at INTEGER,
    expires_at INTEGER,
    disabled INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS usage_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id TEXT NOT NULL,
    api_key_id TEXT NOT NULL DEFAULT '',
    account_id TEXT NOT NULL DEFAULT '',
    provider TEXT NOT NULL DEFAULT 'trae',
    model TEXT NOT NULL DEFAULT '',
    endpoint TEXT NOT NULL DEFAULT '',
    status INTEGER NOT NULL DEFAULT 0,
    prompt_tokens INTEGER NOT NULL DEFAULT 0,
    completion_tokens INTEGER NOT NULL DEFAULT 0,
    total_tokens INTEGER NOT NULL DEFAULT 0,
    first_token_ms INTEGER NOT NULL DEFAULT 0,
    latency_ms INTEGER NOT NULL DEFAULT 0,
    error TEXT NOT NULL DEFAULT '',
    source_ip TEXT NOT NULL DEFAULT '',
    client TEXT NOT NULL DEFAULT '',
    reasoning_effort TEXT NOT NULL DEFAULT '',
    context_window INTEGER NOT NULL DEFAULT 0,
    context_compacted INTEGER NOT NULL DEFAULT 0,
    context_gateway_compacted INTEGER NOT NULL DEFAULT 0,
    context_trimmed INTEGER NOT NULL DEFAULT 0,
    cached_inferred INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_accounts_status ON accounts(status);
CREATE INDEX IF NOT EXISTS idx_events_account ON account_events(account_id, id DESC);
CREATE INDEX IF NOT EXISTS idx_sessions_expiry ON admin_sessions(expires_at);
CREATE INDEX IF NOT EXISTS idx_import_codes_expiry ON import_codes(expires_at);
CREATE INDEX IF NOT EXISTS idx_conversation_accounts_updated
    ON conversation_accounts(updated_at);
CREATE INDEX IF NOT EXISTS idx_conversation_account_history_updated
    ON conversation_account_history(updated_at);
CREATE INDEX IF NOT EXISTS idx_usage_created ON usage_events(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_usage_key ON usage_events(api_key_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_usage_account ON usage_events(account_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_usage_model ON usage_events(model, created_at DESC);

-- 每日用量汇总：调用日志只保留最近 200000 条，趋势和收支不能依赖它，
-- 否则高频使用一天就会把前几天甚至当天早上的数据挤掉。
CREATE TABLE IF NOT EXISTS usage_daily (
    day TEXT NOT NULL,
    provider TEXT NOT NULL DEFAULT 'trae',
    requests INTEGER NOT NULL DEFAULT 0,
    errors INTEGER NOT NULL DEFAULT 0,
    prompt_tokens INTEGER NOT NULL DEFAULT 0,
    completion_tokens INTEGER NOT NULL DEFAULT 0,
    total_tokens INTEGER NOT NULL DEFAULT 0,
    cached_tokens INTEGER NOT NULL DEFAULT 0,
    credits REAL NOT NULL DEFAULT 0,
    billed_cached INTEGER NOT NULL DEFAULT 0,
    billed_prompt INTEGER NOT NULL DEFAULT 0,
    billed_count INTEGER NOT NULL DEFAULT 0,
    first_token_total INTEGER NOT NULL DEFAULT 0,
    first_token_count INTEGER NOT NULL DEFAULT 0,
    generation_ms INTEGER NOT NULL DEFAULT 0,
    generation_tokens INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY(day, provider)
);

CREATE TABLE IF NOT EXISTS usage_minutes (
    minute INTEGER PRIMARY KEY,
    requests INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_usage_minutes_requests ON usage_minutes(requests DESC);

CREATE TABLE IF NOT EXISTS credit_daily (
    account_id TEXT NOT NULL,
    day TEXT NOT NULL,
    baseline REAL NOT NULL,
    latest REAL NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY(account_id, day)
);

CREATE TABLE IF NOT EXISTS credit_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    account_id TEXT NOT NULL,
    amount REAL NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS credit_balance (
    account_id TEXT PRIMARY KEY,
    balance REAL NOT NULL,
    updated_at INTEGER NOT NULL
);

-- 权益包明细：刷新积分时按上游返回整体替换。
-- 到期时间来自 expire_time，剩余额度 = credits_limit - credits_amount，
-- 用来提示近期会过期作废的积分。
CREATE TABLE IF NOT EXISTS credit_packs (
    account_id TEXT NOT NULL,
    pack_id TEXT NOT NULL,
    name TEXT NOT NULL DEFAULT '',
    remaining REAL NOT NULL DEFAULT 0,
    expire_at INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY(account_id, pack_id)
);
CREATE INDEX IF NOT EXISTS idx_credit_packs_expire
    ON credit_packs(account_id, expire_at);

CREATE TABLE IF NOT EXISTS model_catalog_snapshot (
    scope TEXT PRIMARY KEY,
    payload TEXT NOT NULL,
    fetched_at INTEGER NOT NULL,
    account_id TEXT NOT NULL DEFAULT ''
);

-- 原生 agent 通道的工具轮次状态：下游回灌工具结果时按这张表续接。
-- 主键带 conversation_id：同一个 conversation_key 下可能存在多条并行分支
-- （分叉会话、并行子代理），各自的上游会话必须分别保存，不能互相覆盖。
CREATE TABLE IF NOT EXISTS native_sessions (
    conversation_key TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    agent_run_id TEXT NOT NULL DEFAULT '',
    account_id TEXT NOT NULL DEFAULT '',
    request_seq INTEGER NOT NULL DEFAULT 1,
    pending TEXT NOT NULL DEFAULT '[]',
    updated_at INTEGER NOT NULL,
    protocol TEXT NOT NULL DEFAULT 'v3',
    context_id TEXT NOT NULL DEFAULT '',
    user_message_id TEXT NOT NULL DEFAULT '',
    history_ids TEXT NOT NULL DEFAULT '[]',
    histories TEXT NOT NULL DEFAULT '[]',
    auto_results TEXT NOT NULL DEFAULT '[]',
    after_compaction INTEGER NOT NULL DEFAULT 0,
    -- 会话族：同一段对话换个模型后会话键会变，族号不变，用来找到旧模型的会话
    family TEXT NOT NULL DEFAULT '',
    -- 这条会话属于哪个模型；模型不同的旧上下文不能续接
    model TEXT NOT NULL DEFAULT '',
    -- 服务端续聊匹配签名：上一轮助手回复正文的哈希，用来确认客户端历史与本地会话一致
    cont_sig TEXT NOT NULL DEFAULT '',
    -- 完整历史链签名（角色+正文+工具调用+图片）：续聊必须整条前缀一致，防止套话回复碰撞串话
    chain_sig TEXT NOT NULL DEFAULT '',
    -- 待送插话正文：插话两步 Step 1 又产出客户端工具调用时暂存，等工具循环结束后在同会话补发
    deferred_followup TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (conversation_key, conversation_id)
);

-- 账单接口按会话累计返回，这里记住上一次的累计值，用来算每次请求的增量
CREATE TABLE IF NOT EXISTS billing_state (
    session_id TEXT PRIMARY KEY,
    input_tokens INTEGER NOT NULL DEFAULT 0,
    output_tokens INTEGER NOT NULL DEFAULT 0,
    cached_tokens INTEGER NOT NULL DEFAULT 0,
    credits REAL NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL
);

-- Responses API 的续轮历史：只存每轮增量，previous_response_id 沿 previous_id 还原
CREATE TABLE IF NOT EXISTS response_history (
    response_id TEXT PRIMARY KEY,
    previous_id TEXT NOT NULL DEFAULT '',
    messages TEXT NOT NULL DEFAULT '[]',
    assistant TEXT NOT NULL DEFAULT '{}',
    response TEXT NOT NULL DEFAULT '{}',
    created_at INTEGER NOT NULL,
    api_key_id TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_response_history_created
    ON response_history(created_at DESC);

-- 图片/视频生成历史：文件默认留在 data/media，只有手动删除才清理
CREATE TABLE IF NOT EXISTS media_jobs (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    prompt TEXT NOT NULL,
    params TEXT NOT NULL DEFAULT '{}',
    status TEXT NOT NULL DEFAULT 'queued',
    progress TEXT NOT NULL DEFAULT '',
    file_path TEXT NOT NULL DEFAULT '',
    poster_path TEXT NOT NULL DEFAULT '',
    upstream_uri TEXT NOT NULL DEFAULT '',
    account_id TEXT NOT NULL DEFAULT '',
    api_key_id TEXT NOT NULL DEFAULT '',
    idempotency_key TEXT NOT NULL DEFAULT '',
    model TEXT NOT NULL DEFAULT '',
    credits REAL NOT NULL DEFAULT 0,
    billing_type TEXT NOT NULL DEFAULT '',
    error TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL,
    finished_at INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_media_kind_created
    ON media_jobs(kind, created_at DESC);

CREATE TABLE IF NOT EXISTS admin_tokens (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    token_hash TEXT NOT NULL,
    prefix TEXT NOT NULL,
    scope TEXT NOT NULL,
    service_backend TEXT NOT NULL DEFAULT '',
    enabled INTEGER NOT NULL DEFAULT 1,
    expires_at INTEGER,
    created_at INTEGER NOT NULL,
    created_by TEXT NOT NULL DEFAULT '',
    last_used_at INTEGER,
    last_used_ip TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_admin_tokens_prefix
    ON admin_tokens(prefix);

CREATE TABLE IF NOT EXISTS api_key_panel_ids (
    panel_id INTEGER PRIMARY KEY AUTOINCREMENT,
    key_id TEXT NOT NULL UNIQUE
);

-- 多 worker 共享状态：每个在途请求一行，带过期时间；worker 退出后按过期清理
CREATE TABLE IF NOT EXISTS account_inflight (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    account_id TEXT NOT NULL,
    owner_pid INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_account_inflight_account
    ON account_inflight(account_id, expires_at);

-- 跨进程锁与主 worker 租约：名字唯一，持有者带过期时间
CREATE TABLE IF NOT EXISTS runtime_locks (
    name TEXT PRIMARY KEY,
    owner TEXT NOT NULL,
    expires_at REAL NOT NULL
);

-- 登录失败限流：多 worker 共享，按 key 统计时间窗口内的失败次数
CREATE TABLE IF NOT EXISTS login_failures (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    key TEXT NOT NULL,
    at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_login_failures_key ON login_failures(key, at);

-- 管理台实时事件：多 worker 下用表轮询代替进程内队列
CREATE TABLE IF NOT EXISTS bus_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    payload TEXT NOT NULL,
    created_at INTEGER NOT NULL
);

-- 通用凭据表：跨后端按 kind 存加密凭据，鉴权方式变化只扩展 kind，不改表结构
CREATE TABLE IF NOT EXISTS account_credentials (
    provider TEXT NOT NULL,
    account_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    secret_enc TEXT NOT NULL DEFAULT '',
    expires_at INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (provider, account_id, kind)
);
CREATE INDEX IF NOT EXISTS idx_account_credentials_account ON account_credentials(provider, account_id);

-- 通用会话粘性绑定：按 provider 隔离，替代各后端独立粘性表
CREATE TABLE IF NOT EXISTS conversation_affinity (
    provider TEXT NOT NULL,
    conversation_key TEXT NOT NULL,
    account_id TEXT NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (provider, conversation_key)
);
CREATE INDEX IF NOT EXISTS idx_conversation_affinity_updated ON conversation_affinity(provider, updated_at);

-- 通用模型目录缓存：按 provider 存原始目录 JSON 快照
CREATE TABLE IF NOT EXISTS provider_catalog (
    provider TEXT PRIMARY KEY,
    payload TEXT NOT NULL DEFAULT '[]',
    fetched_at INTEGER NOT NULL DEFAULT 0
);

-- xhx 后端账号池（独立于 trae accounts，避免 user_id 唯一键与账号列表串后端）
CREATE TABLE IF NOT EXISTS xhx_accounts (
    uid TEXT PRIMARY KEY,
    nickname TEXT NOT NULL DEFAULT '',
    access_token_enc TEXT NOT NULL DEFAULT '',
    refresh_token_enc TEXT NOT NULL DEFAULT '',
    expires_at INTEGER NOT NULL DEFAULT 0,
    office_identity TEXT NOT NULL DEFAULT '',
    office_org_name TEXT NOT NULL DEFAULT '',
    office_org_role TEXT NOT NULL DEFAULT '',
    imported_at TEXT NOT NULL DEFAULT '',
    register_at TEXT NOT NULL DEFAULT '',
    device_bound TEXT NOT NULL DEFAULT '',
    device_checked_at TEXT NOT NULL DEFAULT '',
    device_bound_at TEXT NOT NULL DEFAULT '',
    device_id TEXT NOT NULL DEFAULT '',
    client_device_id TEXT NOT NULL DEFAULT '',
    device_needs_bind INTEGER NOT NULL DEFAULT 0,
    device_session_id TEXT NOT NULL DEFAULT '',
    session_capped INTEGER NOT NULL DEFAULT 0,
    disabled INTEGER NOT NULL DEFAULT 0,
    model_disabled INTEGER NOT NULL DEFAULT 0,
    login_method TEXT NOT NULL DEFAULT '',
    phone TEXT NOT NULL DEFAULT '',
    nation_code TEXT NOT NULL DEFAULT '86',
    password_enc TEXT NOT NULL DEFAULT '',
    relogin_at TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL DEFAULT 0,
    pool_id TEXT NOT NULL DEFAULT '',
    sort_order INTEGER NOT NULL DEFAULT 0,
    pool_sort_order INTEGER NOT NULL DEFAULT 0,
    note TEXT NOT NULL DEFAULT ''
);

-- xhx 每账号稳定虚拟设备档案
CREATE TABLE IF NOT EXISTS xhx_devices (
    uid TEXT PRIMARY KEY,
    client_device_id TEXT NOT NULL,
    device_name TEXT NOT NULL,
    os_version TEXT NOT NULL DEFAULT '',
    machine_json TEXT NOT NULL DEFAULT '{}',
    created_at INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL DEFAULT 0
);

-- xhx 积分快照（余额、账单、发放记录）
CREATE TABLE IF NOT EXISTS xhx_points (
    uid TEXT PRIMARY KEY,
    snapshot_json TEXT NOT NULL DEFAULT '{}',
    updated_at INTEGER NOT NULL DEFAULT 0
);

-- xhx 模型目录缓存
CREATE TABLE IF NOT EXISTS xhx_catalog (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    payload TEXT NOT NULL DEFAULT '[]',
    fetched_at INTEGER NOT NULL DEFAULT 0
);

-- xhx 风控/换号事件
CREATE TABLE IF NOT EXISTS xhx_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL DEFAULT '',
    uid TEXT NOT NULL DEFAULT '',
    code TEXT NOT NULL DEFAULT '',
    message TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_xhx_events_id ON xhx_events(id DESC);

-- xhx 会话粘性绑定（独立表，避免受 accounts 外键约束）
CREATE TABLE IF NOT EXISTS xhx_conversation_accounts (
    conversation_key TEXT PRIMARY KEY,
    uid TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_xhx_conversation_accounts_updated ON xhx_conversation_accounts(updated_at);

-- 统一积分快照：每个后端每个账号一行；balance 为上游校准余额，spent 为本地实时扣减。
CREATE TABLE IF NOT EXISTS credit_snapshots (
    provider TEXT NOT NULL,
    account_id TEXT NOT NULL,
    balance REAL NOT NULL DEFAULT 0,
    spent REAL NOT NULL DEFAULT 0,
    available REAL NOT NULL DEFAULT 0,
    last_reason TEXT NOT NULL DEFAULT '',
    synced_at INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(provider, account_id)
);

-- 统一积分流水：收入/支出按后端、日期记录。
CREATE TABLE IF NOT EXISTS credit_ledger (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    provider TEXT NOT NULL,
    account_id TEXT NOT NULL DEFAULT '',
    day TEXT NOT NULL,
    kind TEXT NOT NULL,
    amount REAL NOT NULL DEFAULT 0,
    reason TEXT NOT NULL DEFAULT '',
    ref TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_credit_ledger_provider_day ON credit_ledger(provider, day);
CREATE INDEX IF NOT EXISTS idx_credit_ledger_ref ON credit_ledger(ref);
`
