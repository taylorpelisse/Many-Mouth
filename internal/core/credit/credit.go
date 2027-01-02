package credit

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"strings"
	"time"

	"github.com/many-mouth/many-mouth/internal/core/store"
)

const (
	ProviderTrae  = "trae"
	ProviderXhx   = "xhx"
	ProviderBuddy = "buddy"

	KindIncome  = "income"
	KindExpense = "expense"
)

var cst = time.FixedZone("CST", 8*3600)

// SyncResult 描述一次上游余额同步的结果。
// Income 是本次同步相对上次快照可用余额增加、并写入流水的收入。
type SyncResult struct {
	Income    float64
	Available float64
	Initial   bool
}

// Snapshot 是统一积分快照。
// Balance 是最近一次上游校准余额；Spent 是校准后本地实时扣减；
// Available = Balance - Spent。
// SyncedAt == 0 表示只由本地消耗创建过占位快照，尚未做过上游校准。
type SnapshotRecord struct {
	Provider  string
	AccountID string
	Balance   float64
	Spent     float64
	Available float64
	SyncedAt  int64
	UpdatedAt int64
}

func NormalizeProvider(provider string) string {
	p := strings.ToLower(strings.TrimSpace(provider))
	if p == "" {
		return ProviderTrae
	}
	return p
}

func round4(v float64) float64 {
	return math.Round(v*10000) / 10000
}

func DayKey(t time.Time) string {
	return t.In(cst).Format("2006-01-02")
}

func pendingReasonKey(provider, accountID string) string {
	return "credit:pending_reason:" + NormalizeProvider(provider) + ":" + accountID
}

// SetPendingReason 给下一次快照同步预置原因（如 account_add / checkin）。
// Sync 会在事务内读取并清除该设置，避免跨账号串用。
func SetPendingReason(ctx context.Context, db *store.DB, provider, accountID, reason string) error {
	if db == nil || accountID == "" {
		return nil
	}
	reason = strings.TrimSpace(reason)
	if reason == "" {
		return nil
	}
	return db.SetSetting(ctx, pendingReasonKey(provider, accountID), reason)
}

func takePendingReasonTx(ctx context.Context, tx *sql.Tx, provider, accountID string) string {
	key := pendingReasonKey(provider, accountID)
	var raw string
	if err := tx.QueryRowContext(ctx, "SELECT value FROM settings WHERE key = ?", key).Scan(&raw); err != nil {
		return ""
	}
	_, _ = tx.ExecContext(ctx, "DELETE FROM settings WHERE key = ?", key)
	return strings.TrimSpace(raw)
}

// Sync 将上游刷新到的余额写入统一快照，并把相对上次快照可用余额的增量记为收入。
// 首次建立快照（或此前只有未校准占位快照）时，全额记为收入；
// reason 为空时自动读取 pending reason，仍为空则默认 refresh，首次默认 account_add。
func Sync(ctx context.Context, db *store.DB, provider, accountID string, balance float64, reason string) (SyncResult, error) {
	if db == nil || db.Write() == nil || accountID == "" {
		return SyncResult{}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	provider = NormalizeProvider(provider)
	accountID = strings.TrimSpace(accountID)
	if accountID == "" {
		return SyncResult{}, nil
	}
	balance = round4(balance)
	if balance < 0 {
		balance = 0
	}
	now := time.Now()
	nowUnix := now.Unix()
	day := DayKey(now)
	res := SyncResult{}
	err := db.Tx(ctx, func(tx *sql.Tx) error {
		reason = strings.TrimSpace(reason)
		if pending := takePendingReasonTx(ctx, tx, provider, accountID); pending != "" {
			reason = pending
		}
		if reason == "" {
			reason = "refresh"
		}
		var prevBalance, prevSpent, prevAvailable float64
		var syncedAt, updatedAt int64
		err := tx.QueryRowContext(ctx,
			"SELECT balance, spent, available, synced_at, updated_at FROM credit_snapshots WHERE provider = ? AND account_id = ?",
			provider, accountID).Scan(&prevBalance, &prevSpent, &prevAvailable, &syncedAt, &updatedAt)
		if errors.Is(err, sql.ErrNoRows) {
			res.Initial = true
			res.Available = balance
			if balance > 0.005 {
				if reason == "refresh" {
					reason = "account_add"
				}
				if err := insertLedgerTx(ctx, tx, provider, accountID, KindIncome, balance, reason, "", nowUnix, day); err != nil {
					return err
				}
				res.Income = balance
			}
			_, err = tx.ExecContext(ctx,
				"INSERT INTO credit_snapshots(provider, account_id, balance, spent, available, last_reason, synced_at, updated_at) VALUES(?,?,?,?,?,?,?,?)",
				provider, accountID, balance, 0.0, balance, reason, nowUnix, nowUnix)
			return err
		}
		if err != nil {
			return err
		}
		if updatedAt == 0 {
			updatedAt = nowUnix
		}
		if syncedAt == 0 {
			// 之前只发生过本地扣减、还没有上游校准：以本次余额建立基线并计入收入。
			res.Initial = true
			res.Available = balance
			if balance > 0.005 {
				if reason == "refresh" {
					reason = "account_add"
				}
				if err := insertLedgerTx(ctx, tx, provider, accountID, KindIncome, balance, reason, "", nowUnix, day); err != nil {
					return err
				}
				res.Income = balance
			}
			_, err = tx.ExecContext(ctx,
				"UPDATE credit_snapshots SET balance = ?, spent = 0, available = ?, last_reason = ?, synced_at = ?, updated_at = ? WHERE provider = ? AND account_id = ?",
				balance, balance, reason, nowUnix, nowUnix, provider, accountID)
			return err
		}
		if prevAvailable == 0 && prevBalance != 0 {
			prevAvailable = prevBalance - prevSpent
		}
		delta := round4(balance - prevAvailable)
		if delta > 0.01 {
			if err := insertLedgerTx(ctx, tx, provider, accountID, KindIncome, delta, reason, "", nowUnix, day); err != nil {
				return err
			}
			res.Income = delta
		} else if delta < -0.01 {
			// 上游实际消耗高于本地已扣减部分，补记调整支出，保持快照与流水一致。
			if err := insertLedgerTx(ctx, tx, provider, accountID, KindExpense, -delta, "adjust", "", nowUnix, day); err != nil {
				return err
			}
		}
		res.Available = balance
		_, err = tx.ExecContext(ctx,
			"UPDATE credit_snapshots SET balance = ?, spent = 0, available = ?, last_reason = ?, synced_at = ?, updated_at = ? WHERE provider = ? AND account_id = ?",
			balance, balance, reason, nowUnix, nowUnix, provider, accountID)
		return err
	})
	if err != nil {
		return SyncResult{}, err
	}
	if provider == ProviderTrae && db.Write() != nil {
		_, _ = db.Write().ExecContext(ctx,
			"INSERT INTO credit_balance(account_id, balance, spent, updated_at) VALUES(?,?,0,?) "+
				"ON CONFLICT(account_id) DO UPDATE SET balance=excluded.balance, spent=0, updated_at=excluded.updated_at",
			accountID, balance, nowUnix)
	}
	return res, nil
}

// Debit 在独立事务中扣减本地快照并写支出流水。
func Debit(ctx context.Context, db *store.DB, provider, accountID string, amount float64, requestID string) error {
	if db == nil || db.Write() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return db.Tx(ctx, func(tx *sql.Tx) error {
		return DebitTx(ctx, tx, provider, accountID, amount, requestID)
	})
}

// SnapshotAvailableTx 在事务内读取快照可用余额及是否已做过上游校准（synced_at > 0）。
// 未经上游校准的本地扣减占位行（synced_at = 0）calibrated 返回 false，不应据此判定积分耗尽。
func SnapshotAvailableTx(ctx context.Context, tx *sql.Tx, provider, accountID string) (available float64, calibrated bool, err error) {
	if tx == nil || strings.TrimSpace(accountID) == "" {
		return 0, false, nil
	}
	provider = NormalizeProvider(provider)
	var syncedAt int64
	err = tx.QueryRowContext(ctx,
		"SELECT available, synced_at FROM credit_snapshots WHERE provider = ? AND account_id = ?",
		provider, strings.TrimSpace(accountID)).Scan(&available, &syncedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return available, syncedAt > 0, nil
}

// DebitTx 在调用方事务内扣减本地快照、写支出流水，并同步旧 credit_balance.spent（Trae）。
// 调用方应传入增量 credits（走差额逻辑，重复回灌不会重复扣减）。
func DebitTx(ctx context.Context, tx *sql.Tx, provider, accountID string, amount float64, requestID string) error {
	if tx == nil || strings.TrimSpace(accountID) == "" {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	amount = round4(amount)
	if amount <= 0 {
		return nil
	}
	provider = NormalizeProvider(provider)
	accountID = strings.TrimSpace(accountID)
	now := time.Now()
	nowUnix := now.Unix()
	day := DayKey(now)
	var balance, spent float64
	var syncedAt int64
	err := tx.QueryRowContext(ctx,
		"SELECT balance, spent, synced_at FROM credit_snapshots WHERE provider = ? AND account_id = ?",
		provider, accountID).Scan(&balance, &spent, &syncedAt)
	if errors.Is(err, sql.ErrNoRows) {
		if _, err := tx.ExecContext(ctx,
			"INSERT INTO credit_snapshots(provider, account_id, balance, spent, available, last_reason, synced_at, updated_at) VALUES(?,?,?,?,?,?,?,?)",
			provider, accountID, 0.0, amount, -amount, "usage", 0, nowUnix); err != nil {
			return err
		}
	} else if err != nil {
		return err
	} else {
		spent = round4(spent + amount)
		available := round4(balance - spent)
		if _, err := tx.ExecContext(ctx,
			"UPDATE credit_snapshots SET spent = ?, available = ?, last_reason = ?, updated_at = ? WHERE provider = ? AND account_id = ?",
			spent, available, "usage", nowUnix, provider, accountID); err != nil {
			return err
		}
	}
	if err := insertLedgerTx(ctx, tx, provider, accountID, KindExpense, amount, "usage", requestID, nowUnix, day); err != nil {
		return err
	}
	if provider == ProviderTrae {
		_, _ = tx.ExecContext(ctx,
			"UPDATE credit_balance SET spent = COALESCE(spent, 0) + ? WHERE account_id = ?",
			amount, accountID)
	}
	return nil
}

func insertLedgerTx(ctx context.Context, tx *sql.Tx, provider, accountID, kind string, amount float64, reason, ref string, nowUnix int64, day string) error {
	amount = round4(amount)
	if amount <= 0 {
		return nil
	}
	if day == "" {
		day = DayKey(time.Unix(nowUnix, 0))
	}
	_, err := tx.ExecContext(ctx,
		"INSERT INTO credit_ledger(provider, account_id, day, kind, amount, reason, ref, created_at) VALUES(?,?,?,?,?,?,?,?)",
		provider, accountID, day, kind, amount, reason, ref, nowUnix)
	return err
}

// Snapshot 读取单个账号快照。
func Snapshot(ctx context.Context, db *store.DB, provider, accountID string) (*SnapshotRecord, error) {
	if db == nil || db.Read() == nil || accountID == "" {
		return nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	provider = NormalizeProvider(provider)
	s := &SnapshotRecord{Provider: provider, AccountID: accountID}
	err := db.Read().QueryRowContext(ctx,
		"SELECT balance, spent, available, synced_at, updated_at FROM credit_snapshots WHERE provider = ? AND account_id = ?",
		provider, accountID).Scan(&s.Balance, &s.Spent, &s.Available, &s.SyncedAt, &s.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if s.Available == 0 && s.Balance != 0 {
		s.Available = s.Balance - s.Spent
	}
	return s, nil
}

// Snapshots 读取某个后端全部账号快照。
func Snapshots(ctx context.Context, db *store.DB, provider string) (map[string]SnapshotRecord, error) {
	out := map[string]SnapshotRecord{}
	if db == nil || db.Read() == nil {
		return out, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	provider = NormalizeProvider(provider)
	rows, err := db.Read().QueryContext(ctx,
		"SELECT account_id, balance, spent, available, synced_at, updated_at FROM credit_snapshots WHERE provider = ?", provider)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var s SnapshotRecord
		if err := rows.Scan(&s.AccountID, &s.Balance, &s.Spent, &s.Available, &s.SyncedAt, &s.UpdatedAt); err != nil {
			continue
		}
		s.Provider = provider
		if s.Available == 0 && s.Balance != 0 {
			s.Available = s.Balance - s.Spent
		}
		out[s.AccountID] = s
	}
	return out, rows.Err()
}

// HistoryByDay 返回指定后端在日期范围内按天汇总的收入与支出。
func HistoryByDay(ctx context.Context, db *store.DB, provider, startDay, endDay string) (map[string]float64, map[string]float64, error) {
	income := map[string]float64{}
	expense := map[string]float64{}
	if db == nil || db.Read() == nil {
		return income, expense, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	rows, err := db.Read().QueryContext(ctx,
		"SELECT day, kind, COALESCE(SUM(amount), 0) FROM credit_ledger WHERE provider = ? AND day >= ? AND day <= ? GROUP BY day, kind",
		NormalizeProvider(provider), startDay, endDay)
	if err != nil {
		return income, expense, err
	}
	defer rows.Close()
	for rows.Next() {
		var day, kind string
		var amount float64
		if err := rows.Scan(&day, &kind, &amount); err != nil {
			continue
		}
		switch kind {
		case KindIncome:
			income[day] = round4(amount)
		case KindExpense:
			expense[day] = round4(amount)
		}
	}
	return income, expense, rows.Err()
}

// Seed 供旧数据迁移使用：仅建立基线快照，不记收入。
func Seed(ctx context.Context, tx *sql.Tx, provider, accountID string, balance, spent float64, syncedAt int64) error {
	if tx == nil || accountID == "" {
		return nil
	}
	provider = NormalizeProvider(provider)
	balance = round4(balance)
	spent = round4(spent)
	if balance < 0 {
		balance = 0
	}
	available := round4(balance - spent)
	if syncedAt <= 0 {
		syncedAt = time.Now().Unix()
	}
	_, err := tx.ExecContext(ctx,
		"INSERT OR IGNORE INTO credit_snapshots(provider, account_id, balance, spent, available, last_reason, synced_at, updated_at) VALUES(?,?,?,?,?,?,?,?)",
		provider, accountID, balance, spent, available, "migrated", syncedAt, syncedAt)
	return err
}

// InsertLedgerTx 供迁移补写流水。
func InsertLedgerTx(ctx context.Context, tx *sql.Tx, provider, accountID, day, kind string, amount float64, reason, ref string, createdAt int64) error {
	return insertLedgerTx(ctx, tx, provider, accountID, kind, amount, reason, ref, createdAt, day)
}

// SetZero 将账号快照可用余额压到 0（保留已消耗记录）。
func SetZero(ctx context.Context, db *store.DB, provider, accountID string) error {
	if db == nil || db.Write() == nil || accountID == "" {
		return nil
	}
	provider = NormalizeProvider(provider)
	_, err := db.Write().ExecContext(ctx,
		"UPDATE credit_snapshots SET spent = balance, available = 0, updated_at = ? WHERE provider = ? AND account_id = ?",
		time.Now().Unix(), provider, accountID)
	return err
}
