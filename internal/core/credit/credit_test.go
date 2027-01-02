package credit

import (
	"context"
	"database/sql"
	"math"
	"testing"
	"time"

	"github.com/many-mouth/many-mouth/internal/core/store"
)

func testCreditDB(t *testing.T) *store.DB {
	t.Helper()
	db, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestSyncAndDebitSnapshotLedger(t *testing.T) {
	db := testCreditDB(t)
	ctx := context.Background()

	// 首次同步：全额记为 account_add 收入。
	res, err := Sync(ctx, db, ProviderTrae, "acc-1", 100, "")
	if err != nil {
		t.Fatal(err)
	}
	if !res.Initial || math.Abs(res.Income-100) > 1e-9 {
		t.Fatalf("initial sync = %+v", res)
	}
	snap, err := Snapshot(ctx, db, ProviderTrae, "acc-1")
	if err != nil || snap == nil {
		t.Fatalf("snapshot err=%v snap=%+v", err, snap)
	}
	if math.Abs(snap.Available-100) > 1e-9 || snap.SyncedAt == 0 {
		t.Fatalf("snapshot = %+v", snap)
	}

	// 使用实时扣减：快照可用余额立即下降。
	if err := db.Tx(ctx, func(tx *sql.Tx) error {
		return DebitTx(ctx, tx, ProviderTrae, "acc-1", 20, "req-1")
	}); err != nil {
		t.Fatal(err)
	}
	snap, _ = Snapshot(ctx, db, ProviderTrae, "acc-1")
	if snap == nil || math.Abs(snap.Available-80) > 1e-9 || math.Abs(snap.Spent-20) > 1e-9 {
		t.Fatalf("after debit snapshot = %+v", snap)
	}
	var legacySpent float64
	if err := db.Read().QueryRowContext(ctx, "SELECT spent FROM credit_balance WHERE account_id = ?", "acc-1").Scan(&legacySpent); err != nil {
		t.Fatal(err)
	}
	if math.Abs(legacySpent-20) > 1e-9 {
		t.Fatalf("legacy spent = %v, want 20", legacySpent)
	}

	// 上游刷新余额与本地扣减后一致：不重复记收入。
	res, err = Sync(ctx, db, ProviderTrae, "acc-1", 80, "refresh")
	if err != nil {
		t.Fatal(err)
	}
	if res.Income != 0 {
		t.Fatalf("calibration income = %v, want 0", res.Income)
	}

	// 上游余额增加：增量记收入并可指定原因。
	if err := SetPendingReason(ctx, db, ProviderTrae, "acc-1", "checkin"); err != nil {
		t.Fatal(err)
	}
	res, err = Sync(ctx, db, ProviderTrae, "acc-1", 110, "refresh")
	if err != nil {
		t.Fatal(err)
	}
	if math.Abs(res.Income-30) > 1e-9 {
		t.Fatalf("checkin income = %v, want 30", res.Income)
	}

	inc, exp, err := HistoryByDay(ctx, db, ProviderTrae, DayKey(time.Now()), DayKey(time.Now()))
	if err != nil {
		t.Fatal(err)
	}
	today := DayKey(time.Now())
	if math.Abs(inc[today]-130) > 1e-9 {
		t.Fatalf("income today = %v, want 130", inc[today])
	}
	if math.Abs(exp[today]-20) > 1e-9 {
		t.Fatalf("expense today = %v, want 20", exp[today])
	}
}

func TestXhxModelPriceMultiplier(t *testing.T) {
	db := testCreditDB(t)
	ctx := context.Background()
	payload := `[{"name":"m1","multiplier":2,"points_multiplier":1.5,"billing_multiplier":2,"billing_effective_multiplier":1.2,"billing_status":"discount"},{"name":"m2","points_multiplier":0.5}]`
	if _, err := db.Write().ExecContext(ctx, "INSERT INTO xhx_catalog(id, payload, fetched_at) VALUES(1, ?, 1)", payload); err != nil {
		t.Fatal(err)
	}
	if got := XhxModelPriceMultiplier(ctx, db, "m1"); math.Abs(got-1.2) > 1e-9 {
		t.Fatalf("m1 price = %v, want 1.2", got)
	}
	if got := XhxModelPriceMultiplier(ctx, db, "m2"); math.Abs(got-0.5) > 1e-9 {
		t.Fatalf("m2 price = %v, want 0.5", got)
	}
}

func TestSnapshotAvailableTxCalibrationGuard(t *testing.T) {
	db := testCreditDB(t)
	ctx := context.Background()

	err := db.Tx(ctx, func(tx *sql.Tx) error {
		if err := DebitTx(ctx, tx, ProviderBuddy, "acc-unseeded", 10, "r1"); err != nil {
			return err
		}
		avail, calibrated, err := SnapshotAvailableTx(ctx, tx, ProviderBuddy, "acc-unseeded")
		if err != nil {
			return err
		}
		if calibrated || avail >= 0 {
			t.Fatalf("unseeded debit: avail=%v calibrated=%v, want calibrated=false and avail<0", avail, calibrated)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := Sync(ctx, db, ProviderBuddy, "acc-seeded", 10, ""); err != nil {
		t.Fatal(err)
	}
	err = db.Tx(ctx, func(tx *sql.Tx) error {
		if err := DebitTx(ctx, tx, ProviderBuddy, "acc-seeded", 12, "r2"); err != nil {
			return err
		}
		avail, calibrated, err := SnapshotAvailableTx(ctx, tx, ProviderBuddy, "acc-seeded")
		if err != nil {
			return err
		}
		if !calibrated || avail > 0 {
			t.Fatalf("calibrated debit: avail=%v calibrated=%v, want calibrated=true and avail<=0", avail, calibrated)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
