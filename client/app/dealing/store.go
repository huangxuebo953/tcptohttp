package dealing

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

const (
	OrderStatusPending    = "pending"
	OrderStatusProcessing = "processing"
	OrderStatusSynced     = "synced"
	OrderStatusFailed     = "failed"
)

type SQLiteRechargeStore struct {
	db *sql.DB
}

func NewSQLiteRechargeStore(dbPath string) (*SQLiteRechargeStore, error) {
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)

	schema := `
CREATE TABLE IF NOT EXISTS deal_orders (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	order_no TEXT NOT NULL UNIQUE,
	user_id TEXT NOT NULL DEFAULT '',
	amount INTEGER NOT NULL DEFAULT 0,
	channel TEXT NOT NULL DEFAULT '',
	raw_payload TEXT NOT NULL DEFAULT '',
	created_at INTEGER NOT NULL DEFAULT 0,
	status TEXT NOT NULL DEFAULT 'pending',
	retry_count INTEGER NOT NULL DEFAULT 0,
	next_retry_at INTEGER NOT NULL DEFAULT 0,
	claimed_at INTEGER NOT NULL DEFAULT 0,
	last_err TEXT NOT NULL DEFAULT '',
	synced_at INTEGER NOT NULL DEFAULT 0
);`
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, err
	}

	s := &SQLiteRechargeStore{db: db}
	if err := s.ensureColumns(); err != nil {
		_ = db.Close()
		return nil, err
	}

	if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_deal_orders_claim ON deal_orders(status, next_retry_at, id);`); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *SQLiteRechargeStore) ensureColumns() error {
	alters := []string{
		`ALTER TABLE deal_orders ADD COLUMN status TEXT NOT NULL DEFAULT 'pending'`,
		`ALTER TABLE deal_orders ADD COLUMN retry_count INTEGER NOT NULL DEFAULT 0`,
		`ALTER TABLE deal_orders ADD COLUMN next_retry_at INTEGER NOT NULL DEFAULT 0`,
		`ALTER TABLE deal_orders ADD COLUMN claimed_at INTEGER NOT NULL DEFAULT 0`,
		`ALTER TABLE deal_orders ADD COLUMN last_err TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE deal_orders ADD COLUMN synced_at INTEGER NOT NULL DEFAULT 0`,
	}
	for _, stmt := range alters {
		if _, err := s.db.Exec(stmt); err != nil && !strings.Contains(strings.ToLower(err.Error()), "duplicate column") {
			return err
		}
	}
	return nil
}

func (s *SQLiteRechargeStore) SaveIfAbsent(order RechargeOrder) (bool, error) {
	orderNo := strings.TrimSpace(order.OrderNo)
	if orderNo == "" {
		return false, fmt.Errorf("empty order_no")
	}
	res, err := s.db.Exec(
		`INSERT OR IGNORE INTO deal_orders(
			order_no, user_id, amount, channel, raw_payload, created_at, status, next_retry_at
		) VALUES(?, ?, ?, ?, ?, ?, ?, 0)`,
		orderNo,
		order.UserID,
		order.Amount,
		order.Channel,
		order.RawPayload,
		order.CreatedAt.Unix(),
		OrderStatusPending,
	)
	if err != nil {
		return false, err
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return rows > 0, nil
}

func (s *SQLiteRechargeStore) RecoverStaleProcessing(ctx context.Context, leaseTTL time.Duration) error {
	cutoff := time.Now().Add(-leaseTTL).Unix()
	_, err := s.db.ExecContext(ctx,
		`UPDATE deal_orders
		 SET status = ?, claimed_at = 0
		 WHERE status = ? AND claimed_at > 0 AND claimed_at <= ?`,
		OrderStatusPending, OrderStatusProcessing, cutoff,
	)
	return err
}

func (s *SQLiteRechargeStore) ClaimPending(ctx context.Context, limit int, leaseTTL time.Duration) ([]RechargeOrder, error) {
	if limit <= 0 {
		limit = 30
	}
	now := time.Now().Unix()
	staleCutoff := time.Now().Add(-leaseTTL).Unix()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(ctx,
		`SELECT order_no, user_id, amount, channel, raw_payload, created_at, retry_count
		 FROM deal_orders
		 WHERE (status = ? AND next_retry_at <= ?)
		    OR (status = ? AND claimed_at > 0 AND claimed_at <= ?)
		 ORDER BY id ASC
		 LIMIT ?`,
		OrderStatusPending, now,
		OrderStatusProcessing, staleCutoff,
		limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var orders []RechargeOrder
	for rows.Next() {
		var (
			o       RechargeOrder
			created int64
		)
		if err := rows.Scan(&o.OrderNo, &o.UserID, &o.Amount, &o.Channel, &o.RawPayload, &created, &o.RetryCount); err != nil {
			return nil, err
		}
		o.CreatedAt = time.Unix(created, 0)
		orders = append(orders, o)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(orders) == 0 {
		return nil, tx.Commit()
	}

	stmt, err := tx.PrepareContext(ctx,
		`UPDATE deal_orders SET status = ?, claimed_at = ? WHERE order_no = ?`,
	)
	if err != nil {
		return nil, err
	}
	defer stmt.Close()

	for _, o := range orders {
		if _, err := stmt.ExecContext(ctx, OrderStatusProcessing, now, o.OrderNo); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return orders, nil
}

func (s *SQLiteRechargeStore) MarkSynced(ctx context.Context, orderNo string) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE deal_orders
		 SET status = ?, claimed_at = 0, last_err = '', synced_at = ?
		 WHERE order_no = ?`,
		OrderStatusSynced, time.Now().Unix(), orderNo,
	)
	return err
}

func (s *SQLiteRechargeStore) MarkRetry(ctx context.Context, orderNo string, retryCount int, nextRetry time.Time, lastErr string) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE deal_orders
		 SET status = ?, retry_count = ?, next_retry_at = ?, claimed_at = 0, last_err = ?
		 WHERE order_no = ?`,
		OrderStatusPending, retryCount, nextRetry.Unix(), truncateErr(lastErr), orderNo,
	)
	return err
}

func (s *SQLiteRechargeStore) MarkFailed(ctx context.Context, orderNo string, retryCount int, lastErr string) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE deal_orders
		 SET status = ?, retry_count = ?, claimed_at = 0, last_err = ?
		 WHERE order_no = ?`,
		OrderStatusFailed, retryCount, truncateErr(lastErr), orderNo,
	)
	return err
}

func truncateErr(s string) string {
	s = strings.TrimSpace(s)
	if len(s) > 500 {
		return s[:500]
	}
	return s
}

func (s *SQLiteRechargeStore) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}
