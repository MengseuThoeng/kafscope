package store

import (
	"context"
	"strings"
	"time"

	"github.com/MengseuThoeng/kafscope/backend/internal/account"
)

// AddEvent writes to the audit log, and removes entries from before oldest.
func (s *Store) AddEvent(ctx context.Context, e account.Event, oldest time.Time) error {
	if _, err := s.db.ExecContext(ctx,
		"INSERT INTO audit (at, user, action, cluster_id, cluster_name, target, details, error) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
		e.Time.UnixMilli(), e.User, e.Action, e.ClusterID, e.ClusterName, e.Target, e.Details, e.Error); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, "DELETE FROM audit WHERE at < ?", oldest.UnixMilli())
	return err
}

// Events returns the newest entries first, and how many match. Every word of
// search has to be part of an entry.
func (s *Store) Events(ctx context.Context, search string, offset, limit int) ([]account.Event, int, error) {
	where, args := "1", []any{}
	for word := range strings.FieldsSeq(search) {
		where += ` AND user || ' ' || action || ' ' || cluster_name || ' ' || target || ' ' || details || ' ' || error LIKE ? ESCAPE '\'`
		args = append(args, "%"+strings.NewReplacer(`\`, `\\`, "%", `\%`, "_", `\_`).Replace(word)+"%")
	}
	var total int
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM audit WHERE "+where, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	rows, err := s.db.QueryContext(ctx, "SELECT id, at, user, action, cluster_id, cluster_name, target, details, error FROM audit WHERE "+
		where+" ORDER BY id DESC LIMIT ? OFFSET ?", append(args, limit, offset)...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var out []account.Event
	for rows.Next() {
		var (
			e  account.Event
			at int64
		)
		if err := rows.Scan(&e.ID, &at, &e.User, &e.Action, &e.ClusterID, &e.ClusterName, &e.Target, &e.Details, &e.Error); err != nil {
			return nil, 0, err
		}
		e.Time = time.UnixMilli(at)
		out = append(out, e)
	}
	return out, total, rows.Err()
}
