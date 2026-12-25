package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/MengseuThoeng/kafscope/backend/internal/alert"
)

var (
	ErrRuleNotFound = errors.New("alert rule not found")
	ErrNoWebhook    = errors.New("no webhook")
)

// Lag is kept for each minute, and as the highest of ten minutes for longer.
const (
	fineStep   = 1
	coarseStep = 10
)

func toMinutes(t time.Time) int64 { return t.Unix() / 60 }

// RecordLag saves the lag of a cluster's groups in the minute of at.
func (s *Store) RecordLag(ctx context.Context, clusterID string, at time.Time, samples []alert.Sample) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		find, err := tx.PrepareContext(ctx, `INSERT INTO lag_series (cluster_id, group_name, topic) VALUES (?, ?, ?)
			ON CONFLICT DO UPDATE SET topic = excluded.topic RETURNING id`)
		if err != nil {
			return err
		}
		defer func() { _ = find.Close() }()
		add, err := tx.PrepareContext(ctx, `INSERT INTO lag (series_id, step, at, lag) VALUES (?, ?, ?, ?)
			ON CONFLICT DO UPDATE SET lag = max(lag, excluded.lag)`)
		if err != nil {
			return err
		}
		defer func() { _ = add.Close() }()
		minute := toMinutes(at)
		for _, sample := range samples {
			var id int64
			if err := find.QueryRowContext(ctx, clusterID, sample.Group, sample.Topic).Scan(&id); err != nil {
				return err
			}
			for _, step := range []int64{fineStep, coarseStep} {
				if _, err := add.ExecContext(ctx, id, step, minute/step*step, sample.Lag); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

// Lag returns the highest lag of each bucket since from, oldest first. fine
// reads the values of each minute, which are not kept for long.
func (s *Store) Lag(ctx context.Context, clusterID, group, topic string, from time.Time, bucket time.Duration, fine bool) ([]alert.Point, error) {
	step := coarseStep
	if fine {
		step = fineStep
	}
	size := int64(bucket / time.Minute)
	rows, err := s.db.QueryContext(ctx, `SELECT at / ? * ?, MAX(lag) FROM lag
		WHERE series_id = (SELECT id FROM lag_series WHERE cluster_id = ? AND group_name = ? AND topic = ?) AND step = ? AND at >= ?
		GROUP BY 1 ORDER BY 1`, size, size, clusterID, group, topic, step, toMinutes(from))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []alert.Point
	for rows.Next() {
		var at, lag int64
		if err := rows.Scan(&at, &lag); err != nil {
			return nil, err
		}
		out = append(out, alert.Point{Time: time.Unix(at*60, 0), Lag: lag})
	}
	return out, rows.Err()
}

// LagTopics returns the topics of a group that have their own history.
func (s *Store) LagTopics(ctx context.Context, clusterID, group string) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT topic FROM lag_series WHERE cluster_id = ? AND group_name = ? AND topic <> '' ORDER BY topic", clusterID, group)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var topic string
		if err := rows.Scan(&topic); err != nil {
			return nil, err
		}
		out = append(out, topic)
	}
	return out, rows.Err()
}

// PruneLag removes the values of each minute from before fine, those of ten
// minutes and alerts that ended before coarse, and what is empty then.
func (s *Store) PruneLag(ctx context.Context, fine, coarse time.Time) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		for _, del := range []struct {
			step   int
			before time.Time
		}{{fineStep, fine}, {coarseStep, coarse}} {
			// Going through the series lets it use the primary key.
			if _, err := tx.ExecContext(ctx, `DELETE FROM lag WHERE (series_id, step, at) IN (
				SELECT l.series_id, l.step, l.at FROM lag_series CROSS JOIN lag l ON l.series_id = lag_series.id AND l.step = ? AND l.at < ?)`,
				del.step, toMinutes(del.before)); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, "DELETE FROM lag_series WHERE NOT EXISTS (SELECT 1 FROM lag WHERE series_id = lag_series.id)"); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, "DELETE FROM alerts WHERE ended_at < ?", coarse.Unix())
		return err
	})
}

// DeleteLag removes the history and the alert rules of a cluster.
func (s *Store) DeleteLag(ctx context.Context, clusterID string) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, "DELETE FROM lag_series WHERE cluster_id = ?", clusterID); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, "DELETE FROM alert_rules WHERE cluster_id = ?", clusterID)
		return err
	})
}

func (s *Store) AlertRules(ctx context.Context, clusterID string) ([]alert.Rule, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT id, cluster_id, group_name, lag, minutes FROM alert_rules WHERE cluster_id = ? ORDER BY group_name, lag, id", clusterID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []alert.Rule
	for rows.Next() {
		var r alert.Rule
		if err := rows.Scan(&r.ID, &r.ClusterID, &r.Group, &r.Lag, &r.Minutes); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Store) CreateAlertRule(ctx context.Context, r alert.Rule) error {
	_, err := s.db.ExecContext(ctx, "INSERT INTO alert_rules (id, cluster_id, group_name, lag, minutes) VALUES (?, ?, ?, ?, ?)",
		r.ID, r.ClusterID, r.Group, r.Lag, r.Minutes)
	return err
}

func (s *Store) UpdateAlertRule(ctx context.Context, r alert.Rule) error {
	res, err := s.db.ExecContext(ctx, "UPDATE alert_rules SET group_name = ?, lag = ?, minutes = ? WHERE id = ? AND cluster_id = ?",
		r.Group, r.Lag, r.Minutes, r.ID, r.ClusterID)
	return changedOne(res, err, ErrRuleNotFound)
}

// DeleteAlertRule also removes its alerts.
func (s *Store) DeleteAlertRule(ctx context.Context, clusterID, id string) error {
	res, err := s.db.ExecContext(ctx, "DELETE FROM alert_rules WHERE id = ? AND cluster_id = ?", id, clusterID)
	return changedOne(res, err, ErrRuleNotFound)
}

const selectAlerts = `SELECT alerts.id, rule_id, cluster_id, alerts.group_name, max_lag, alerts.minutes, alerts.lag, peak, started_at, ended_at, told, told_end
	FROM alerts JOIN alert_rules ON alert_rules.id = rule_id `

type alertRow struct {
	alert.Alert
	told, toldEnd bool
}

func (s *Store) alerts(ctx context.Context, where string, args ...any) ([]alertRow, error) {
	rows, err := s.db.QueryContext(ctx, selectAlerts+where, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []alertRow
	for rows.Next() {
		var (
			a       alertRow
			started int64
			ended   sql.NullInt64
		)
		if err := rows.Scan(&a.ID, &a.RuleID, &a.ClusterID, &a.Group, &a.Limit, &a.Minutes, &a.Lag, &a.Peak, &started, &ended, &a.told, &a.toldEnd); err != nil {
			return nil, err
		}
		a.Started = time.Unix(started, 0)
		if ended.Valid {
			a.Ended = time.Unix(ended.Int64, 0)
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func plain(rows []alertRow, err error) ([]alert.Alert, error) {
	out := make([]alert.Alert, len(rows))
	for i, r := range rows {
		out[i] = r.Alert
	}
	return out, err
}

// FiringAlerts returns the newest first.
func (s *Store) FiringAlerts(ctx context.Context, clusterID string) ([]alert.Alert, error) {
	return plain(s.alerts(ctx, "WHERE cluster_id = ? AND ended_at IS NULL ORDER BY alerts.id DESC", clusterID))
}

// PastAlerts returns the last ones that ended.
func (s *Store) PastAlerts(ctx context.Context, clusterID string, limit int) ([]alert.Alert, error) {
	return plain(s.alerts(ctx, "WHERE cluster_id = ? AND ended_at IS NOT NULL ORDER BY ended_at DESC, alerts.id DESC LIMIT ?", clusterID, limit))
}

// SaveAlerts starts, updates and ends alerts. Those with an ID exist already.
func (s *Store) SaveAlerts(ctx context.Context, alerts []alert.Alert) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		for _, a := range alerts {
			var ended any
			if !a.Ended.IsZero() {
				ended = a.Ended.Unix()
			}
			var err error
			if a.ID == 0 {
				// The rule may have been removed since it was read.
				_, err = tx.ExecContext(ctx, `INSERT INTO alerts (rule_id, group_name, max_lag, minutes, lag, peak, started_at)
					SELECT id, ?, ?, ?, ?, ?, ? FROM alert_rules WHERE id = ? ON CONFLICT DO NOTHING`,
					a.Group, a.Limit, a.Minutes, a.Lag, a.Peak, a.Started.Unix(), a.RuleID)
			} else {
				_, err = tx.ExecContext(ctx, "UPDATE alerts SET lag = ?, peak = ?, ended_at = ? WHERE id = ?", a.Lag, a.Peak, ended, a.ID)
			}
			if err != nil {
				return err
			}
		}
		return nil
	})
}

// UntoldNotices returns what nobody was told about yet, oldest first.
func (s *Store) UntoldNotices(ctx context.Context) ([]alert.Notice, error) {
	rows, err := s.alerts(ctx, "WHERE told = 0 OR told_end = 0 AND ended_at IS NOT NULL ORDER BY alerts.id LIMIT 500")
	var out []alert.Notice
	for _, r := range rows {
		if !r.told {
			out = append(out, alert.Notice{Alert: r.Alert})
		}
		if !r.toldEnd && !r.Ended.IsZero() {
			out = append(out, alert.Notice{Alert: r.Alert, End: true})
		}
	}
	return out, err
}

func (s *Store) MarkTold(ctx context.Context, notices []alert.Notice) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		for _, n := range notices {
			query := "UPDATE alerts SET told = 1 WHERE id = ?"
			if n.End {
				query = "UPDATE alerts SET told_end = 1 WHERE id = ?"
			}
			if _, err := tx.ExecContext(ctx, query, n.ID); err != nil {
				return err
			}
		}
		return nil
	})
}

const webhookSetting = "webhook"

// Webhook returns ErrNoWebhook if there is none.
func (s *Store) Webhook(ctx context.Context) (alert.Webhook, error) {
	var (
		h      alert.Webhook
		sealed []byte
	)
	err := s.db.QueryRowContext(ctx, "SELECT value FROM settings WHERE name = ?", webhookSetting).Scan(&sealed)
	if errors.Is(err, sql.ErrNoRows) {
		return h, ErrNoWebhook
	}
	if err != nil {
		return h, err
	}
	data, err := s.sealer.open(sealed, webhookSetting)
	if err != nil {
		return h, errors.New("can't decrypt the saved webhook: KAFSCOPE_SECRET_KEY or secret.key is not the one it was saved with")
	}
	return h, json.Unmarshal(data, &h)
}

func (s *Store) SetWebhook(ctx context.Context, h alert.Webhook) error {
	data, err := json.Marshal(h)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, "INSERT INTO settings (name, value) VALUES (?, ?) ON CONFLICT DO UPDATE SET value = excluded.value",
		webhookSetting, s.sealer.seal(data, webhookSetting))
	return err
}

func (s *Store) DeleteWebhook(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, "DELETE FROM settings WHERE name = ?", webhookSetting)
	return err
}

func (s *Store) inTx(ctx context.Context, f func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := f(tx); err != nil {
		return err
	}
	return tx.Commit()
}
