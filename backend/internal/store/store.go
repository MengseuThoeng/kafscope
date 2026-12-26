// Package store keeps saved clusters, users, the audit log and consumer lag in
// SQLite. Cluster passwords, private keys and the webhook are encrypted before they are written, and users'
// passwords and session tokens are only kept as hashes.
package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"

	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
)

var (
	ErrNotFound  = errors.New("cluster not found")
	ErrNameTaken = errors.New("cluster name is taken")
)

// migrations run in order, once each. Only ever add to the end.
var migrations = []string{
	`CREATE TABLE clusters (
		id         TEXT PRIMARY KEY,
		name       TEXT NOT NULL UNIQUE COLLATE NOCASE,
		settings   TEXT NOT NULL,
		secrets    BLOB NOT NULL,
		created_at INTEGER NOT NULL,
		updated_at INTEGER NOT NULL
	) STRICT`,
	`CREATE TABLE users (
		id         TEXT PRIMARY KEY,
		name       TEXT NOT NULL UNIQUE COLLATE NOCASE,
		role       TEXT NOT NULL,
		password   TEXT NOT NULL,
		created_at INTEGER NOT NULL
	) STRICT;
	CREATE TABLE sessions (
		token      BLOB PRIMARY KEY,
		user_id    TEXT NOT NULL REFERENCES users (id) ON DELETE CASCADE,
		created_at INTEGER NOT NULL,
		used_at    INTEGER NOT NULL
	) STRICT;
	CREATE INDEX sessions_user ON sessions (user_id);
	CREATE TABLE audit (
		id           INTEGER PRIMARY KEY AUTOINCREMENT,
		at           INTEGER NOT NULL,
		user         TEXT NOT NULL,
		action       TEXT NOT NULL,
		cluster_id   TEXT NOT NULL,
		cluster_name TEXT NOT NULL,
		target       TEXT NOT NULL,
		details      TEXT NOT NULL,
		error        TEXT NOT NULL
	) STRICT;
	CREATE INDEX audit_at ON audit (at)`,
	// Times in lag are minutes since 1970.
	`CREATE TABLE lag_series (
		id         INTEGER PRIMARY KEY,
		cluster_id TEXT NOT NULL,
		group_name TEXT NOT NULL,
		topic      TEXT NOT NULL,
		UNIQUE (cluster_id, group_name, topic)
	) STRICT;
	CREATE TABLE lag (
		series_id INTEGER NOT NULL REFERENCES lag_series (id) ON DELETE CASCADE,
		step      INTEGER NOT NULL,
		at        INTEGER NOT NULL,
		lag       INTEGER NOT NULL,
		PRIMARY KEY (series_id, step, at)
	) STRICT, WITHOUT ROWID;
	CREATE TABLE alert_rules (
		id         TEXT PRIMARY KEY,
		cluster_id TEXT NOT NULL,
		group_name TEXT NOT NULL,
		lag        INTEGER NOT NULL,
		minutes    INTEGER NOT NULL
	) STRICT;
	CREATE INDEX alert_rules_cluster ON alert_rules (cluster_id);
	CREATE TABLE alerts (
		id         INTEGER PRIMARY KEY AUTOINCREMENT,
		rule_id    TEXT NOT NULL REFERENCES alert_rules (id) ON DELETE CASCADE,
		group_name TEXT NOT NULL,
		max_lag    INTEGER NOT NULL,
		minutes    INTEGER NOT NULL,
		lag        INTEGER NOT NULL,
		peak       INTEGER NOT NULL,
		started_at INTEGER NOT NULL,
		ended_at   INTEGER,
		told       INTEGER NOT NULL DEFAULT 0,
		told_end   INTEGER NOT NULL DEFAULT 0
	) STRICT;
	CREATE INDEX alerts_rule ON alerts (rule_id);
	CREATE UNIQUE INDEX alerts_firing ON alerts (rule_id, group_name) WHERE ended_at IS NULL;
	CREATE TABLE settings (
		name  TEXT PRIMARY KEY,
		value BLOB NOT NULL
	) STRICT`,
	// Clusters from the environment are not in the table clusters.
	`CREATE TABLE cluster_roles (
		user_id    TEXT NOT NULL REFERENCES users (id) ON DELETE CASCADE,
		cluster_id TEXT NOT NULL,
		role       TEXT NOT NULL,
		PRIMARY KEY (user_id, cluster_id)
	) STRICT, WITHOUT ROWID`,
	// Users of single sign-on have an empty password.
	`ALTER TABLE users ADD COLUMN sso TEXT NOT NULL DEFAULT '';
	CREATE UNIQUE INDEX users_sso ON users (sso) WHERE sso != ''`,
}

type Store struct {
	db     *sql.DB
	sealer sealer
}

// settings and secrets are the stored form of a cluster, kept apart from the
// domain type so that renaming a Go field can't break saved data.
type settings struct {
	BootstrapServers []string  `json:"bootstrapServers"`
	ReadOnly         bool      `json:"readOnly"`
	Color            string    `json:"color,omitempty"`
	TLSEnabled       bool      `json:"tlsEnabled"`
	TLSSkipVerify    bool      `json:"tlsSkipVerify"`
	CACert           string    `json:"caCert,omitempty"`
	ClientCert       string    `json:"clientCert,omitempty"`
	SASLMechanism    string    `json:"saslMechanism,omitempty"`
	SASLUsername     string    `json:"saslUsername,omitempty"`
	RegistryURL      string    `json:"registryUrl,omitempty"`
	RegistryUsername string    `json:"registryUsername,omitempty"`
	Connect          []connect `json:"connect,omitempty"`
}

type connect struct {
	Name     string `json:"name"`
	URL      string `json:"url"`
	Username string `json:"username,omitempty"`
}

type secrets struct {
	ClientKey        string `json:"clientKey,omitempty"`
	SASLPassword     string `json:"saslPassword,omitempty"`
	RegistryPassword string `json:"registryPassword,omitempty"`
	// ConnectPasswords are in the order of settings.Connect.
	ConnectPasswords []string `json:"connectPasswords,omitempty"`
}

// Open opens or creates the database in dir. secret may be empty, see loadKey.
func Open(ctx context.Context, dir, secret string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("create data folder: %w", err)
	}
	key, err := loadKey(secret, filepath.Join(dir, "secret.key"))
	if err != nil {
		return nil, fmt.Errorf("load encryption key: %w", err)
	}
	seal, err := newSealer(key)
	if err != nil {
		return nil, err
	}

	dsn := "file:" + (&url.URL{Path: filepath.ToSlash(filepath.Join(dir, "kafscope.db"))}).EscapedPath() +
		"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)&_txlock=immediate"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	s := &Store{db: db, sealer: seal}
	if err := s.migrate(ctx); err != nil {
		return nil, errors.Join(fmt.Errorf("prepare database in %s: %w", dir, err), db.Close())
	}
	// Find a wrong key now, not when someone opens a cluster.
	if _, err := s.List(ctx); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return s, nil
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) migrate(ctx context.Context) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var version int
	if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return err
	}
	if version > len(migrations) {
		return errors.New("it was created by a newer version of Kafscope")
	}
	for _, m := range migrations[version:] {
		if _, err := tx.ExecContext(ctx, m); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version = %d", len(migrations))); err != nil {
		return err
	}
	return tx.Commit()
}

const selectClusters = "SELECT id, name, settings, secrets FROM clusters "

func (s *Store) List(ctx context.Context) ([]cluster.Cluster, error) {
	rows, err := s.db.QueryContext(ctx, selectClusters+"ORDER BY name")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var clusters []cluster.Cluster
	for rows.Next() {
		c, err := s.scan(rows)
		if err != nil {
			return nil, err
		}
		clusters = append(clusters, c)
	}
	return clusters, rows.Err()
}

func (s *Store) Get(ctx context.Context, id string) (cluster.Cluster, error) {
	c, err := s.scan(s.db.QueryRowContext(ctx, selectClusters+"WHERE id = ?", id))
	if errors.Is(err, sql.ErrNoRows) {
		return c, ErrNotFound
	}
	return c, err
}

func (s *Store) scan(row interface{ Scan(...any) error }) (cluster.Cluster, error) {
	var (
		c            cluster.Cluster
		settingsJSON string
		sealed       []byte
		plain        settings
		private      secrets
	)
	if err := row.Scan(&c.ID, &c.Name, &settingsJSON, &sealed); err != nil {
		return c, err
	}
	if err := json.Unmarshal([]byte(settingsJSON), &plain); err != nil {
		return c, fmt.Errorf("read cluster %q: %w", c.Name, err)
	}
	secretsJSON, err := s.sealer.open(sealed, c.ID)
	if err != nil {
		return c, fmt.Errorf("can't decrypt the saved password of cluster %q: KAFSCOPE_SECRET_KEY or secret.key is not the one it was saved with", c.Name)
	}
	if err := json.Unmarshal(secretsJSON, &private); err != nil {
		return c, fmt.Errorf("read secrets of cluster %q: %w", c.Name, err)
	}

	c.BootstrapServers = plain.BootstrapServers
	c.ReadOnly = plain.ReadOnly
	c.Color = cluster.Color(plain.Color)
	c.TLS = cluster.TLS{
		Enabled: plain.TLSEnabled, SkipVerify: plain.TLSSkipVerify,
		CACert: plain.CACert, ClientCert: plain.ClientCert, ClientKey: private.ClientKey,
	}
	c.SASL = cluster.SASL{
		Mechanism: cluster.Mechanism(plain.SASLMechanism), Username: plain.SASLUsername, Password: private.SASLPassword,
	}
	c.SchemaRegistry = cluster.SchemaRegistry{URL: plain.RegistryURL, Username: plain.RegistryUsername, Password: private.RegistryPassword}
	for i, k := range plain.Connect {
		item := cluster.Connect{Name: k.Name, URL: k.URL, Username: k.Username}
		if i < len(private.ConnectPasswords) {
			item.Password = private.ConnectPasswords[i]
		}
		c.Connect = append(c.Connect, item)
	}
	return c, nil
}

func (s *Store) encode(c cluster.Cluster) (string, []byte, error) {
	var (
		connects  []connect
		passwords []string
	)
	for _, k := range c.Connect {
		connects = append(connects, connect{Name: k.Name, URL: k.URL, Username: k.Username})
		passwords = append(passwords, k.Password)
	}
	plain, err := json.Marshal(settings{
		BootstrapServers: c.BootstrapServers, ReadOnly: c.ReadOnly, Color: string(c.Color),
		TLSEnabled: c.TLS.Enabled, TLSSkipVerify: c.TLS.SkipVerify, CACert: c.TLS.CACert, ClientCert: c.TLS.ClientCert,
		SASLMechanism: string(c.SASL.Mechanism), SASLUsername: c.SASL.Username,
		RegistryURL: c.SchemaRegistry.URL, RegistryUsername: c.SchemaRegistry.Username,
		Connect: connects,
	})
	if err != nil {
		return "", nil, err
	}
	private, err := json.Marshal(secrets{ClientKey: c.TLS.ClientKey, SASLPassword: c.SASL.Password, RegistryPassword: c.SchemaRegistry.Password, ConnectPasswords: passwords})
	if err != nil {
		return "", nil, err
	}
	return string(plain), s.sealer.seal(private, c.ID), nil
}

func (s *Store) Create(ctx context.Context, c cluster.Cluster) error {
	plain, sealed, err := s.encode(c)
	if err != nil {
		return err
	}
	now := time.Now().Unix()
	_, err = s.db.ExecContext(ctx,
		"INSERT INTO clusters (id, name, settings, secrets, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
		c.ID, c.Name, plain, sealed, now, now)
	return nameTaken(err)
}

func (s *Store) Update(ctx context.Context, c cluster.Cluster) error {
	plain, sealed, err := s.encode(c)
	if err != nil {
		return err
	}
	res, err := s.db.ExecContext(ctx,
		"UPDATE clusters SET name = ?, settings = ?, secrets = ?, updated_at = ? WHERE id = ?",
		c.Name, plain, sealed, time.Now().Unix(), c.ID)
	return oneRow(res, nameTaken(err))
}

func (s *Store) Delete(ctx context.Context, id string) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, "DELETE FROM cluster_roles WHERE cluster_id = ?", id); err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, "DELETE FROM clusters WHERE id = ?", id)
		return oneRow(res, err)
	})
}

func oneRow(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n > 0 {
		return err
	}
	return ErrNotFound
}

func nameTaken(err error) error {
	if se, ok := errors.AsType[*sqlite.Error](err); ok && se.Code() == sqlite3.SQLITE_CONSTRAINT_UNIQUE {
		return ErrNameTaken
	}
	return err
}
