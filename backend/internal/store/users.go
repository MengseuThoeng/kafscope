package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/MengseuThoeng/kafscope/backend/internal/account"
)

var (
	ErrUserNotFound = errors.New("user not found")
	ErrLastAdmin    = errors.New("the last admin has to stay")
	ErrNotFirst     = errors.New("there are users already")
	ErrNoSession    = errors.New("no such session")
)

func (s *Store) HasUsers(ctx context.Context) (bool, error) {
	var has bool
	err := s.db.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM users)").Scan(&has)
	return has, err
}

// HasPasswords reports whether anyone can sign in with a password.
func (s *Store) HasPasswords(ctx context.Context) (bool, error) {
	var has bool
	err := s.db.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM users WHERE password != '')").Scan(&has)
	return has, err
}

// CreateFirstUser returns ErrNotFirst if there already is one.
func (s *Store) CreateFirstUser(ctx context.Context, u account.User, passwordHash string) error {
	res, err := s.db.ExecContext(ctx,
		"INSERT INTO users (id, name, role, password, created_at) SELECT ?, ?, ?, ?, ? WHERE NOT EXISTS (SELECT 1 FROM users)",
		u.ID, u.Name, u.Role, passwordHash, time.Now().Unix())
	return changedOne(res, err, ErrNotFirst)
}

func (s *Store) CreateUser(ctx context.Context, u account.User, passwordHash string) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "INSERT INTO users (id, name, role, password, sso, created_at) VALUES (?, ?, ?, ?, ?, ?)",
			u.ID, u.Name, u.Role, passwordHash, u.SSO, time.Now().Unix())
		if err != nil {
			return nameTaken(err)
		}
		return setClusterRoles(ctx, tx, u)
	})
}

// userColumns are what scanUser reads.
const userColumns = `users.id, users.name, users.role, users.sso,
	(SELECT json_group_object(cluster_id, cluster_roles.role) FROM cluster_roles WHERE cluster_roles.user_id = users.id)`

func scanUser(row interface{ Scan(...any) error }, u *account.User, more ...any) error {
	var clusters string
	if err := row.Scan(append([]any{&u.ID, &u.Name, &u.Role, &u.SSO, &clusters}, more...)...); err != nil {
		return err
	}
	return json.Unmarshal([]byte(clusters), &u.Clusters)
}

func setClusterRoles(ctx context.Context, tx *sql.Tx, u account.User) error {
	if _, err := tx.ExecContext(ctx, "DELETE FROM cluster_roles WHERE user_id = ?", u.ID); err != nil {
		return err
	}
	for id, role := range u.Clusters {
		if _, err := tx.ExecContext(ctx, "INSERT INTO cluster_roles (user_id, cluster_id, role) VALUES (?, ?, ?)", u.ID, id, role); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) Users(ctx context.Context) ([]account.User, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+userColumns+`, (SELECT MAX(used_at) FROM sessions WHERE user_id = users.id)
		FROM users ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []account.User
	for rows.Next() {
		var (
			u    account.User
			seen sql.NullInt64
		)
		if err := scanUser(rows, &u, &seen); err != nil {
			return nil, err
		}
		if seen.Valid {
			u.LastSeen = time.Unix(seen.Int64, 0)
		}
		out = append(out, u)
	}
	return out, rows.Err()
}

func (s *Store) User(ctx context.Context, id string) (account.User, error) {
	u, _, err := s.user(ctx, "id = ?", id)
	return u, err
}

// UserByName also returns the password hash.
func (s *Store) UserByName(ctx context.Context, name string) (account.User, string, error) {
	return s.user(ctx, "name = ?", name)
}

// UserBySSO finds someone who signs in with single sign-on.
func (s *Store) UserBySSO(ctx context.Context, key string) (account.User, error) {
	if key == "" {
		return account.User{}, ErrUserNotFound
	}
	u, _, err := s.user(ctx, "sso = ?", key)
	return u, err
}

// UpdateSSOUser saves the name and access that the provider decided about. It
// may leave no admin, because someone who lost the role must not keep it.
func (s *Store) UpdateSSOUser(ctx context.Context, u account.User) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, "UPDATE users SET name = ?, role = ? WHERE id = ? AND sso != ''", u.Name, u.Role, u.ID)
		if err != nil {
			return nameTaken(err)
		}
		if err := changedOne(res, nil, ErrUserNotFound); err != nil {
			return err
		}
		return setClusterRoles(ctx, tx, u)
	})
}

func (s *Store) user(ctx context.Context, where, arg string) (u account.User, passwordHash string, err error) {
	err = scanUser(s.db.QueryRowContext(ctx, "SELECT "+userColumns+", password FROM users WHERE "+where, arg), &u, &passwordHash)
	if errors.Is(err, sql.ErrNoRows) {
		err = ErrUserNotFound
	}
	return u, passwordHash, err
}

// SetAccess saves the role of u and those on single clusters. It keeps at least
// one admin.
func (s *Store) SetAccess(ctx context.Context, u account.User) error {
	return s.keepAdmin(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, "UPDATE users SET role = ? WHERE id = ?", u.Role, u.ID)
		if err := changedOne(res, err, ErrUserNotFound); err != nil {
			return err
		}
		return setClusterRoles(ctx, tx, u)
	})
}

// DeleteUser also ends the sessions of the user. It keeps at least one admin.
func (s *Store) DeleteUser(ctx context.Context, id string) error {
	return s.keepAdmin(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, "DELETE FROM users WHERE id = ?", id)
		return changedOne(res, err, ErrUserNotFound)
	})
}

func (s *Store) keepAdmin(ctx context.Context, change func(*sql.Tx) error) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		if err := change(tx); err != nil {
			return err
		}
		var admins int
		if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM users WHERE role = ?", account.Admin).Scan(&admins); err != nil {
			return err
		}
		if admins == 0 {
			return ErrLastAdmin
		}
		return nil
	})
}

// SetPassword ends all sessions of the user except keep, which may be nil.
func (s *Store) SetPassword(ctx context.Context, id, passwordHash string, keep []byte) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	res, err := tx.ExecContext(ctx, "UPDATE users SET password = ? WHERE id = ?", passwordHash, id)
	if err := changedOne(res, err, ErrUserNotFound); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM sessions WHERE user_id = ? AND token IS NOT ?", id, keep); err != nil {
		return err
	}
	return tx.Commit()
}

// CreateSession stores the hash of a session token. It fails if the password
// changed since passwordHash was read.
func (s *Store) CreateSession(ctx context.Context, token []byte, userID, passwordHash string, now time.Time) error {
	res, err := s.db.ExecContext(ctx, `INSERT INTO sessions (token, user_id, created_at, used_at)
		SELECT ?, id, ?, ? FROM users WHERE id = ? AND password = ?`, token, now.Unix(), now.Unix(), userID, passwordHash)
	return changedOne(res, err, ErrUserNotFound)
}

// Session finds the user of a session and marks it as used. It must have been
// created and used after the given times, with one of its own for single sign-on.
func (s *Store) Session(ctx context.Context, token []byte, now, created, createdSSO, used time.Time) (account.User, error) {
	var (
		u    account.User
		seen int64
	)
	err := scanUser(s.db.QueryRowContext(ctx, `SELECT `+userColumns+`, used_at FROM sessions JOIN users ON users.id = sessions.user_id
		WHERE token = ? AND sessions.created_at > iif(users.sso = '', ?, ?) AND used_at > ?`, token, created.Unix(), createdSSO.Unix(), used.Unix()), &u, &seen)
	if errors.Is(err, sql.ErrNoRows) {
		return u, ErrNoSession
	}
	if err == nil && now.Unix()-seen > 60 {
		_, err = s.db.ExecContext(ctx, "UPDATE sessions SET used_at = ? WHERE token = ?", now.Unix(), token)
	}
	return u, err
}

func (s *Store) DeleteSession(ctx context.Context, token []byte) error {
	_, err := s.db.ExecContext(ctx, "DELETE FROM sessions WHERE token = ?", token)
	return err
}

// DeleteOldSessions removes those that Session would refuse.
func (s *Store) DeleteOldSessions(ctx context.Context, created, used time.Time) error {
	_, err := s.db.ExecContext(ctx, "DELETE FROM sessions WHERE created_at <= ? OR used_at <= ?", created.Unix(), used.Unix())
	return err
}

func changedOne(res sql.Result, err, none error) error {
	if err = oneRow(res, err); errors.Is(err, ErrNotFound) {
		return none
	}
	return err
}
