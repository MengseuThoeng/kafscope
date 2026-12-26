package service

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"math"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/MengseuThoeng/kafscope/backend/internal/account"
	"github.com/MengseuThoeng/kafscope/backend/internal/sso"
	"github.com/MengseuThoeng/kafscope/backend/internal/store"
)

const (
	// SessionLife is how long a session lasts at most, sessionIdle how long
	// without being used.
	SessionLife = 30 * 24 * time.Hour
	sessionIdle = 7 * 24 * time.Hour
	// ssoLife is short, because only a new sign-in asks the provider whether
	// the person still has their account and groups. It is one click for them.
	ssoLife = 12 * time.Hour

	minPassword = 12
	maxPassword = 200
)

type userStore interface {
	HasUsers(context.Context) (bool, error)
	HasPasswords(context.Context) (bool, error)
	UserBySSO(ctx context.Context, key string) (account.User, error)
	UpdateSSOUser(ctx context.Context, u account.User) error
	CreateFirstUser(ctx context.Context, u account.User, passwordHash string) error
	CreateUser(ctx context.Context, u account.User, passwordHash string) error
	Users(context.Context) ([]account.User, error)
	User(ctx context.Context, id string) (account.User, error)
	UserByName(ctx context.Context, name string) (account.User, string, error)
	SetAccess(ctx context.Context, u account.User) error
	SetPassword(ctx context.Context, id, passwordHash string, keep []byte) error
	DeleteUser(ctx context.Context, id string) error
	CreateSession(ctx context.Context, token []byte, userID, passwordHash string, now time.Time) error
	Session(ctx context.Context, token []byte, now, created, createdSSO, used time.Time) (account.User, error)
	DeleteSession(ctx context.Context, token []byte) error
	DeleteOldSessions(ctx context.Context, created, used time.Time) error
}

// Auth manages users and their sessions. Login is off until the first user
// exists, and everyone is an admin until then.
type Auth struct {
	store userStore
	audit *Audit
	// Clusters finds those that a role is for. It may be nil in tests.
	Clusters *Clusters
	// SSO is nil if single sign-on is not set up. With it, login is always on.
	SSO   *sso.Provider
	tries throttle
	// noUser is checked for names that don't exist, so that the time an answer
	// takes does not tell them apart.
	noUser string
	now    func() time.Time
}

func NewAuth(ctx context.Context, store userStore, audit *Audit) (*Auth, error) {
	noUser, err := hashPassword(ctx, rand.Text())
	return &Auth{store: store, audit: audit, tries: throttle{seen: map[string]*attempts{}}, noUser: noUser, now: time.Now}, err
}

// Required reports whether people have to sign in.
func (s *Auth) Required(ctx context.Context) (bool, error) {
	if s.SSO != nil {
		return true, nil
	}
	return s.store.HasUsers(ctx)
}

// Passwords reports whether anyone can sign in with a password.
func (s *Auth) Passwords(ctx context.Context) (bool, error) { return s.store.HasPasswords(ctx) }

var errSignedOut = &Error{Code: CodeSignedOut, Message: "Sign in to continue."}

func hashToken(token string) []byte {
	h := sha256.Sum256([]byte(token))
	return h[:]
}

// Authenticate returns who may act with this session token. While login is off
// that is a nameless admin.
func (s *Auth) Authenticate(ctx context.Context, token string) (account.User, error) {
	required, err := s.Required(ctx)
	if err != nil {
		return account.User{}, err
	}
	if !required {
		return account.User{Role: account.Admin}, nil
	}
	if token == "" {
		return account.User{}, errSignedOut
	}
	now := s.now()
	u, err := s.store.Session(ctx, hashToken(token), now, now.Add(-SessionLife), now.Add(-ssoLife), now.Add(-sessionIdle))
	if errors.Is(err, store.ErrNoSession) {
		return u, errSignedOut
	}
	return u, err
}

func (s *Auth) newSession(ctx context.Context, userID, passwordHash string) (string, error) {
	now := s.now()
	if err := s.store.DeleteOldSessions(ctx, now.Add(-SessionLife), now.Add(-sessionIdle)); err != nil {
		return "", err
	}
	token := rand.Text() + rand.Text()
	return token, s.store.CreateSession(ctx, hashToken(token), userID, passwordHash, now)
}

// SetUp turns login on by creating the first user, an admin.
func (s *Auth) SetUp(ctx context.Context, name, password string) (string, account.User, error) {
	if s.SSO != nil {
		// Without users, anyone could make themselves an admin here.
		return "", account.User{}, errLoginOn
	}
	u := account.User{ID: newID(), Name: strings.TrimSpace(name), Role: account.Admin}
	hash, err := checkNew(ctx, u.Name, password)
	if err != nil {
		return "", u, err
	}
	err = s.store.CreateFirstUser(ctx, u, hash)
	if errors.Is(err, store.ErrNotFirst) {
		return "", u, errLoginOn
	}
	if err != nil {
		return "", u, err
	}
	s.audit.record(ctx, account.Event{User: u.Name, Action: "login.on", Target: u.Name}, nil)
	token, err := s.newSession(ctx, u.ID, hash)
	return token, u, err
}

var errLoginOn = &Error{Code: CodeLoginOn, Message: "Login is already set up. Sign in instead."}

// SignIn returns a new session token. remote is the address of the client.
func (s *Auth) SignIn(ctx context.Context, name, password, remote string) (string, account.User, error) {
	name = strings.TrimSpace(name)
	key := strings.ToLower(name) + "\n" + remote
	if len(name) > 4*maxName || len(password) > 4*maxPassword {
		return "", account.User{}, errWrongLogin
	}
	if err := s.throttled(key); err != nil {
		return "", account.User{}, err
	}
	u, hash, err := s.store.UserByName(ctx, name)
	// Users of single sign-on have no password.
	known := err == nil && hash != ""
	if errors.Is(err, store.ErrUserNotFound) || err == nil && !known {
		hash = s.noUser
	} else if err != nil {
		return "", u, err
	}
	ok, err := checkPassword(ctx, password, hash)
	if err != nil {
		return "", u, err
	}
	var token string
	if known && ok {
		token, err = s.newSession(ctx, u.ID, hash)
	}
	if !known || !ok || errors.Is(err, store.ErrUserNotFound) {
		// A name that does not exist may be a password in the wrong field, so
		// it is not recorded.
		if known {
			s.audit.record(ctx, account.Event{User: u.Name, Action: "session.start", Target: u.Name}, errWrongLogin)
		}
		return "", account.User{}, errWrongLogin
	}
	if err != nil {
		return "", u, err
	}
	s.tries.clear(key)
	s.audit.record(ctx, account.Event{User: u.Name, Action: "session.start", Target: u.Name}, nil)
	return token, u, nil
}

var errWrongLogin = &Error{Code: CodeSignIn, Message: "The username or password is wrong."}

func (s *Auth) throttled(key string) error {
	wait := s.tries.try(key, s.now())
	if wait == 0 {
		return nil
	}
	text := fmt.Sprintf("%d seconds", int(math.Ceil(wait.Seconds())))
	if wait > time.Minute {
		text = fmt.Sprintf("%d minutes", int(math.Ceil(wait.Minutes())))
	}
	return &Error{Code: CodeTooManySignIns, Message: "Too many wrong passwords. Try again in " + text + "."}
}

func (s *Auth) SignOut(ctx context.Context, token string) error {
	return s.store.DeleteSession(ctx, hashToken(token))
}

// ChangePassword is for the user of this session. It ends their other ones.
func (s *Auth) ChangePassword(ctx context.Context, token, current, password string) error {
	me := actor(ctx)
	if me.ID == "" {
		return &Error{Code: CodeInvalid, Message: "Login is off, so there is no password to change."}
	}
	if me.SSO != "" {
		return errSSOPassword
	}
	key := me.ID + "\npassword"
	if err := s.throttled(key); err != nil {
		return err
	}
	_, hash, err := s.store.UserByName(ctx, me.Name)
	if err != nil {
		return userError(err)
	}
	ok := false
	if len(current) <= 4*maxPassword {
		if ok, err = checkPassword(ctx, current, hash); err != nil {
			return err
		}
	}
	if !ok {
		return &Error{Code: CodeInvalid, Field: "current", Message: "This is not your current password."}
	}
	s.tries.clear(key)
	return s.setPassword(ctx, me, password, hashToken(token))
}

var errSSOPassword = &Error{Code: CodeInvalid, Field: "password", Message: "This account uses single sign-on and has no password in Kafscope."}

func (s *Auth) setPassword(ctx context.Context, u account.User, password string, keep []byte) error {
	hash, err := checkNew(ctx, u.Name, password)
	if err != nil {
		return err
	}
	if err := s.store.SetPassword(ctx, u.ID, hash, keep); err != nil {
		return userError(err)
	}
	s.audit.record(ctx, account.Event{Action: "user.password", Target: u.Name}, nil)
	return nil
}

// ResetPassword is for the command line, if nobody can sign in anymore. It
// returns a new password.
func (s *Auth) ResetPassword(ctx context.Context, name string) (string, error) {
	u, _, err := s.store.UserByName(ctx, name)
	if err != nil {
		return "", userError(err)
	}
	password := rand.Text()
	return password, s.setPassword(WithActor(ctx, account.User{Name: "Command line"}), u, password, nil)
}

func (s *Auth) Users(ctx context.Context) ([]account.User, error) { return s.store.Users(ctx) }

// CreateUser adds a user. clusters has their roles on single clusters, by ID.
func (s *Auth) CreateUser(ctx context.Context, name string, role account.Role, clusters map[string]account.Role, password string) (account.User, error) {
	u := account.User{ID: newID(), Name: strings.TrimSpace(name)}
	// The first one has to be an admin with a session, or nobody could sign in.
	if required, err := s.Required(ctx); err != nil || !required {
		return u, cmpErr(err, &Error{Code: CodeInvalid, Message: "Set up login with an admin account first."})
	}
	names, err := s.setAccess(ctx, &u, &role, clusters)
	if err != nil {
		return u, err
	}
	hash, err := checkNew(ctx, u.Name, password)
	if err != nil {
		return u, err
	}
	if err := s.store.CreateUser(ctx, u, hash); err != nil {
		return u, userError(err)
	}
	s.audit.record(ctx, account.Event{Action: "user.create", Target: u.Name, Details: describeAccess(account.User{}, u, names)}, nil)
	return u, nil
}

const maxClusterRoles = 1000

// setAccess changes the roles of u to those that are not nil, and returns the
// names of the clusters.
func (s *Auth) setAccess(ctx context.Context, u *account.User, role *account.Role, clusters map[string]account.Role) (map[string]string, error) {
	names := map[string]string{}
	if s.Clusters != nil {
		list, err := s.Clusters.List(ctx)
		if err != nil {
			return nil, err
		}
		for _, c := range list {
			names[c.ID] = c.Name
		}
	}
	if role != nil {
		if !role.Valid() {
			return nil, &Error{Code: CodeInvalid, Field: "role", Message: "Choose viewer, editor, admin or none."}
		}
		u.Role = *role
	}
	if clusters != nil {
		if len(clusters) > maxClusterRoles {
			return nil, &Error{Code: CodeInvalid, Field: "clusters", Message: fmt.Sprintf("Set a role for at most %d clusters.", maxClusterRoles)}
		}
		for id, r := range clusters {
			if !r.Valid() || r == account.Admin {
				return nil, &Error{Code: CodeInvalid, Field: "clusters", Message: "Choose viewer, editor or none for a cluster. Admins always manage all of them."}
			}
			// One that is gone for now, such as from the environment, keeps its role.
			if _, before := u.Clusters[id]; !before && s.Clusters != nil && names[id] == "" {
				return nil, &Error{Code: CodeInvalid, Field: "clusters", Message: "One of the clusters does not exist anymore. Reload the page and try again."}
			}
		}
		u.Clusters = maps.Clone(clusters)
	}
	if u.Role == account.Admin {
		u.Clusters = nil
	}
	return names, nil
}

// describeAccess says for the audit log what changed.
func describeAccess(before, after account.User, names map[string]string) string {
	var out []string
	if before.Role == "" {
		out = append(out, "Role "+string(after.Role))
	} else if before.Role != after.Role {
		out = append(out, fmt.Sprintf("From %s to %s", before.Role, after.Role))
	}
	ids := map[string]bool{}
	for id := range before.Clusters {
		ids[id] = true
	}
	for id := range after.Clusters {
		ids[id] = true
	}
	var clusters []string
	for id := range ids {
		if before.Clusters[id] == after.Clusters[id] {
			continue
		}
		role := string(after.Clusters[id])
		if role == "" {
			role = "same as the others"
		}
		clusters = append(clusters, cmp.Or(names[id], id)+": "+role)
	}
	slices.Sort(clusters)
	return strings.Join(append(out, clusters...), "; ")
}

// UpdateUser changes what is not nil. A new password ends all their sessions.
func (s *Auth) UpdateUser(ctx context.Context, id string, role *account.Role, clusters map[string]account.Role, password *string) (account.User, error) {
	before, err := s.store.User(ctx, id)
	if err != nil {
		return before, userError(err)
	}
	if before.SSO != "" && password != nil {
		return before, errSSOPassword
	}
	if before.SSO != "" && role != nil && *role != before.Role && s.SSO != nil && s.SSO.GroupRoles() {
		return before, &Error{Code: CodeInvalid, Field: "role", Message: "This role comes from their groups in " + s.SSO.Name + ". Change it there, or set a role on single clusters here."}
	}
	u := before
	names, err := s.setAccess(ctx, &u, role, clusters)
	if err != nil {
		return before, err
	}
	if password != nil {
		if err := s.setPassword(ctx, u, *password, nil); err != nil {
			return before, err
		}
	}
	if !u.SameAccess(before) {
		if err := s.store.SetAccess(ctx, u); err != nil {
			return before, userError(err)
		}
		s.audit.record(ctx, account.Event{Action: "user.role", Target: u.Name, Details: describeAccess(before, u, names)}, nil)
	}
	return u, nil
}

func (s *Auth) DeleteUser(ctx context.Context, id string) error {
	u, err := s.store.User(ctx, id)
	if err != nil {
		return userError(err)
	}
	if u.ID == actor(ctx).ID {
		return &Error{Code: CodeInvalid, Message: "You can't remove your own account. Ask another admin."}
	}
	if err := s.store.DeleteUser(ctx, id); err != nil {
		return userError(err)
	}
	s.audit.record(ctx, account.Event{Action: "user.delete", Target: u.Name}, nil)
	return nil
}

const maxName = 60

var validName = regexp.MustCompile(`^[\p{L}\p{M}\p{N}._@+ -]+$`)

// checkNew checks a name and a new password, and returns its hash.
func checkNew(ctx context.Context, name, password string) (string, error) {
	switch n := utf8.RuneCountInString(password); {
	case name == "":
		return "", &Error{Code: CodeInvalid, Field: "username", Message: "Enter a username."}
	case utf8.RuneCountInString(name) > maxName || !validName.MatchString(name):
		return "", &Error{Code: CodeInvalid, Field: "username", Message: "Use up to 60 letters, digits, spaces and . _ @ + -"}
	case n < minPassword:
		return "", &Error{Code: CodeInvalid, Field: "password", Message: fmt.Sprintf("Use at least %d characters.", minPassword)}
	case n > maxPassword:
		return "", &Error{Code: CodeInvalid, Field: "password", Message: fmt.Sprintf("Use at most %d characters.", maxPassword)}
	case strings.EqualFold(name, password):
		return "", &Error{Code: CodeInvalid, Field: "password", Message: "Use a password that is not the username."}
	}
	return hashPassword(ctx, password)
}

func newID() string { return strings.ToLower(rand.Text()[:12]) }

func cmpErr(err, other error) error {
	if err != nil {
		return err
	}
	return other
}

func userError(err error) error {
	switch {
	case errors.Is(err, store.ErrUserNotFound):
		return &Error{Code: CodeUserNotFound, Message: "This user does not exist. They may have been removed."}
	case errors.Is(err, store.ErrLastAdmin):
		return &Error{Code: CodeLastAdmin, Message: "This is the only admin. Make someone else an admin first."}
	case errors.Is(err, store.ErrNameTaken):
		return &Error{Code: CodeNameTaken, Field: "username", Message: "Another user already has this name."}
	}
	return err
}
