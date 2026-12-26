package service

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/MengseuThoeng/kafscope/backend/internal/account"
	"github.com/MengseuThoeng/kafscope/backend/internal/sso"
	"github.com/MengseuThoeng/kafscope/backend/internal/store"
)

// FinishSSO signs in whoever comes back from the provider.
func (s *Auth) FinishSSO(ctx context.Context, pending sso.Pending, answer url.Values) (string, account.User, error) {
	id, err := s.SSO.Finish(ctx, pending, answer)
	if err != nil {
		return "", account.User{}, err
	}
	u, err := s.ssoUser(ctx, id)
	if err != nil {
		return "", u, err
	}
	// Empty, unless the command line gave them a password.
	_, hash, err := s.store.UserByName(ctx, u.Name)
	if err != nil {
		return "", u, err
	}
	token, err := s.newSession(ctx, u.ID, hash)
	if err != nil {
		return "", u, err
	}
	s.audit.record(ctx, account.Event{User: u.Name, Action: "session.start", Target: u.Name, Details: "Single sign-on"}, nil)
	return token, u, nil
}

// ssoUser finds or creates the account of id. It never takes over one that only
// has the same name.
func (s *Auth) ssoUser(ctx context.Context, id sso.Identity) (account.User, error) {
	for i := 1; i <= 50; i++ {
		before, err := s.store.UserBySSO(ctx, id.Key)
		if err == nil {
			return s.updateSSOUser(ctx, before, id)
		}
		if !errors.Is(err, store.ErrUserNotFound) {
			return before, err
		}
		u := account.User{ID: newID(), Name: id.Name, Role: id.Role, SSO: id.Key}
		if i > 1 {
			u.Name = fmt.Sprintf("%s (%d)", id.Name, i)
		}
		err = s.store.CreateUser(ctx, u, "")
		if errors.Is(err, store.ErrNameTaken) {
			continue
		}
		if err == nil {
			s.audit.record(ctx, account.Event{User: u.Name, Action: "user.create", Target: u.Name, Details: "Role " + string(u.Role) + "; first single sign-on"}, nil)
		}
		return u, err
	}
	return account.User{}, fmt.Errorf("too many users are named %q", id.Name)
}

func (s *Auth) updateSSOUser(ctx context.Context, before account.User, id sso.Identity) (account.User, error) {
	u := before
	if s.SSO.GroupRoles() {
		u.Role = id.Role
		if u.Role == account.Admin {
			u.Clusters = nil
		}
	}
	if u.Name != id.Name && !strings.HasPrefix(u.Name, id.Name+" (") {
		u.Name = id.Name
	}
	if u.Name == before.Name && u.SameAccess(before) {
		return u, nil
	}
	err := s.store.UpdateSSOUser(ctx, u)
	if errors.Is(err, store.ErrNameTaken) {
		u.Name = before.Name
		err = s.store.UpdateSSOUser(ctx, u)
	}
	if err == nil && !u.SameAccess(before) {
		s.audit.record(ctx, account.Event{User: u.Name, Action: "user.role", Target: u.Name, Details: describeAccess(before, u, nil) + "; by their groups"}, nil)
	}
	return u, err
}

// CheckSSO makes sure that someone can become an admin.
func (s *Auth) CheckSSO(ctx context.Context) error {
	if len(s.SSO.Groups[account.Admin]) > 0 {
		return nil
	}
	users, err := s.store.Users(ctx)
	if err != nil {
		return err
	}
	for _, u := range users {
		if u.Role == account.Admin {
			return nil
		}
	}
	return errors.New("nobody could become an admin with single sign-on: set KAFSCOPE_OIDC_ADMIN_GROUPS, or KAFSCOPE_ADMIN_USERNAME and KAFSCOPE_ADMIN_PASSWORD for an account with a password")
}
