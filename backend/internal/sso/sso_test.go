package sso_test

import (
	"errors"
	"net/url"
	"testing"

	"github.com/MengseuThoeng/kafscope/backend/internal/account"
	"github.com/MengseuThoeng/kafscope/backend/internal/sso"
	"github.com/MengseuThoeng/kafscope/backend/internal/sso/ssotest"
)

func signIn(t *testing.T, p *ssotest.Provider, c sso.Config) (sso.Identity, error) {
	t.Helper()
	c.Issuer, c.ClientID, c.URL = p.URL, "kafscope", "http://localhost:8080"
	c.Normalize()
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	s := sso.New(c)
	address, pending, err := s.Start(t.Context(), "/")
	if err != nil {
		t.Fatal(err)
	}
	return s.Finish(t.Context(), sso.DecodePending(pending.Encode()), p.Allow(t, address))
}

func TestRolesFromGroups(t *testing.T) {
	groups := map[account.Role][]string{account.Admin: {"platform"}, account.Editor: {"/devs", "ops"}, account.Viewer: {"staff"}}
	for name, tc := range map[string]struct {
		claims map[string]any
		config sso.Config
		want   account.Role
	}{
		"highest":      {map[string]any{"groups": []string{"staff", "platform", "ops"}}, sso.Config{Groups: groups}, account.Admin},
		"slash":        {map[string]any{"groups": []string{"devs"}}, sso.Config{Groups: groups}, account.Editor},
		"other slash":  {map[string]any{"groups": []string{"/staff"}}, sso.Config{Groups: groups}, account.Viewer},
		"nested name":  {map[string]any{"groups": []string{"/x/platform", "Platform"}}, sso.Config{Groups: groups}, account.NoAccess},
		"one as text":  {map[string]any{"groups": "ops"}, sso.Config{Groups: groups}, account.Editor},
		"path":         {map[string]any{"realm_access": map[string]any{"roles": []string{"ops"}}}, sso.Config{Groups: groups, GroupsClaim: "realm_access.roles"}, account.Editor},
		"claim as url": {map[string]any{"https://x.y/roles": []string{"ops"}}, sso.Config{Groups: groups, GroupsClaim: "https://x.y/roles"}, account.Editor},
		"default":      {map[string]any{"groups": []string{"none"}}, sso.Config{Groups: groups, DefaultRole: account.Viewer}, account.Viewer},
		"above":        {map[string]any{"groups": []string{"staff"}}, sso.Config{Groups: groups, DefaultRole: account.Editor}, account.Editor},
		"missing":      {nil, sso.Config{Groups: groups}, account.NoAccess},
		"no mapping":   {map[string]any{"groups": []string{"platform"}}, sso.Config{}, account.NoAccess},
	} {
		t.Run(name, func(t *testing.T) {
			p := ssotest.Start(t)
			p.Claims = map[string]any{"sub": "1", "email": "ann@example.com"}
			for k, v := range tc.claims {
				p.Claims[k] = v
			}
			id, err := signIn(t, p, tc.config)
			if err != nil || id.Role != tc.want || id.Name != "ann@example.com" || id.Key != p.URL+"\n1" {
				t.Errorf("got %+v, %v", id, err)
			}
		})
	}
}

func TestUserInfoAndDomains(t *testing.T) {
	p := ssotest.Start(t)
	c := sso.Config{Domains: []string{"example.com"}, Groups: map[account.Role][]string{account.Editor: {"ops"}}}
	p.Claims = map[string]any{"sub": "1"}
	p.UserInfo = map[string]any{"email": "ann@EXAMPLE.com", "email_verified": true, "groups": []string{"ops"}}
	if id, err := signIn(t, p, c); err != nil || id.Role != account.Editor {
		t.Errorf("got %+v, %v", id, err)
	}
	// The user info of someone else does not count.
	p.UserInfo["sub"] = "2"
	if _, err := signIn(t, p, c); !errors.Is(err, sso.ErrDomain) {
		t.Errorf("got %v", err)
	}
	p.UserInfo = map[string]any{"email_verified": true}
	for _, claims := range []map[string]any{
		{"email": "ann@example.com"},
		{"email": "ann@example.com", "email_verified": false},
		{"email": "ann@example.com.evil.io", "email_verified": true},
		{"email": "ann@example.com@evil.io", "email_verified": true},
		{"email": "example.com", "email_verified": true},
	} {
		claims["sub"] = "1"
		p.Claims = claims
		if _, err := signIn(t, p, c); !errors.Is(err, sso.ErrDomain) {
			t.Errorf("%v: got %v", claims, err)
		}
	}
}

func TestRefusesForgedAnswers(t *testing.T) {
	p := ssotest.Start(t)
	p.Claims = map[string]any{"sub": "1"}
	c := sso.Config{Issuer: p.URL, ClientID: "kafscope", URL: "http://localhost:8080"}
	c.Normalize()
	s := sso.New(c)
	start := func() (string, sso.Pending) {
		t.Helper()
		address, pending, err := s.Start(t.Context(), "/")
		if err != nil {
			t.Fatal(err)
		}
		return address, pending
	}
	address, mine := start()
	other, _ := start()
	for name, tc := range map[string]struct {
		pending sso.Pending
		answer  url.Values
	}{
		"no cookie":          {sso.Pending{}, p.Allow(t, address)},
		"no state at all":    {sso.Pending{}, url.Values{"code": {"x"}}},
		"another's sign-in":  {mine, p.Allow(t, other)},
		"state, not started": {sso.DecodePending("nonsense"), url.Values{"state": {""}, "code": {"x"}}},
	} {
		if _, err := s.Finish(t.Context(), tc.pending, tc.answer); !errors.Is(err, sso.ErrExpired) {
			t.Errorf("%s: got %v", name, err)
		}
	}
	// A code of another sign-in, put into this one.
	swapped := p.Allow(t, other)
	swapped.Set("state", mine.State)
	if id, err := s.Finish(t.Context(), mine, swapped); err == nil {
		t.Errorf("got %+v", id)
	}
	for name, claim := range map[string]map[string]any{
		"nonce": {"nonce": "x"}, "audience": {"aud": "other"}, "issuer": {"iss": "https://evil.io"}, "expired": {"exp": 1}, "subject": {"sub": ""},
	} {
		p.Claims = map[string]any{"sub": "1"}
		for k, v := range claim {
			p.Claims[k] = v
		}
		address, pending := start()
		if id, err := s.Finish(t.Context(), pending, p.Allow(t, address)); err == nil {
			t.Errorf("%s: got %+v", name, id)
		}
	}
	if _, err := s.Finish(t.Context(), mine, url.Values{"state": {mine.State}, "error": {"access_denied"}}); !errors.Is(err, sso.ErrCancelled) {
		t.Errorf("got %v", err)
	}
}

func TestLocalPath(t *testing.T) {
	for in, want := range map[string]string{
		"/c/x/topics?search=a": "/c/x/topics?search=a", "": "/", "//evil.io": "/", "https://evil.io": "/", "/\\evil.io": "/",
		"/\t/evil.io": "/", "evil": "/", "/api/v1/session/sso": "/", "/%61pi/v1/session/sso": "/", "javascript:alert(1)": "/",
	} {
		if got := sso.LocalPath(in); got != want {
			t.Errorf("%q: got %q", in, got)
		}
	}
}

func TestValidate(t *testing.T) {
	good := sso.Config{Issuer: "https://id.example.com", ClientID: "k", URL: "https://kafscope.example.com/"}
	for name, change := range map[string]func(*sso.Config){
		"issuer": func(c *sso.Config) { c.Issuer = "id.example.com" }, "client": func(c *sso.Config) { c.ClientID = "" },
		"url": func(c *sso.Config) { c.URL = "" }, "path": func(c *sso.Config) { c.URL += "x/y" },
		"admin for all": func(c *sso.Config) { c.DefaultRole = account.Admin }, "role": func(c *sso.Config) { c.DefaultRole = "x" },
		"google": func(c *sso.Config) { c.Issuer = "https://accounts.google.com" }, "": func(*sso.Config) {},
	} {
		c := good
		change(&c)
		c.Normalize()
		if err := c.Validate(); (err == nil) != (name == "") {
			t.Errorf("%s: got %v", name, err)
		}
	}
}
