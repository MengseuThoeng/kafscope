// Package sso signs people in with an OpenID Connect provider, such as Google,
// Microsoft Entra ID or Keycloak.
package sso

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/coreos/go-oidc/v3/oidc"
	"golang.org/x/oauth2"

	"github.com/MengseuThoeng/kafscope/backend/internal/account"
)

const (
	// CallbackPath is where the provider sends people back to.
	CallbackPath = "/api/v1/session/sso/callback"
	timeout      = 15 * time.Second
	maxName      = 100
	googleIssuer = "https://accounts.google.com"
)

type Config struct {
	// Name is on the button, as in "Sign in with Google".
	Name         string
	Issuer       string
	ClientID     string
	ClientSecret string
	// URL is the address people open Kafscope with, without a path.
	URL    string
	Scopes []string
	// GroupsClaim may have dots for a claim inside another, as in "realm_access.roles".
	GroupsClaim string
	// Groups has the groups for each role. If there are any, the provider
	// decides about roles, and otherwise the admins in Kafscope do.
	Groups map[account.Role][]string
	// DefaultRole is for people without any of these groups.
	DefaultRole account.Role
	// Domains limits who may sign in by the domain of their verified email address.
	Domains []string
}

// Normalize fills in what may be left out.
func (c *Config) Normalize() {
	c.URL = strings.TrimSuffix(c.URL, "/")
	if c.Name == "" {
		c.Name = "single sign-on"
	}
	if len(c.Scopes) == 0 {
		c.Scopes = []string{"openid", "profile", "email"}
	}
	if !slices.Contains(c.Scopes, oidc.ScopeOpenID) {
		c.Scopes = append(c.Scopes, oidc.ScopeOpenID)
	}
	if c.GroupsClaim == "" {
		c.GroupsClaim = "groups"
	}
	if c.DefaultRole == "" {
		c.DefaultRole = account.NoAccess
	}
}

// Validate names the setting to fix, without the KAFSCOPE_ in front.
func (c *Config) Validate() error {
	issuer, issuerErr := url.Parse(c.Issuer)
	own, ownErr := url.Parse(c.URL)
	switch {
	case issuerErr != nil || issuer.Host == "" || issuer.Scheme != "https" && issuer.Scheme != "http":
		return errors.New("OIDC_ISSUER must be a web address such as https://login.example.com/realms/main")
	case c.ClientID == "":
		return errors.New("OIDC_CLIENT_ID is missing")
	case ownErr != nil || own.Host == "" || own.Scheme != "https" && own.Scheme != "http" || own.Path != "" || own.RawQuery != "" || own.Fragment != "" || own.User != nil:
		return errors.New("URL must be the address people open Kafscope with, such as https://kafscope.example.com")
	case !c.DefaultRole.Valid() || c.DefaultRole == account.Admin:
		return errors.New("OIDC_DEFAULT_ROLE must be none, viewer or editor")
	case strings.TrimSuffix(c.Issuer, "/") == googleIssuer && len(c.Domains) == 0:
		return errors.New("OIDC_EMAIL_DOMAINS is needed with Google, because anyone with a Google account could sign in otherwise")
	}
	return nil
}

// Error is why a sign-in did not work. Its text is a code for the sign-in page.
type Error string

func (e Error) Error() string { return string(e) }

const (
	ErrFailed    Error = "failed"
	ErrExpired   Error = "expired"
	ErrCancelled Error = "cancelled"
	ErrDomain    Error = "domain"
)

// Pending is what a browser keeps between leaving for the provider and coming
// back, so that nobody can finish a sign-in that they did not start there.
type Pending struct {
	State    string `json:"s"`
	Nonce    string `json:"n"`
	Verifier string `json:"v"`
	// To is the page to open afterwards.
	To string `json:"t"`
}

// Identity is who signed in.
type Identity struct {
	// Key never changes and is never given to someone else, unlike an email address.
	Key  string
	Name string
	Role account.Role
}

type Provider struct {
	Config
	client *http.Client

	mu    sync.Mutex
	found *oidc.Provider
}

func New(c Config) *Provider {
	return &Provider{Config: c, client: &http.Client{Timeout: timeout}}
}

// GroupRoles reports whether the groups of the provider decide about roles.
func (p *Provider) GroupRoles() bool { return len(p.Groups) > 0 }

// Discover asks the provider for its addresses, once it worked only the first time.
func (p *Provider) Discover(ctx context.Context) (*oidc.Provider, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.found != nil {
		return p.found, nil
	}
	// The provider keeps this context to fetch new keys later.
	found, err := oidc.NewProvider(oidc.ClientContext(context.WithoutCancel(ctx), p.client), p.Issuer)
	if err != nil {
		return nil, fmt.Errorf("read the settings of the provider: %w", err)
	}
	p.found = found
	return found, nil
}

func (p *Provider) oauth(found *oidc.Provider) *oauth2.Config {
	return &oauth2.Config{
		ClientID: p.ClientID, ClientSecret: p.ClientSecret, Endpoint: found.Endpoint(),
		RedirectURL: p.URL + CallbackPath, Scopes: p.Scopes,
	}
}

// Start returns the page of the provider to send the browser to.
func (p *Provider) Start(ctx context.Context, to string) (string, Pending, error) {
	found, err := p.Discover(ctx)
	if err != nil {
		return "", Pending{}, err
	}
	pending := Pending{State: rand.Text(), Nonce: rand.Text(), Verifier: oauth2.GenerateVerifier(), To: LocalPath(to)}
	return p.oauth(found).AuthCodeURL(pending.State, oidc.Nonce(pending.Nonce), oauth2.S256ChallengeOption(pending.Verifier)), pending, nil
}

// LocalPath returns a page of Kafscope, or the first one if to leads elsewhere.
func LocalPath(to string) string {
	u, err := url.Parse(to)
	if err != nil || u.IsAbs() || u.Host != "" || !strings.HasPrefix(to, "/") || strings.HasPrefix(to, "//") ||
		strings.HasPrefix(u.Path, "/api") || strings.ContainsFunc(to, func(r rune) bool { return r == '\\' || unicode.IsControl(r) }) {
		return "/"
	}
	return to
}

// Finish checks the answer of the provider and returns who signed in. Errors
// that are not an Error have details for the log.
func (p *Provider) Finish(ctx context.Context, pending Pending, answer url.Values) (Identity, error) {
	if pending.State == "" || subtle.ConstantTimeCompare([]byte(pending.State), []byte(answer.Get("state"))) != 1 {
		return Identity{}, ErrExpired
	}
	switch answer.Get("error") {
	case "":
	case "access_denied":
		return Identity{}, ErrCancelled
	default:
		return Identity{}, fmt.Errorf("the provider refused: %q %q", answer.Get("error"), answer.Get("error_description"))
	}
	found, err := p.Discover(ctx)
	if err != nil {
		return Identity{}, err
	}
	ctx, cancel := context.WithTimeout(oidc.ClientContext(ctx, p.client), timeout)
	defer cancel()
	tokens, err := p.oauth(found).Exchange(ctx, answer.Get("code"), oauth2.VerifierOption(pending.Verifier))
	if err != nil {
		return Identity{}, fmt.Errorf("exchange the code: %w", err)
	}
	raw, _ := tokens.Extra("id_token").(string)
	idToken, err := found.Verifier(&oidc.Config{ClientID: p.ClientID}).Verify(ctx, raw)
	if err != nil {
		return Identity{}, fmt.Errorf("check the ID token: %w", err)
	}
	if subtle.ConstantTimeCompare([]byte(idToken.Nonce), []byte(pending.Nonce)) != 1 {
		return Identity{}, errors.New("the ID token is for another sign-in")
	}
	claims := map[string]any{}
	if err := idToken.Claims(&claims); err != nil {
		return Identity{}, err
	}
	p.addUserInfo(ctx, found, tokens, idToken.Subject, claims)
	return p.identify(idToken.Issuer, idToken.Subject, claims)
}

// addUserInfo asks for the claims that some providers leave out of the ID token.
func (p *Provider) addUserInfo(ctx context.Context, found *oidc.Provider, tokens *oauth2.Token, subject string, claims map[string]any) {
	_, hasGroups := lookup(claims, p.GroupsClaim)
	_, hasEmail := claims["email"]
	if found.UserInfoEndpoint() == "" || (hasGroups || !p.GroupRoles()) && hasEmail {
		return
	}
	info, err := found.UserInfo(ctx, oauth2.StaticTokenSource(tokens))
	if err != nil {
		slog.Warn("single sign-on: can't read the user info", "error", err)
		return
	}
	more := map[string]any{}
	if info.Subject != subject || info.Claims(&more) != nil {
		return
	}
	// An email address and whether it is verified belong together.
	if hasEmail {
		delete(more, "email_verified")
	}
	for name, v := range more {
		if _, ok := claims[name]; !ok || name == "email_verified" {
			claims[name] = v
		}
	}
}

func (p *Provider) identify(issuer, subject string, claims map[string]any) (Identity, error) {
	if subject == "" {
		return Identity{}, errors.New("the ID token has no subject")
	}
	text := func(name string) string { s, _ := claims[name].(string); return s }
	if len(p.Domains) > 0 {
		email := text("email")
		domain := email[strings.LastIndex(email, "@")+1:]
		verified := claims["email_verified"] == true || claims["email_verified"] == "true"
		if !verified || !strings.Contains(email, "@") ||
			!slices.ContainsFunc(p.Domains, func(d string) bool { return strings.EqualFold(d, domain) }) {
			return Identity{}, ErrDomain
		}
	}
	id := Identity{Key: issuer + "\n" + subject, Role: p.DefaultRole}
	for _, s := range []string{text("email"), text("preferred_username"), text("name"), subject} {
		if id.Name = cleanName(s); id.Name != "" {
			break
		}
	}
	if p.GroupRoles() {
		v, ok := lookup(claims, p.GroupsClaim)
		if !ok {
			// Microsoft leaves the groups out if there are more than 200.
			slog.Warn("single sign-on: the provider sent no groups", "user", id.Name, "claim", p.GroupsClaim, "too_many", claims["_claim_names"] != nil)
		}
		groups := texts(v)
		for _, role := range []account.Role{account.Viewer, account.Editor, account.Admin} {
			// Never below the default role.
			if role.Includes(id.Role) || id.Role == account.NoAccess {
				if slices.ContainsFunc(p.Groups[role], func(g string) bool { return slices.Contains(groups, trimGroup(g)) }) {
					id.Role = role
				}
			}
		}
	}
	return id, nil
}

// lookup finds a claim by its name, or by a path with dots.
func lookup(claims map[string]any, path string) (any, bool) {
	if v, ok := claims[path]; ok {
		return v, true
	}
	first, rest, dotted := strings.Cut(path, ".")
	inner, ok := claims[first].(map[string]any)
	if !dotted || !ok {
		return nil, false
	}
	return lookup(inner, rest)
}

func texts(v any) []string {
	var out []string
	switch v := v.(type) {
	case string:
		out = append(out, trimGroup(v))
	case []any:
		for _, one := range v {
			if s, ok := one.(string); ok {
				out = append(out, trimGroup(s))
			}
		}
	}
	return out
}

// trimGroup makes "/admins", as Keycloak may write it, the same as "admins".
func trimGroup(s string) string { return strings.TrimPrefix(s, "/") }

func cleanName(s string) string {
	s = strings.TrimSpace(strings.Map(func(r rune) rune {
		if !unicode.IsPrint(r) {
			return -1
		}
		return r
	}, s))
	if r := []rune(s); len(r) > maxName {
		s = strings.TrimSpace(string(r[:maxName]))
	}
	return s
}

// Encode and DecodePending are for the cookie.
func (p Pending) Encode() string {
	b, _ := json.Marshal(p)
	return url.QueryEscape(string(b))
}

func DecodePending(s string) Pending {
	var p Pending
	if text, err := url.QueryUnescape(s); err != nil || json.Unmarshal([]byte(text), &p) != nil {
		return Pending{}
	}
	return p
}
