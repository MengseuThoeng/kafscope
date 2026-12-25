package alert

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

type Format string

const (
	// Slack also works for Mattermost and Google Chat.
	Slack   Format = "slack"
	Discord Format = "discord"
	JSON    Format = "json"
)

// Webhook is where notifications go. Whoever knows the URL can post there, so
// it is as secret as a password.
type Webhook struct {
	URL    string
	Format Format
}

// Validate returns a message for the user, or nothing.
func (h Webhook) Validate() string {
	u, err := url.Parse(h.URL)
	if err != nil || u.Scheme != "http" && u.Scheme != "https" || u.Host == "" || len(h.URL) > 2000 {
		return "Enter a full address, such as https://hooks.slack.com/services/..."
	}
	return ""
}

// Host is the part of the URL that is not secret.
func (h Webhook) Host() string {
	if u, err := url.Parse(h.URL); err == nil {
		return u.Host
	}
	return ""
}

// maxLines keeps a message readable, and within the limits of Discord.
const maxLines = 10

// client does not follow redirects, which could take the message elsewhere.
var client = &http.Client{
	Timeout:       10 * time.Second,
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

// Send posts one message about all notices. Its error is for the user, and has
// nothing secret in it.
func (h Webhook) Send(ctx context.Context, notices []Notice) error {
	var lines []string
	for i, n := range notices {
		if i == maxLines {
			lines = append(lines, fmt.Sprintf("and %d more", len(notices)-i))
			break
		}
		lines = append(lines, n.text())
	}
	return h.post(ctx, strings.Join(lines, "\n"), notices)
}

func (h Webhook) SendTest(ctx context.Context) error {
	return h.post(ctx, "This is a test from Kafscope. Alerts about consumer lag will show up here.", nil)
}

func (h Webhook) post(ctx context.Context, text string, notices []Notice) error {
	var body any
	switch h.Format {
	case Discord:
		body = map[string]any{"content": cut(text, 1900), "allowed_mentions": map[string]any{"parse": []string{}}}
	case JSON:
		body = map[string]any{"source": "kafscope", "text": text, "alerts": details(notices)}
	default:
		// Without this, a group name could mention the whole channel.
		body = map[string]string{"text": strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;").Replace(text)}
	}
	data, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.URL, bytes.NewReader(data))
	if err != nil {
		return errors.New("the address of the webhook is not valid")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "Kafscope")
	resp, err := client.Do(req)
	if err != nil {
		// The error itself has the whole URL in it.
		if ue, ok := errors.AsType[*url.Error](err); ok {
			err = ue.Err
		}
		return fmt.Errorf("Can't reach %s: %w", h.Host(), err) //nolint:staticcheck // shown to the user
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode >= 300 {
		return fmt.Errorf("%s answered %d %s. Check the address and the format.", h.Host(), resp.StatusCode, http.StatusText(resp.StatusCode)) //nolint:staticcheck // shown to the user
	}
	return nil
}

func cut(s string, n int) string {
	if r := []rune(s); len(r) > n {
		return string(r[:n]) + "…"
	}
	return s
}

type detail struct {
	Status  string     `json:"status"`
	Cluster string     `json:"cluster"`
	Group   string     `json:"group"`
	Lag     int64      `json:"lag"`
	Peak    int64      `json:"peak"`
	Limit   int64      `json:"limit"`
	Minutes int        `json:"minutes"`
	Started time.Time  `json:"startedAt"`
	Ended   *time.Time `json:"endedAt"`
}

func details(notices []Notice) []detail {
	out := make([]detail, len(notices))
	for i, n := range notices {
		out[i] = detail{"firing", n.ClusterName, n.Group, n.Lag, n.Peak, n.Limit, n.Minutes, n.Started.UTC(), nil}
		if n.End {
			end := n.Ended.UTC()
			out[i].Status, out[i].Ended = "resolved", &end
		}
	}
	return out
}

func (n Notice) text() string {
	if n.End {
		return fmt.Sprintf("Resolved: %s on %s. It was firing for %s, with up to %s messages behind.",
			cut(n.Group, 100), n.ClusterName, minutes(int(n.Ended.Sub(n.Started).Minutes())), number(n.Peak))
	}
	text := fmt.Sprintf("Alert: %s on %s is %s messages behind. The limit is %s", cut(n.Group, 100), n.ClusterName, number(n.Lag), number(n.Limit))
	if n.Minutes > 0 {
		text += " for " + minutes(n.Minutes)
	}
	return text + "."
}

func minutes(n int) string {
	switch {
	case n < 1:
		return "less than a minute"
	case n == 1:
		return "1 minute"
	case n < 120:
		return fmt.Sprintf("%d minutes", n)
	}
	return fmt.Sprintf("%d hours", n/60)
}

// number writes 12345 as 12,345.
func number(n int64) string {
	s := strconv.FormatInt(n, 10)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}
