package kafka

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
)

// ConnectorPlugin is a kind of connector that a Kafka Connect cluster can run.
type ConnectorPlugin struct {
	Class   string `json:"class"`
	Type    string `json:"type"`
	Version string `json:"version"`
}

// SettingDefinition describes a setting that a kind of connector knows.
type SettingDefinition struct {
	Name string
	// Label is a readable name, or empty.
	Label string
	// Type is as in Kafka, such as STRING, INT, BOOLEAN, LIST or PASSWORD.
	Type string
	// Required means that a new connector does not work without it.
	Required bool
	// Default is nil if there is none.
	Default *string
	// Importance is HIGH, MEDIUM or LOW.
	Importance string
	Help       string
	// Values are suggestions.
	Values []string
}

// NewSetting is a setting for a connector. Keep means the value it has now,
// which the user may not have seen because it is secret.
type NewSetting struct {
	Name  string
	Value string
	Keep  bool
}

// SettingProblem says for the user what is wrong with a setting.
type SettingProblem struct {
	Setting string
	Message string
}

func (e *SettingProblem) Error() string { return e.Setting + ": " + e.Message }

// ErrConnectorExists means that the name of a new connector is taken.
var ErrConnectorExists = errors.New("connector exists")

const (
	maxSettings = 1000
	maxValues   = 50
)

var (
	// addressKey finds settings that decide where a connector sends its
	// passwords, or which code gets them. It rather finds too many.
	addressKey = regexp.MustCompile(`(?i)host|ur[il]\b|url|server|endpoint|address|proxy|broker|domain|driver|jdbc|factory|(^|[._-])(port|class|region|account|namespace)`)
	// placeholder is what maskText puts in place of a password.
	placeholder = regexp.MustCompile(`[:/]hidden@|=hidden(?:$|[&;\s"'])`)

	missingValue = regexp.MustCompile(`^Missing required configuration "[^"]*" which has no default value\.?$|value is invalid: A value is required\.?$`)
)

// ConnectorPlugins lists what the Kafka Connect cluster can run, by class.
func (c *Client) ConnectorPlugins(ctx context.Context, connect string) ([]ConnectorPlugin, error) {
	s, err := c.connectServer(connect)
	if err != nil {
		return nil, err
	}
	var out []ConnectorPlugin
	if err := s.do(ctx, connectTimeout, http.MethodGet, "/connector-plugins", nil, &out); err != nil {
		return nil, err
	}
	out = slices.DeleteFunc(out, func(p ConnectorPlugin) bool { return p.Type != "source" && p.Type != "sink" })
	slices.SortFunc(out, func(a, b ConnectorPlugin) int {
		return cmp.Or(strings.Compare(a.Class, b.Class), strings.Compare(a.Version, b.Version))
	})
	// Two versions of a plugin are one choice.
	return slices.CompactFunc(out, func(a, b ConnectorPlugin) bool { return a.Class == b.Class }), nil
}

// ConnectorSettings describes the settings of a kind of connector. Which ones
// are required shows when Kafka Connect checks a connector without any.
func (c *Client) ConnectorSettings(ctx context.Context, connect, class string) ([]SettingDefinition, error) {
	s, err := c.connectServer(connect)
	if err != nil {
		return nil, err
	}
	defs, problems, err := s.validate(ctx, "kafscope", map[string]string{"connector.class": class}, nil)
	if err != nil {
		return nil, err
	}
	missing := map[string]bool{}
	for _, p := range problems {
		missing[p.Setting] = true
	}
	defs = slices.DeleteFunc(defs, func(d SettingDefinition) bool { return d.Name == "name" || d.Name == "connector.class" })
	for i, d := range defs {
		// A sink needs one of topics and topics.regex.
		defs[i].Required = d.Required && d.Default == nil || missing[d.Name] && d.Name != "topics.regex"
	}
	return defs, nil
}

// CheckConnector lets Kafka Connect check settings without saving them. The
// connector may try to reach its database for that. Set exists for the
// settings of a connector that is already there.
func (c *Client) CheckConnector(ctx context.Context, connect, name string, settings []NewSetting, exists bool) ([]SettingProblem, error) {
	s, err := c.connectServer(connect)
	if err != nil {
		return nil, err
	}
	r, problems, err := s.resolve(ctx, name, settings, exists)
	if err != nil || len(problems) > 0 {
		return problems, err
	}
	_, problems, err = s.validate(ctx, name, r.config, r.secrets)
	return problems, err
}

// CreateConnector starts a new connector.
func (c *Client) CreateConnector(ctx context.Context, connect, name string, settings []NewSetting) error {
	s, err := c.connectServer(connect)
	if err != nil {
		return err
	}
	if _, err := connectorPath(name); err != nil {
		return err
	}
	r, problems, err := s.resolve(ctx, name, settings, false)
	if err != nil {
		return err
	}
	if len(problems) > 0 {
		return &problems[0]
	}
	return s.send(ctx, connectRequest{
		timeout: connectWriteTimeout, method: http.MethodPost, path: "/connectors", secrets: r.secrets,
		body: map[string]any{"name": name, "config": r.config},
	}, nil)
}

// UpdateConnector replaces all settings of a connector, which restarts it. It
// returns the names of those that changed.
func (c *Client) UpdateConnector(ctx context.Context, connect, name string, settings []NewSetting) (changed []string, err error) {
	s, err := c.connectServer(connect)
	if err != nil {
		return nil, err
	}
	path, err := connectorPath(name)
	if err != nil {
		return nil, err
	}
	r, problems, err := s.resolve(ctx, name, settings, true)
	if err != nil {
		return nil, err
	}
	if len(problems) > 0 {
		return nil, &problems[0]
	}
	return r.changed, s.send(ctx, connectRequest{
		timeout: connectWriteTimeout, method: http.MethodPut, path: path + "/config", secrets: r.secrets, body: r.config,
	}, nil)
}

// DeleteConnector removes a connector and its settings.
func (c *Client) DeleteConnector(ctx context.Context, connect, name string) error {
	s, err := c.connectServer(connect)
	if err != nil {
		return err
	}
	path, err := connectorPath(name)
	if err != nil {
		return err
	}
	return s.do(ctx, connectWriteTimeout, http.MethodDelete, path, nil, nil)
}

// resolved are settings that are ready for Kafka Connect.
type resolved struct {
	config map[string]string
	// secrets must not show up in an error.
	secrets []string
	changed []string
}

// resolve fills in the values to keep. A kept secret only goes where it went
// before: otherwise anyone who may edit a connector could send its password to
// a server of their own.
func (s *connectServer) resolve(ctx context.Context, name string, settings []NewSetting, exists bool) (resolved, []SettingProblem, error) {
	old := map[string]*string{}
	if exists {
		path, err := connectorPath(name)
		if err != nil {
			return resolved{}, nil, err
		}
		var info connectInfo
		if err := s.do(ctx, connectTimeout, http.MethodGet, path, nil, &info); err != nil {
			return resolved{}, nil, err
		}
		old = info.Config
	}
	delete(old, "name")

	var (
		out      = resolved{config: map[string]string{}}
		problems []SettingProblem
		kept     []string
		moved    string
	)
	problem := func(setting, format string, args ...any) {
		problems = append(problems, SettingProblem{setting, fmt.Sprintf(format, args...)})
	}
	if len(settings) > maxSettings {
		problem("", "Use at most %d settings.", maxSettings)
		return out, problems, nil
	}
	for _, n := range settings {
		key := strings.TrimSpace(n.Name)
		_, twice := out.config[key]
		switch {
		case key == "":
			problem("", "Give every setting a name.")
			continue
		case key == "name":
			continue // it is part of the address
		case twice:
			problem(key, "This setting is there twice. Remove one.")
			continue
		}
		value := n.Value
		if n.Keep {
			before, ok := old[key]
			if !ok {
				problem(key, "This setting has no saved value anymore. Type it again.")
				continue
			}
			if before == nil {
				continue // it had no value, and still has none
			}
			value = *before
			if _, hidden := maskSetting(key, value); hidden {
				kept = append(kept, key)
			}
		} else if placeholder.MatchString(value) {
			problem(key, "Type the real password in place of \"hidden\".")
			continue
		}
		out.config[key] = value
		if isSecret(key) && value != "" && !reference.MatchString(value) {
			out.secrets = append(out.secrets, value)
		}
	}
	for key, value := range out.config {
		if before, ok := old[key]; !ok || before == nil || *before != value {
			out.changed = append(out.changed, key)
		}
	}
	for key, before := range old {
		if _, ok := out.config[key]; !ok && before != nil {
			out.changed = append(out.changed, key)
		}
	}
	slices.Sort(out.changed)
	if class := out.config["connector.class"]; class == "" {
		problem("connector.class", "Choose what kind of connector this is.")
	} else if before := old["connector.class"]; exists && before != nil && *before != class {
		problem("connector.class", "The class of a connector can't change. Create a new connector instead.")
	}
	for _, key := range out.changed {
		before := ""
		if v := old[key]; v != nil {
			before = *v
		}
		if addressKey.MatchString(key) || strings.Contains(out.config[key]+before, "://") {
			moved = key
			break
		}
	}
	if moved != "" {
		for _, key := range kept {
			problem(key, "Type this again, because %s changed. Kafscope does not send a saved secret to a place it was not meant for.", moved)
		}
	}
	return out, problems, nil
}

// validate asks Kafka Connect to check settings.
func (s *connectServer) validate(ctx context.Context, name string, config map[string]string, secrets []string) ([]SettingDefinition, []SettingProblem, error) {
	class := config["connector.class"]
	if class == "" || class == "." || class == ".." {
		return nil, nil, &ConnectProblem{"This Kafka Connect has no connector of that class.", ErrNoConnector}
	}
	body := map[string]string{"name": name}
	for k, v := range config {
		body[k] = v
	}
	var answer struct {
		Configs []struct {
			Definition struct {
				Name          string  `json:"name"`
				Type          string  `json:"type"`
				Required      bool    `json:"required"`
				Default       *string `json:"default_value"`
				Importance    string  `json:"importance"`
				Documentation string  `json:"documentation"`
				DisplayName   string  `json:"display_name"`
			} `json:"definition"`
			Value struct {
				Name   string    `json:"name"`
				Errors []string  `json:"errors"`
				Values []*string `json:"recommended_values"`
			} `json:"value"`
		} `json:"configs"`
	}
	err := s.send(ctx, connectRequest{
		timeout: connectWriteTimeout, method: http.MethodPut, secrets: secrets, body: body,
		path: "/connector-plugins/" + url.PathEscape(class) + "/config/validate",
	}, &answer)
	if err != nil {
		return nil, nil, err
	}
	for _, c := range answer.Configs {
		// The connector knows better than the name whether this is a secret.
		if v := config[c.Definition.Name]; c.Definition.Type == "PASSWORD" && v != "" && !reference.MatchString(v) {
			secrets = append(secrets, v)
		}
	}
	var (
		defs     []SettingDefinition
		problems []SettingProblem
	)
	for _, c := range answer.Configs {
		d := SettingDefinition{
			Name: c.Definition.Name, Label: c.Definition.DisplayName, Type: c.Definition.Type, Required: c.Definition.Required,
			Default: c.Definition.Default, Importance: c.Definition.Importance, Help: c.Definition.Documentation,
		}
		for _, v := range c.Value.Values {
			if v != nil && len(d.Values) < maxValues {
				d.Values = append(d.Values, *v)
			}
		}
		if d.Name != "" {
			defs = append(defs, d)
		}
		if msg := settingMessage(c.Value.Errors); msg != "" {
			problems = append(problems, SettingProblem{cmp.Or(c.Value.Name, d.Name), clean(msg, secrets)})
		}
	}
	return defs, problems, nil
}

// settingMessage joins the errors of one setting.
func settingMessage(errs []string) string {
	var out []string
	for _, e := range errs {
		e = strings.TrimSpace(e)
		if missingValue.MatchString(e) {
			e = "This needs a value."
		}
		// A value that can't be read is reported a second time as null.
		if e == "" || len(out) > 0 && strings.HasPrefix(e, "Invalid value null for") || slices.Contains(out, e) {
			continue
		}
		if !strings.ContainsAny(e[len(e)-1:], ".!?") {
			e += "."
		}
		out = append(out, e)
	}
	return strings.Join(out, " ")
}

// clean removes secrets from a text and shortens it, in this order: half a
// password would not be found.
func clean(text string, secrets []string) string {
	secrets = slices.Clone(secrets)
	slices.SortFunc(secrets, func(a, b string) int { return cmp.Compare(len(b), len(a)) })
	for _, v := range secrets {
		text = strings.ReplaceAll(text, v, "hidden")
		// Java trims values, and errors can quote them like that.
		if v = strings.TrimSpace(v); v != "" {
			text = strings.ReplaceAll(text, v, "hidden")
		}
	}
	return string(toData(maskURLs([]byte(text)), 500).Bytes)
}
