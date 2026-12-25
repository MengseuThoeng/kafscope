package kafka

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
)

const (
	connectTimeout = 5 * time.Second
	// connectWriteTimeout is longer, because workers wait for each other.
	connectWriteTimeout = 30 * time.Second
	maxConnectBody      = 32 << 20
)

// connectServer talks to the REST API of one Kafka Connect cluster.
type connectServer struct {
	cluster.Connect
	client *http.Client
}

// ConnectorState is a state as Kafka Connect names it.
type ConnectorState string

const (
	ConnectorRunning    ConnectorState = "RUNNING"
	ConnectorPaused     ConnectorState = "PAUSED"
	ConnectorStopped    ConnectorState = "STOPPED"
	ConnectorFailed     ConnectorState = "FAILED"
	ConnectorUnassigned ConnectorState = "UNASSIGNED"
	ConnectorRestarting ConnectorState = "RESTARTING"
)

type Connector struct {
	Name string
	// Type is source or sink, or empty if unknown.
	Type string
	// Class is the full name of the Java class.
	Class string
	State ConnectorState
	// Worker is the address of the worker that runs it.
	Worker string
	// Trace is the Java stack trace of a failure, or empty.
	Trace string
	Tasks []ConnectorTask
	// Config is sorted by name. Values that look like secrets are left out.
	Config []ConnectorConfig
	// Topics are those it has used, sorted. Only ConnectorByName fills them.
	Topics []string
	// Group is the consumer group of a sink, or empty.
	Group string
}

type ConnectorTask struct {
	ID     int
	State  ConnectorState
	Worker string
	Trace  string
}

type ConnectorConfig struct {
	Name  string
	Value string
	// Hidden means that Value is left out, or has "hidden" in place of a password.
	Hidden bool
}

// Failed is true if the connector or one of its tasks failed.
func (c Connector) Failed() bool {
	return c.State == ConnectorFailed ||
		slices.ContainsFunc(c.Tasks, func(t ConnectorTask) bool { return t.State == ConnectorFailed })
}

// ErrNoConnector means that Kafka Connect does not know a connector or task.
var ErrNoConnector = errors.New("no such connector")

// ConnectProblem is a failed request to Kafka Connect, with a message for the user.
type ConnectProblem struct {
	Message string
	Err     error
}

func (e *ConnectProblem) Error() string { return e.Message }
func (e *ConnectProblem) Unwrap() error { return e.Err }

func newConnect(c cluster.Cluster) (map[string]*connectServer, error) {
	if len(c.Connect) == 0 {
		return nil, nil
	}
	client, err := httpClient(c, connectWriteTimeout)
	if err != nil {
		return nil, err
	}
	out := map[string]*connectServer{}
	for _, k := range c.Connect {
		out[k.Name] = &connectServer{k, client}
	}
	return out, nil
}

// CheckConnect says for the user what is wrong with each Kafka Connect address
// that does not work.
func CheckConnect(ctx context.Context, c cluster.Cluster) []string {
	servers, err := newConnect(c)
	if err != nil {
		return []string{"These Kafka Connect settings can't be used: " + strings.TrimSuffix(err.Error(), ".") + "."}
	}
	problems := make([]string, len(c.Connect))
	var wg sync.WaitGroup
	for i, k := range c.Connect {
		wg.Go(func() {
			var root struct {
				Version string `json:"version"`
			}
			err := servers[k.Name].do(ctx, connectTimeout, http.MethodGet, "/", nil, &root)
			if err == nil && root.Version == "" {
				problems[i] = fmt.Sprintf("There is no Kafka Connect at %s. Something else answered.", k.URL)
			} else if err != nil {
				problems[i] = err.Error()
			}
		})
	}
	wg.Wait()
	return slices.DeleteFunc(problems, func(p string) bool { return p == "" })
}

func (s *connectServer) label() string { return fmt.Sprintf("Kafka Connect (%s)", s.Name) }

type connectRequest struct {
	timeout      time.Duration
	method, path string
	query        url.Values
	// body is sent as JSON, unless it is nil.
	body any
	// secrets are values in the body that an error must not repeat.
	secrets []string
}

// do sends one request without a body. out may be nil.
func (s *connectServer) do(ctx context.Context, timeout time.Duration, method, path string, query url.Values, out any) error {
	return s.send(ctx, connectRequest{timeout: timeout, method: method, path: path, query: query}, out)
}

// send sends one request. out may be nil. Errors are a *ConnectProblem.
func (s *connectServer) send(ctx context.Context, r connectRequest, out any) error {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	address := s.URL + r.path
	if len(r.query) > 0 {
		address += "?" + r.query.Encode()
	}
	var content io.Reader
	if r.body != nil {
		b, err := json.Marshal(r.body)
		if err != nil {
			return err
		}
		content = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, r.method, address, content)
	if err != nil {
		return &ConnectProblem{fmt.Sprintf("The address of %s can't be used.", s.label()), err}
	}
	if r.body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "kafscope")
	if s.Username != "" {
		req.SetBasicAuth(s.Username, s.Password)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return &ConnectProblem{unreachable(s.label(), s.URL, err), err}
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxConnectBody+1))
	switch {
	case err != nil:
		return &ConnectProblem{unreachable(s.label(), s.URL, err), err}
	case resp.StatusCode < 200 || resp.StatusCode > 299:
		return s.refused(resp.StatusCode, body, r.secrets)
	case len(body) > maxConnectBody:
		return &ConnectProblem{fmt.Sprintf("%s sent more than %d MB, so Kafscope stopped reading.", s.label(), maxConnectBody>>20), nil}
	case out == nil:
		return nil
	}
	if err := json.Unmarshal(body, out); err != nil {
		return &ConnectProblem{fmt.Sprintf("There is no Kafka Connect at %s. Something else answered.", s.URL), err}
	}
	return nil
}

func (s *connectServer) refused(status int, body []byte, secrets []string) error {
	var answer struct {
		Code    int    `json:"error_code"`
		Message string `json:"message"`
	}
	known := json.Unmarshal(body, &answer) == nil && answer.Code != 0
	msg := fmt.Sprintf("%s answered with status %d.", s.label(), status)
	switch {
	case status == http.StatusUnauthorized:
		msg = s.label() + " rejected the login. Check its username and password."
	case status == http.StatusForbidden:
		msg = "This user is not allowed to do that in " + s.label() + "."
	case status == http.StatusNotFound && known && !strings.HasPrefix(answer.Message, "HTTP 404"):
		return &ConnectProblem{"This connector or task does not exist. It may have been deleted.", ErrNoConnector}
	case status == http.StatusNotFound || status == http.StatusMethodNotAllowed:
		msg = s.label() + " does not support this. It may be too old, or the path of its address is wrong."
	case status == http.StatusConflict && strings.HasSuffix(answer.Message, "already exists"):
		return &ConnectProblem{"There already is a connector with this name.", ErrConnectorExists}
	case status == http.StatusConflict:
		msg = s.label() + " is moving work between its workers right now. Try again in a few seconds."
	case known && answer.Message != "":
		text, _, _ := strings.Cut(answer.Message, ", available connectors are:")
		text, _, _ = strings.Cut(text, "\nYou can also find the above list")
		msg = fmt.Sprintf("%s refused the request: %s.", s.label(), strings.TrimSuffix(strings.TrimSpace(clean(text, secrets)), "."))
	}
	return &ConnectProblem{msg, nil}
}

type connectInfo struct {
	Name   string             `json:"name"`
	Type   string             `json:"type"`
	Config map[string]*string `json:"config"`
}

type connectStatus struct {
	Connector struct {
		State  ConnectorState `json:"state"`
		Worker string         `json:"worker_id"`
		Trace  string         `json:"trace"`
	} `json:"connector"`
	Tasks []struct {
		ID     int            `json:"id"`
		State  ConnectorState `json:"state"`
		Worker string         `json:"worker_id"`
		Trace  string         `json:"trace"`
	} `json:"tasks"`
	Type string `json:"type"`
}

func toConnector(name string, info connectInfo, status connectStatus) Connector {
	out := Connector{
		Name: name, Type: strings.ToLower(cmp.Or(info.Type, status.Type)),
		State: status.Connector.State, Worker: status.Connector.Worker, Trace: maskText(status.Connector.Trace),
	}
	if out.Type != "source" && out.Type != "sink" {
		out.Type = ""
	}
	for _, t := range status.Tasks {
		out.Tasks = append(out.Tasks, ConnectorTask{t.ID, t.State, t.Worker, maskText(t.Trace)})
	}
	slices.SortFunc(out.Tasks, func(a, b ConnectorTask) int { return cmp.Compare(a.ID, b.ID) })
	for key, v := range info.Config {
		c := ConnectorConfig{Name: key}
		if v != nil {
			c.Value = *v
		}
		c.Value, c.Hidden = maskSetting(key, c.Value)
		out.Config = append(out.Config, c)
	}
	slices.SortFunc(out.Config, func(a, b ConnectorConfig) int { return strings.Compare(a.Name, b.Name) })
	if c := info.Config["connector.class"]; c != nil {
		out.Class = *c
	}
	if out.Type == "sink" {
		out.Group = "connect-" + name
		if g := info.Config["consumer.override.group.id"]; g != nil && *g != "" {
			out.Group = *g
		}
	}
	return out
}

var (
	// reference is a value that Kafka Connect looks up elsewhere, such as
	// ${file:/secrets:password}. It is safe to show and says where to look.
	reference = regexp.MustCompile(`^\$\{[^{}]+\}$`)
	secretKey = regexp.MustCompile(`(?i)pass(word|phrase|wd)|\bpwd\b|secret|token|credential|jaas|private[._-]?key|(api|access|account|encryption|auth|shared)[._-]?key|(^|[._-])key$|keyfile|connection[._-]?string|basic\.auth|authorization|headers?$`)
	// urlLogin, oracleLogin and urlPassword find passwords inside addresses.
	urlLogin    = regexp.MustCompile(`(://[^/\s:@]*:)[^/\s@]+@`)
	oracleLogin = regexp.MustCompile(`(?i)(oracle:[a-z0-9]+:[^/\s@]+/)[^\s@]+@`)
	urlPassword = regexp.MustCompile(`(?i)((?:password|passwd|pwd|secret|token)=)[^&;\s"']+`)
)

// isSecret guesses from the name, because Kafka Connect does not say which
// settings hold secrets. It rather hides too much.
func isSecret(key string) bool { return secretKey.MatchString(key) }

// maskSetting returns the value that may be shown, and whether it hides a part.
func maskSetting(key, value string) (shown string, hidden bool) {
	if isSecret(key) && value != "" && !reference.MatchString(value) {
		return "", true
	}
	shown = maskText(value)
	return shown, shown != value
}

func maskText(s string) string { return string(maskURLs([]byte(s))) }

func maskURLs(b []byte) []byte {
	if !bytes.ContainsAny(b, "=@") {
		return b
	}
	b = urlLogin.ReplaceAll(b, []byte("${1}hidden@"))
	b = oracleLogin.ReplaceAll(b, []byte("${1}hidden@"))
	return urlPassword.ReplaceAll(b, []byte("${1}hidden"))
}

func (c *Client) connectServer(name string) (*connectServer, error) {
	s, ok := c.connect[name]
	if !ok {
		return nil, &ConnectProblem{"This cluster has no Kafka Connect with that name.", ErrNoConnector}
	}
	return s, nil
}

// connectorPath refuses names that would lead to another part of the API.
func connectorPath(name string) (string, error) {
	if name == "" || name == "." || name == ".." {
		return "", &ConnectProblem{"This connector does not exist.", ErrNoConnector}
	}
	return "/connectors/" + url.PathEscape(name), nil
}

// Connectors lists the connectors of the Kafka Connect cluster with this name.
func (c *Client) Connectors(ctx context.Context, connect string) ([]Connector, error) {
	s, err := c.connectServer(connect)
	if err != nil {
		return nil, err
	}
	var all map[string]struct {
		Info   connectInfo   `json:"info"`
		Status connectStatus `json:"status"`
	}
	if err := s.do(ctx, connectTimeout, http.MethodGet, "/connectors", url.Values{"expand": {"info", "status"}}, &all); err != nil {
		return nil, err
	}
	out := make([]Connector, 0, len(all))
	for name, v := range all {
		out = append(out, toConnector(name, v.Info, v.Status))
	}
	return out, nil
}

// ConnectorByName reads one connector.
func (c *Client) ConnectorByName(ctx context.Context, connect, name string) (Connector, error) {
	s, err := c.connectServer(connect)
	if err != nil {
		return Connector{}, err
	}
	var (
		info      connectInfo
		status    connectStatus
		used      map[string]struct{ Topics []string }
		errs      [2]error
		wg        sync.WaitGroup
		connector = ""
	)
	if connector, err = connectorPath(name); err != nil {
		return Connector{}, err
	}
	wg.Go(func() { errs[0] = s.do(ctx, connectTimeout, http.MethodGet, connector, nil, &info) })
	wg.Go(func() { errs[1] = s.do(ctx, connectTimeout, http.MethodGet, connector+"/status", nil, &status) })
	// Workers can have this switched off, and the page is useful without it.
	wg.Go(func() { _ = s.do(ctx, connectTimeout, http.MethodGet, connector+"/topics", nil, &used) })
	wg.Wait()
	if err := cmp.Or(errs[0], errs[1]); err != nil {
		return Connector{}, err
	}
	out := toConnector(name, info, status)
	out.Topics = slices.Clone(used[name].Topics)
	slices.Sort(out.Topics)
	return out, nil
}

// ConnectorAction is something that Kafka Connect can do with a connector.
type ConnectorAction string

const (
	PauseConnector  ConnectorAction = "pause"
	ResumeConnector ConnectorAction = "resume"
	StopConnector   ConnectorAction = "stop"
	// RestartConnector restarts the connector and all of its tasks.
	RestartConnector ConnectorAction = "restart"
	// RestartFailed restarts only what has failed.
	RestartFailed ConnectorAction = "restart-failed"
)

// ErrUnknownAction means that there is no such ConnectorAction.
var ErrUnknownAction = errors.New("unknown action")

// ChangeConnector asks Kafka Connect for an action. The workers carry it out a
// moment later.
func (c *Client) ChangeConnector(ctx context.Context, connect, name string, action ConnectorAction) error {
	s, err := c.connectServer(connect)
	if err != nil {
		return err
	}
	path, err := connectorPath(name)
	if err != nil {
		return err
	}
	switch action {
	case PauseConnector, ResumeConnector, StopConnector:
		return s.do(ctx, connectWriteTimeout, http.MethodPut, path+"/"+string(action), nil, nil)
	case RestartConnector, RestartFailed:
		return s.do(ctx, connectWriteTimeout, http.MethodPost, path+"/restart", url.Values{
			"includeTasks": {"true"}, "onlyFailed": {strconv.FormatBool(action == RestartFailed)},
		}, nil)
	}
	return ErrUnknownAction
}

// RestartTask restarts one task of a connector.
func (c *Client) RestartTask(ctx context.Context, connect, name string, task int) error {
	s, err := c.connectServer(connect)
	if err != nil {
		return err
	}
	path, err := connectorPath(name)
	if err != nil {
		return err
	}
	return s.do(ctx, connectWriteTimeout, http.MethodPost, fmt.Sprintf("%s/tasks/%d/restart", path, task), nil, nil)
}
