package service

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/MengseuThoeng/kafscope/backend/internal/account"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
)

// restartPause is how long a restarted task gets to fail again before its state
// is read. Until then it counts as running.
const restartPause = time.Second

// Connect reads and controls the connectors of Kafka Connect.
type Connect struct {
	conns *Connections
	// all keeps the connectors of each cluster briefly.
	all *cache[connectors]
}

func NewConnect(conns *Connections) *Connect {
	s := &Connect{conns: conns, all: newCache[connectors](snapshotTTL, requestTimeout)}
	conns.clusters.OnChange(s.all.drop)
	return s
}

// Connector says which Kafka Connect cluster it belongs to.
type Connector struct {
	Connect string
	kafka.Connector
}

type connectors struct {
	list     []Connector
	problems []string
}

type ConnectorQuery struct {
	// Search matches any part of the name or class, ignoring case.
	Search string
	// Sort is name or state, with "-" in front for descending. The state puts
	// failed ones first.
	Sort     string
	Page     int
	PageSize int
}

type ConnectorPage struct {
	Connectors []Connector
	Total      int
	// Failed counts those with a failure among the Total.
	Failed   int
	Page     int
	PageSize int
	// Problems say which Kafka Connect clusters could not be read.
	Problems []string
}

func (s *Connect) List(ctx context.Context, id string, q ConnectorQuery) (ConnectorPage, error) {
	cl, c, err := s.conns.client(ctx, id)
	if err != nil {
		return ConnectorPage{}, err
	}
	all, err := s.all.get(ctx, id, func(ctx context.Context) (connectors, error) {
		var (
			out  connectors
			errs = make([]error, len(c.Connect))
			got  = make([][]kafka.Connector, len(c.Connect))
			wg   sync.WaitGroup
		)
		for i, k := range c.Connect {
			wg.Go(func() { got[i], errs[i] = cl.Connectors(ctx, k.Name) })
		}
		wg.Wait()
		for i, k := range c.Connect {
			if errs[i] != nil {
				out.problems = append(out.problems, errs[i].Error())
			}
			for _, item := range got[i] {
				out.list = append(out.list, Connector{k.Name, item})
			}
		}
		return out, nil
	})
	if err != nil {
		return ConnectorPage{}, err
	}
	search := strings.ToLower(strings.TrimSpace(q.Search))
	p := ConnectorPage{Problems: all.problems, PageSize: defaultPageSize}
	var found []Connector
	for _, item := range all.list {
		if strings.Contains(strings.ToLower(item.Name), search) || strings.Contains(strings.ToLower(item.Class), search) {
			found = append(found, item)
			if item.Failed() {
				p.Failed++
			}
		}
	}
	sortConnectors(found, q.Sort)
	p.Total = len(found)
	if q.PageSize > 0 {
		p.PageSize = min(q.PageSize, maxPageSize)
	}
	pages := max(1, (p.Total+p.PageSize-1)/p.PageSize)
	p.Page = min(max(1, q.Page), pages)
	from := (p.Page - 1) * p.PageSize
	p.Connectors = found[from:min(from+p.PageSize, p.Total)]
	return p, nil
}

func sortConnectors(list []Connector, by string) {
	by, descending := strings.CutPrefix(by, "-")
	order := []kafka.ConnectorState{
		kafka.ConnectorUnassigned, kafka.ConnectorRestarting, kafka.ConnectorStopped, kafka.ConnectorPaused, kafka.ConnectorRunning,
	}
	urgency := func(c Connector) int {
		if c.Failed() {
			return -2
		}
		return slices.Index(order, c.State) // unknown states come right after failed
	}
	slices.SortFunc(list, func(a, b Connector) int {
		n := 0
		if by == "state" {
			n = cmp.Compare(urgency(a), urgency(b))
		} else {
			n = strings.Compare(a.Name, b.Name)
		}
		if descending {
			n = -n
		}
		return cmp.Or(n, strings.Compare(a.Name, b.Name), strings.Compare(a.Connect, b.Connect))
	})
}

func (s *Connect) Get(ctx context.Context, id, connect, name string) (Connector, error) {
	cl, _, err := s.conns.client(ctx, id)
	if err != nil {
		return Connector{}, err
	}
	c, err := cl.ConnectorByName(ctx, connect, name)
	return Connector{connect, c}, connectError(err)
}

// Change carries out an action and returns the connector after it.
func (s *Connect) Change(ctx context.Context, id, connect, name string, action kafka.ConnectorAction) (Connector, error) {
	pause := time.Duration(0)
	if action == kafka.RestartConnector || action == kafka.RestartFailed {
		pause = restartPause
	}
	e := &account.Event{Action: "connector." + string(action), Target: name, Details: "On " + connect}
	return s.write(ctx, id, connect, name, e, pause, func(ctx context.Context, cl *kafka.Client) error {
		return cl.ChangeConnector(ctx, connect, name, action)
	}, func(c kafka.Connector) bool { return settled(c, action) })
}

// RestartTask restarts one task and returns the connector after it.
func (s *Connect) RestartTask(ctx context.Context, id, connect, name string, task int) (Connector, error) {
	e := &account.Event{Action: "connector.restart-task", Target: name, Details: fmt.Sprintf("Task %d, on %s", task, connect)}
	return s.write(ctx, id, connect, name, e, restartPause, func(ctx context.Context, cl *kafka.Client) error {
		return cl.RestartTask(ctx, connect, name, task)
	}, func(c kafka.Connector) bool { return settled(c, kafka.RestartConnector) })
}

// Plugins lists the kinds of connectors that a Kafka Connect cluster can run.
func (s *Connect) Plugins(ctx context.Context, id, connect string) ([]kafka.ConnectorPlugin, error) {
	cl, _, err := s.conns.client(ctx, id)
	if err != nil {
		return nil, err
	}
	p, err := cl.ConnectorPlugins(ctx, connect)
	return p, connectError(err)
}

// Settings describes the settings of a kind of connector.
func (s *Connect) Settings(ctx context.Context, id, connect, class string) ([]kafka.SettingDefinition, error) {
	cl, _, err := s.conns.client(ctx, id)
	if err != nil {
		return nil, err
	}
	d, err := cl.ConnectorSettings(ctx, connect, class)
	return d, connectError(err)
}

// Check says what is wrong with settings, without saving them. Set exists for
// the settings of a connector that is already there.
func (s *Connect) Check(ctx context.Context, id, connect, name string, settings []kafka.NewSetting, exists bool) ([]kafka.SettingProblem, error) {
	if err := checkConnectorName(name); err != nil && !exists {
		return nil, err
	}
	cl, c, err := s.conns.client(ctx, id)
	if err != nil {
		return nil, err
	}
	// The connector may connect to its database for this.
	if err := writable(ctx, c); err != nil {
		return nil, err
	}
	p, err := cl.CheckConnector(ctx, connect, name, settings, exists)
	return p, connectError(err)
}

// Create starts a new connector and returns it.
func (s *Connect) Create(ctx context.Context, id, connect, name string, settings []kafka.NewSetting) (Connector, error) {
	if err := checkConnectorName(name); err != nil {
		return Connector{}, err
	}
	e := &account.Event{Action: "connector.create", Target: name, Details: "On " + connect}
	for _, v := range settings {
		if strings.TrimSpace(v.Name) == "connector.class" {
			e.Details = v.Value + ", on " + connect
		}
	}
	return s.write(ctx, id, connect, name, e, 0, func(ctx context.Context, cl *kafka.Client) error {
		return cl.CreateConnector(ctx, connect, name, settings)
	}, started)
}

// Update replaces the settings of a connector and returns it.
func (s *Connect) Update(ctx context.Context, id, connect, name string, settings []kafka.NewSetting) (Connector, error) {
	e := &account.Event{Action: "connector.update", Target: name, Details: "On " + connect}
	return s.write(ctx, id, connect, name, e, restartPause, func(ctx context.Context, cl *kafka.Client) error {
		changed, err := cl.UpdateConnector(ctx, connect, name, settings)
		if len(changed) > 0 {
			e.Details = fmt.Sprintf("Changed %s, on %s", strings.Join(changed, ", "), connect)
		}
		return err
	}, started)
}

// Delete removes a connector. confirm must repeat its name.
func (s *Connect) Delete(ctx context.Context, id, connect, name, confirm string) error {
	if confirm != name {
		return &Error{Code: CodeInvalid, Field: "confirm", Message: "Type the connector name exactly to confirm."}
	}
	e := &account.Event{Action: "connector.delete", Target: name, Details: "On " + connect}
	return s.conns.write(ctx, id, e, func(ctx context.Context, cl *kafka.Client) error {
		defer s.all.drop(id)
		if err := cl.DeleteConnector(ctx, connect, name); err != nil {
			return connectError(err)
		}
		await(ctx, func(ctx context.Context) bool {
			_, err := cl.ConnectorByName(ctx, connect, name)
			return errors.Is(err, kafka.ErrNoConnector)
		})
		return nil
	})
}

func checkConnectorName(name string) error {
	msg := ""
	switch {
	case name == "":
		msg = "Give the connector a name."
	case name != strings.TrimSpace(name):
		msg = "Remove the space at the start or end of the name."
	case len(name) > 200:
		msg = "Use a name of at most 200 characters."
	case name == "." || name == ".." || strings.ContainsFunc(name, unicode.IsControl):
		msg = "Kafka Connect can't use this name. Try letters, numbers and hyphens."
	default:
		return nil
	}
	return &Error{Code: CodeInvalid, Field: "name", Message: msg}
}

// started is true once a new or changed connector has its tasks. One that is
// paused or stopped stays so.
func started(c kafka.Connector) bool {
	switch c.State {
	case kafka.ConnectorPaused, kafka.ConnectorStopped, kafka.ConnectorFailed:
		return true
	case kafka.ConnectorRunning:
		return len(c.Tasks) > 0 && settled(c, kafka.RestartConnector)
	}
	return false
}

func (s *Connect) write(ctx context.Context, id, connect, name string, e *account.Event, pause time.Duration, change func(context.Context, *kafka.Client) error, done func(kafka.Connector) bool) (Connector, error) {
	var out kafka.Connector
	err := s.conns.write(ctx, id, e, func(ctx context.Context, cl *kafka.Client) error {
		defer s.all.drop(id)
		if err := change(ctx, cl); err != nil {
			return connectError(err)
		}
		// The workers act a moment after they agreed to.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pause):
		}
		await(ctx, func(ctx context.Context) bool {
			c, err := cl.ConnectorByName(ctx, connect, name)
			return err == nil && done(c)
		})
		var err error
		if out, err = cl.ConnectorByName(ctx, connect, name); err != nil && created(e) {
			// It exists, but no worker has started it yet.
			out, err = kafka.Connector{Name: name, State: kafka.ConnectorUnassigned}, nil
		}
		return connectError(err)
	})
	return Connector{connect, out}, err
}

func created(e *account.Event) bool { return e.Action == "connector.create" }

// settled is true once the states show that an action was carried out.
func settled(c kafka.Connector, action kafka.ConnectorAction) bool {
	all := func(ok func(kafka.ConnectorState) bool) bool {
		return ok(c.State) && !slices.ContainsFunc(c.Tasks, func(t kafka.ConnectorTask) bool { return !ok(t.State) })
	}
	switch action {
	case kafka.PauseConnector:
		// A failed task stays failed.
		return all(func(s kafka.ConnectorState) bool { return s == kafka.ConnectorPaused || s == kafka.ConnectorFailed })
	case kafka.StopConnector:
		return c.State == kafka.ConnectorStopped && len(c.Tasks) == 0
	}
	return all(func(s kafka.ConnectorState) bool { return s == kafka.ConnectorRunning || s == kafka.ConnectorFailed }) &&
		(action != kafka.ResumeConnector || c.State == kafka.ConnectorFailed || len(c.Tasks) > 0)
}

func connectError(err error) error {
	if p, ok := errors.AsType[*kafka.SettingProblem](err); ok {
		return &Error{Code: CodeInvalid, Field: p.Setting, Message: p.Message}
	}
	switch p, ok := errors.AsType[*kafka.ConnectProblem](err); {
	case errors.Is(err, kafka.ErrUnknownAction):
		return &Error{Code: CodeInvalid, Message: "Use pause, resume, stop, restart or restart-failed."}
	case errors.Is(err, kafka.ErrConnectorExists) && ok:
		return &Error{Code: CodeConnectorExists, Field: "name", Message: p.Message}
	case errors.Is(err, kafka.ErrNoConnector) && ok:
		return &Error{Code: CodeConnectorNotFound, Message: p.Message}
	case ok:
		return &Error{Code: CodeConnect, Message: p.Message}
	}
	return err
}
