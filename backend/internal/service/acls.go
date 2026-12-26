package service

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"unicode"

	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/MengseuThoeng/kafscope/backend/internal/account"
	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
)

const (
	maxACLRules = 20
	everyone    = "User:*"
	// clusterResource is the only name that a CLUSTER resource can have.
	clusterResource = "kafka-cluster"
)

// aclOperations are the operations that Kafka uses on each resource. Kafka also
// takes others, but never asks for them. Kafscope only adds these resources.
var aclOperations = map[string][]string{
	"TOPIC":            {"ALL", "READ", "WRITE", "CREATE", "DELETE", "ALTER", "DESCRIBE", "DESCRIBE_CONFIGS", "ALTER_CONFIGS"},
	"GROUP":            {"ALL", "READ", "DELETE", "DESCRIBE", "DESCRIBE_CONFIGS", "ALTER_CONFIGS"},
	"TRANSACTIONAL_ID": {"ALL", "WRITE", "DESCRIBE"},
	"CLUSTER":          {"ALL", "CREATE", "ALTER", "DESCRIBE", "CLUSTER_ACTION", "DESCRIBE_CONFIGS", "ALTER_CONFIGS", "IDEMPOTENT_WRITE"},
}

// ACLs reads and changes who may do what in a Kafka cluster.
type ACLs struct {
	conns *Connections
	all   *cache[[]kafka.ACL]
}

func NewACLs(conns *Connections) *ACLs {
	s := &ACLs{conns: conns, all: newCache[[]kafka.ACL](snapshotTTL, requestTimeout)}
	conns.clusters.OnChange(s.all.drop)
	return s
}

// ACLRule is all ACLs that only differ in their operation.
type ACLRule struct {
	Principal  string
	Allow      bool
	Resource   string
	Name       string
	Pattern    string
	Host       string
	Operations []string
}

type ACLQuery struct {
	// Search matches any part of the principal, resource name or host, ignoring case.
	Search string
	// Resource is a type such as TOPIC, or empty for all.
	Resource string
	// Name keeps the rules that count for this one topic or group, also those
	// for a part of its name or for all. It needs Resource.
	Name string
	// Sort is "principal" or "resource", with a "-" in front for the other direction.
	Sort     string
	Page     int
	PageSize int
}

type ACLPage struct {
	// Off is true if the cluster does not check permissions at all.
	Off      bool
	Rules    []ACLRule
	Total    int
	Page     int
	PageSize int
}

// ACLCheck says what a change would do.
type ACLCheck struct {
	// Total counts the ACLs of the change, and Existing those that exist now.
	Total    int
	Existing int
	Warnings []string
}

func (s *ACLs) read(ctx context.Context, id string) ([]kafka.ACL, cluster.Cluster, error) {
	cl, c, err := s.conns.client(ctx, id)
	if err != nil {
		return nil, c, err
	}
	all, err := s.all.get(ctx, id, cl.ACLs)
	return all, c, s.conns.explain(ctx, c, aclError(err, "DESCRIBE"))
}

func (s *ACLs) List(ctx context.Context, id string, q ACLQuery) (ACLPage, error) {
	p := ACLPage{PageSize: defaultPageSize, Page: 1}
	if q.PageSize > 0 {
		p.PageSize = min(q.PageSize, maxPageSize)
	}
	all, _, err := s.read(ctx, id)
	if e, ok := errors.AsType[*Error](err); ok && e.Code == CodeACLsOff {
		p.Off = true
		return p, nil
	} else if err != nil {
		return p, err
	}
	search := strings.ToLower(strings.TrimSpace(q.Search))
	rules := slices.DeleteFunc(groupACLs(all), func(r ACLRule) bool {
		switch {
		case q.Resource != "" && r.Resource != q.Resource, q.Name != "" && !r.covers("LITERAL", q.Name):
			return true
		}
		return !strings.Contains(strings.ToLower(r.Principal), search) &&
			!strings.Contains(strings.ToLower(r.Name), search) && !strings.Contains(r.Host, search)
	})
	sort, descending := strings.CutPrefix(q.Sort, "-")
	slices.SortFunc(rules, func(a, b ACLRule) int {
		n := 0
		if sort == "resource" {
			n = compareResource(a, b)
		} else {
			n = compareText(a.Principal, b.Principal)
		}
		if descending {
			n = -n
		}
		return cmp.Or(n, compareRules(a, b))
	})
	p.Total = len(rules)
	p.Page = min(max(1, q.Page), max(1, (p.Total+p.PageSize-1)/p.PageSize))
	from := (p.Page - 1) * p.PageSize
	p.Rules = rules[from:min(from+p.PageSize, p.Total)]
	return p, nil
}

// Check says what adding or removing the rules would do, and changes nothing.
func (s *ACLs) Check(ctx context.Context, id string, rules []ACLRule, remove bool) (ACLCheck, error) {
	if err := checkRules(rules, remove); err != nil {
		return ACLCheck{}, err
	}
	if err := s.admin(ctx, id); err != nil {
		return ACLCheck{}, err
	}
	s.all.drop(id) // a decision needs the current state
	all, c, err := s.read(ctx, id)
	if err != nil {
		return ACLCheck{}, err
	}
	changed := expand(rules)
	out := ACLCheck{Total: len(changed)}
	for _, a := range changed {
		if slices.Contains(all, a) {
			out.Existing++
		}
	}
	own := ""
	if c.SASL.Mechanism != cluster.NoSASL {
		own = "User:" + c.SASL.Username
	}
	left := groupACLs(slices.DeleteFunc(slices.Clone(all), func(a kafka.ACL) bool { return remove && slices.Contains(changed, a) }))
	var seen []string
	warn := func(format string, args ...any) {
		if msg := fmt.Sprintf(format, args...); !slices.Contains(seen, msg) {
			seen = append(seen, msg)
		}
	}
	for _, r := range rules {
		covered := slices.ContainsFunc(left, func(o ACLRule) bool { return o.Resource == r.Resource && o.covers(r.Pattern, r.Name) })
		switch {
		case !remove && !r.Allow && r.Principal == everyone:
			warn("This denies everyone, also users that another rule allows. Only Kafka's super users are not affected.")
		case own != "" && r.Allow == remove && (r.Principal == own || r.Principal == everyone):
			warn("Kafscope signs in to this cluster as %s, so it may lose access too.", c.SASL.Username)
		}
		if covered {
			continue
		}
		if remove {
			warn("These are the last permissions for %s. Kafka then refuses everyone who is not a super user, or lets everyone in if allow.everyone.if.no.acl.found is on.", r.resource())
		} else {
			warn("There are no permissions for %s yet. If Kafka lets everyone in until there are some (allow.everyone.if.no.acl.found), this shuts out everyone else.", r.resource())
		}
	}
	out.Warnings = seen
	return out, nil
}

// Add adds the rules. ACLs that exist already stay as they are.
func (s *ACLs) Add(ctx context.Context, id string, rules []ACLRule) error {
	return s.change(ctx, id, "acl.add", rules, false, func(ctx context.Context, cl *kafka.Client, acls []kafka.ACL) error {
		return cl.AddACLs(ctx, acls)
	})
}

// Remove removes the rules. It is fine if some are gone already.
func (s *ACLs) Remove(ctx context.Context, id string, rules []ACLRule) error {
	return s.change(ctx, id, "acl.remove", rules, true, func(ctx context.Context, cl *kafka.Client, acls []kafka.ACL) error {
		_, err := cl.DeleteACLs(ctx, acls)
		return err
	})
}

func (s *ACLs) change(ctx context.Context, id, action string, rules []ACLRule, remove bool, f func(context.Context, *kafka.Client, []kafka.ACL) error) error {
	if err := checkRules(rules, remove); err != nil {
		return err
	}
	if err := s.admin(ctx, id); err != nil {
		return err
	}
	var principals, details []string
	for _, r := range rules {
		principals = append(principals, r.Principal)
		details = append(details, r.String())
	}
	slices.Sort(principals)
	e := &account.Event{Action: action, Target: strings.Join(slices.Compact(principals), ", "), Details: strings.Join(details, "; ")}
	acls := expand(rules)
	return s.conns.write(ctx, id, e, func(ctx context.Context, cl *kafka.Client) error {
		defer s.all.drop(id)
		if err := f(ctx, cl, acls); err != nil {
			return aclError(err, "ALTER")
		}
		await(ctx, func(ctx context.Context) bool {
			now, err := cl.ACLs(ctx)
			return err == nil && !slices.ContainsFunc(acls, func(a kafka.ACL) bool { return slices.Contains(now, a) == remove })
		})
		return nil
	})
}

// admin refuses everyone else: whoever changes ACLs can give any application
// access to the data, so this is like managing users.
func (s *ACLs) admin(ctx context.Context, id string) error {
	if _, err := s.conns.clusters.Get(ctx, id); err != nil {
		return err
	}
	if !roleOn(ctx, id).Includes(account.Admin) {
		return NeedsRole(account.Admin, false)
	}
	return nil
}

func groupACLs(acls []kafka.ACL) []ACLRule {
	var out []ACLRule
	at := map[kafka.ACL]int{}
	for _, a := range acls {
		key := a
		key.Operation = ""
		i, ok := at[key]
		if !ok {
			i = len(out)
			at[key] = i
			out = append(out, ACLRule{Principal: a.Principal, Allow: a.Allow, Resource: a.Resource, Name: a.Name, Pattern: a.Pattern, Host: a.Host})
		}
		if !slices.Contains(out[i].Operations, a.Operation) {
			out[i].Operations = append(out[i].Operations, a.Operation)
		}
	}
	for _, r := range out {
		known := aclOperations[r.Resource]
		slices.SortFunc(r.Operations, func(a, b string) int {
			return cmp.Or(cmp.Compare(slices.Index(known, a), slices.Index(known, b)), strings.Compare(a, b))
		})
	}
	return out
}

func expand(rules []ACLRule) []kafka.ACL {
	var out []kafka.ACL
	for _, r := range rules {
		for _, op := range r.Operations {
			a := kafka.ACL{Principal: r.Principal, Host: r.Host, Resource: r.Resource, Name: r.Name, Pattern: r.Pattern, Operation: op, Allow: r.Allow}
			if !slices.Contains(out, a) {
				out = append(out, a)
			}
		}
	}
	return out
}

// covers reports whether the rule counts for a name, or for all names that
// start with it if pattern is PREFIXED.
func (r ACLRule) covers(pattern, name string) bool {
	if r.Pattern == "PREFIXED" {
		return strings.HasPrefix(name, r.Name)
	}
	return r.Name == "*" || pattern == "LITERAL" && r.Name == name
}

func kindOf(resource string) string {
	switch resource {
	case "GROUP":
		return "consumer group"
	case "TRANSACTIONAL_ID":
		return "transactional ID"
	}
	return strings.ToLower(strings.ReplaceAll(resource, "_", " "))
}

func (r ACLRule) resource() string {
	kind := kindOf(r.Resource)
	switch {
	case r.Resource == "CLUSTER":
		return "the cluster"
	case r.Pattern == "PREFIXED":
		return fmt.Sprintf("every %s that starts with %s", kind, r.Name)
	case r.Name == "*":
		return "every " + kind
	}
	return "the " + kind + " " + r.Name
}

// String is for the audit log.
func (r ACLRule) String() string {
	verb := "Deny"
	if r.Allow {
		verb = "Allow"
	}
	out := fmt.Sprintf("%s %s on %s", verb, strings.Join(r.Operations, ", "), r.resource())
	if r.Host != "*" {
		out += " from " + r.Host
	}
	return out
}

func compareText(a, b string) int {
	return cmp.Or(strings.Compare(strings.ToLower(a), strings.ToLower(b)), strings.Compare(a, b))
}

func compareResource(a, b ACLRule) int {
	return cmp.Or(strings.Compare(a.Resource, b.Resource), compareText(a.Name, b.Name), strings.Compare(a.Pattern, b.Pattern))
}

// compareRules is a full order, so that pages don't overlap.
func compareRules(a, b ACLRule) int {
	n := cmp.Or(compareText(a.Principal, b.Principal), compareResource(a, b), strings.Compare(a.Host, b.Host))
	if n == 0 && a.Allow != b.Allow {
		if a.Allow {
			return 1
		}
		return -1
	}
	return n
}

// checkRules finds mistakes that Kafka takes without a word, and that then never
// match. For removing they are fine, because such rules must be removable.
func checkRules(rules []ACLRule, remove bool) error {
	invalid := func(field, message string) error {
		return &Error{Code: CodeInvalid, Field: field, Message: message}
	}
	if len(rules) == 0 || len(rules) > maxACLRules {
		return invalid("rules", fmt.Sprintf("Give between 1 and %d permissions.", maxACLRules))
	}
	for _, r := range rules {
		if len(r.Operations) == 0 || len(r.Operations) > 20 {
			return invalid("operations", "Choose at least one operation.")
		}
		if remove {
			continue
		}
		kind, user, _ := strings.Cut(r.Principal, ":")
		operations, known := aclOperations[r.Resource]
		switch {
		case kind == "" || user == "":
			return invalid("principal", "Enter the user, such as orders-app.")
		case badName(r.Principal):
			return invalid("principal", "Remove the spaces around the user, and use at most 1,000 characters.")
		case user != "*" && strings.HasSuffix(user, "*"):
			return invalid("principal", "Kafka can't match a part of a user name. Enter one full name, or only * for everyone.")
		case !known:
			return invalid("resource", "Choose a topic, consumer group, transactional ID or the cluster.")
		case r.Pattern != "LITERAL" && r.Pattern != "PREFIXED":
			return invalid("pattern", "Choose whether the name is complete or only its start.")
		case r.Resource == "CLUSTER" && (r.Name != clusterResource || r.Pattern != "LITERAL"):
			return invalid("name", "The cluster is always named "+clusterResource+".")
		case r.Name == "":
			return invalid("name", fmt.Sprintf("Enter the name of the %s, or * for all.", kindOf(r.Resource)))
		case badName(r.Name):
			return invalid("name", fmt.Sprintf("Remove the spaces around the name of the %s, and use at most 1,000 characters.", kindOf(r.Resource)))
		case strings.HasSuffix(r.Name, "*") && (r.Name != "*" || r.Pattern == "PREFIXED"):
			return invalid("name", fmt.Sprintf("Kafka takes the * as a normal character in the name of a %s. Choose “Starts with” and leave it out, or enter only * for all.", kindOf(r.Resource)))
		}
		if r.Host != "*" {
			if ip, err := netip.ParseAddr(r.Host); err != nil || ip.Zone() != "" {
				return invalid("host", "Enter one IP address, or * for all. Kafka does not look up host names.")
			}
		}
		for _, op := range r.Operations {
			if !slices.Contains(operations, op) {
				return invalid("operations", fmt.Sprintf("Kafka does not use %s on %s.", op, r.resource()))
			}
		}
	}
	return nil
}

func badName(s string) bool {
	return s != strings.TrimSpace(s) || len(s) > 1000 || strings.ContainsFunc(s, unicode.IsControl)
}

// aclError explains failures. needs is the operation on the cluster that
// Kafscope's own user has to have.
func aclError(err error, needs string) error {
	switch {
	case errors.Is(err, kerr.SecurityDisabled):
		return &Error{Code: CodeACLsOff, Message: "This cluster does not check permissions, because it has no authorizer."}
	case errors.Is(err, kerr.ClusterAuthorizationFailed):
		return &Error{Code: CodeKafka, Message: fmt.Sprintf("The Kafka user of this connection is not allowed to do that. It needs %s on the cluster.", needs)}
	case errors.Is(err, kafka.ErrUnknownACL):
		return &Error{Code: CodeInvalid, Message: "Kafscope does not know a part of this permission. Use Kafka's own tools for it."}
	}
	return err
}
