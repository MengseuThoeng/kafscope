// Package alert has the types for consumer lag over time and its alerts, and
// sends notifications.
package alert

import (
	"regexp"
	"strings"
	"time"
)

// Sample is how far behind a group is in a topic, or in all of them if Topic is
// empty.
type Sample struct {
	Group string
	Topic string
	Lag   int64
}

// Point is the highest lag in the time that starts at Time.
type Point struct {
	Time time.Time
	Lag  int64
}

// Rule fires for a group that is more than Lag messages behind for Minutes.
type Rule struct {
	ID        string
	ClusterID string
	// Group is a name in which * stands for any text.
	Group   string
	Lag     int64
	Minutes int
}

// Matcher returns whether a group name fits the rule.
func (r Rule) Matcher() func(string) bool {
	if !strings.Contains(r.Group, "*") {
		return func(name string) bool { return name == r.Group }
	}
	parts := strings.Split(r.Group, "*")
	for i := range parts {
		parts[i] = regexp.QuoteMeta(parts[i])
	}
	return regexp.MustCompile(`(?s)^` + strings.Join(parts, ".*") + `$`).MatchString
}

// Alert is a rule that fired for one group.
type Alert struct {
	ID        int64
	RuleID    string
	ClusterID string
	Group     string
	// Limit and Minutes are those of the rule when it fired.
	Limit   int64
	Minutes int
	// Lag is the last known one, Peak the highest.
	Lag     int64
	Peak    int64
	Started time.Time
	// Ended is zero while it is firing.
	Ended time.Time
}

// Notice tells about the start or the end of an alert.
type Notice struct {
	Alert
	ClusterName string
	// End is false for the start.
	End bool
}
