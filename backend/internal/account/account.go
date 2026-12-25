// Package account has the types for who uses Kafscope and what they did.
package account

import "time"

type Role string

const (
	// Viewer reads everything in the clusters, including messages.
	Viewer Role = "viewer"
	// Editor also changes things inside the clusters.
	Editor Role = "editor"
	// Admin also manages cluster connections, users and the audit log.
	Admin Role = "admin"
)

var rank = map[Role]int{Viewer: 1, Editor: 2, Admin: 3}

func (r Role) Valid() bool { return rank[r] > 0 }

// Includes reports whether r may do everything that other may.
func (r Role) Includes(other Role) bool { return other.Valid() && rank[r] >= rank[other] }

type User struct {
	ID   string
	Name string
	Role Role
	// LastSeen is zero for a user without an open session.
	LastSeen time.Time
}

// Event is one entry of the audit log.
type Event struct {
	ID   int64
	Time time.Time
	// User is empty if login was off.
	User string
	// Action is stable, such as "topic.delete".
	Action      string
	ClusterID   string
	ClusterName string
	// Target is what was changed, such as the name of a topic.
	Target  string
	Details string
	// Error is empty if it worked.
	Error string
}
