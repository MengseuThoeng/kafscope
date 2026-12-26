// Package account has the types for who uses Kafscope and what they did.
package account

import (
	"maps"
	"time"
)

type Role string

const (
	// NoAccess sees nothing.
	NoAccess Role = "none"
	// Viewer reads everything in the clusters, including messages.
	Viewer Role = "viewer"
	// Editor also changes things inside the clusters.
	Editor Role = "editor"
	// Admin also manages cluster connections, users and the audit log.
	Admin Role = "admin"
)

var rank = map[Role]int{NoAccess: 0, Viewer: 1, Editor: 2, Admin: 3}

func (r Role) Valid() bool {
	_, ok := rank[r]
	return ok
}

// Includes reports whether r may do everything that other may.
func (r Role) Includes(other Role) bool { return rank[other] > 0 && rank[r] >= rank[other] }

type User struct {
	ID   string
	Name string
	// Role is for all clusters that are not in Clusters.
	Role Role
	// Clusters has the roles on single clusters, by their ID. An admin has none,
	// and none of them is Admin.
	Clusters map[string]Role
	// SSO identifies someone who signs in with single sign-on. It is empty for
	// accounts with a password.
	SSO string
	// LastSeen is zero for a user without an open session.
	LastSeen time.Time
}

// On returns the role of the user on one cluster.
func (u User) On(clusterID string) Role {
	if r, ok := u.Clusters[clusterID]; ok && u.Role != Admin {
		return r
	}
	return u.Role
}

// SameAccess reports whether both users may do the same.
func (u User) SameAccess(other User) bool {
	return u.Role == other.Role && maps.Equal(u.Clusters, other.Clusters)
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
