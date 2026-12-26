package kafka

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// ACL allows or denies one operation. The names are those of Kafka, such as
// TOPIC, PREFIXED and DESCRIBE_CONFIGS, or UNKNOWN for what is newer than Kafscope.
type ACL struct {
	Principal string
	Host      string
	Resource  string
	Name      string
	Pattern   string
	Operation string
	Allow     bool
}

// ErrUnknownACL is for names that Kafka or Kafscope does not know.
var ErrUnknownACL = errors.New("unknown name in an ACL")

// aclCodes are the numbers of an ACL in requests.
type aclCodes struct {
	resource   kmsg.ACLResourceType
	pattern    kmsg.ACLResourcePatternType
	operation  kmsg.ACLOperation
	permission kmsg.ACLPermissionType
}

func (a ACL) codes() (aclCodes, error) {
	c := aclCodes{permission: kmsg.ACLPermissionTypeDeny}
	if a.Allow {
		c.permission = kmsg.ACLPermissionTypeAllow
	}
	var err1, err2, err3 error
	c.resource, err1 = kmsg.ParseACLResourceType(a.Resource)
	c.pattern, err2 = kmsg.ParseACLResourcePatternType(a.Pattern)
	c.operation, err3 = kmsg.ParseACLOperation(a.Operation)
	switch {
	case errors.Join(err1, err2, err3) != nil:
		return c, ErrUnknownACL
	// ANY and MATCH are only for searching. In a deletion they would hit more
	// than this one ACL.
	case c.resource <= kmsg.ACLResourceTypeAny, c.operation <= kmsg.ACLOperationAny,
		c.pattern != kmsg.ACLResourcePatternTypeLiteral && c.pattern != kmsg.ACLResourcePatternTypePrefixed:
		return c, ErrUnknownACL
	}
	return c, nil
}

// ACLs returns all ACLs of the cluster.
func (c *Client) ACLs(ctx context.Context) ([]ACL, error) {
	req := kmsg.NewPtrDescribeACLsRequest()
	req.ResourceType = kmsg.ACLResourceTypeAny
	req.ResourcePatternType = kmsg.ACLResourcePatternTypeAny
	req.Operation = kmsg.ACLOperationAny
	req.PermissionType = kmsg.ACLPermissionTypeAny
	resp, err := req.RequestWith(ctx, c.kgo)
	if err != nil {
		return nil, err
	}
	if err := aclError(resp.ErrorCode, resp.ErrorMessage); err != nil {
		return nil, err
	}
	var out []ACL
	for _, r := range resp.Resources {
		for _, a := range r.ACLs {
			out = append(out, ACL{
				Principal: a.Principal, Host: a.Host, Resource: r.ResourceType.String(), Name: r.ResourceName,
				Pattern: r.ResourcePatternType.String(), Operation: a.Operation.String(),
				Allow: a.PermissionType == kmsg.ACLPermissionTypeAllow,
			})
		}
	}
	return out, nil
}

// AddACLs adds ACLs. Kafka ignores those that exist already.
func (c *Client) AddACLs(ctx context.Context, acls []ACL) error {
	req := kmsg.NewPtrCreateACLsRequest()
	for _, a := range acls {
		codes, err := a.codes()
		if err != nil {
			return err
		}
		n := kmsg.NewCreateACLsRequestCreation()
		n.ResourceType, n.ResourceName, n.ResourcePatternType = codes.resource, a.Name, codes.pattern
		n.Principal, n.Host, n.Operation, n.PermissionType = a.Principal, a.Host, codes.operation, codes.permission
		req.Creations = append(req.Creations, n)
	}
	resp, err := req.RequestWith(ctx, c.kgo)
	if err != nil {
		return err
	}
	if len(resp.Results) != len(acls) {
		return fmt.Errorf("asked for %d ACLs, but Kafka answered for %d", len(acls), len(resp.Results))
	}
	for _, r := range resp.Results {
		if err := aclError(r.ErrorCode, r.ErrorMessage); err != nil {
			return err
		}
	}
	return nil
}

// DeleteACLs deletes exactly these ACLs and returns how many there were.
func (c *Client) DeleteACLs(ctx context.Context, acls []ACL) (int, error) {
	req := kmsg.NewPtrDeleteACLsRequest()
	for _, a := range acls {
		codes, err := a.codes()
		if err != nil {
			return 0, err
		}
		f := kmsg.NewDeleteACLsRequestFilter()
		f.ResourceType, f.ResourceName, f.ResourcePatternType = codes.resource, &a.Name, codes.pattern
		f.Principal, f.Host, f.Operation, f.PermissionType = &a.Principal, &a.Host, codes.operation, codes.permission
		req.Filters = append(req.Filters, f)
	}
	resp, err := req.RequestWith(ctx, c.kgo)
	if err != nil {
		return 0, err
	}
	deleted := 0
	for _, r := range resp.Results {
		if resultErr := aclError(r.ErrorCode, r.ErrorMessage); resultErr != nil {
			err = resultErr
		}
		for _, m := range r.MatchingACLs {
			if matchErr := aclError(m.ErrorCode, m.ErrorMessage); matchErr != nil {
				err = matchErr
			} else {
				deleted++
			}
		}
	}
	return deleted, err
}

func aclError(code int16, message *string) error {
	err := kerr.ErrorForCode(code)
	if err == nil || message == nil || *message == "" {
		return err
	}
	return &RequestError{err, *message}
}
