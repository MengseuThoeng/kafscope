package kafka

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"syscall"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
)

// ConnectError says why a cluster can't be used and what to do about it.
type ConnectError struct {
	// Message can be shown to the user.
	Message string
	Err     error
}

func (e *ConnectError) Error() string { return e.Message }
func (e *ConnectError) Unwrap() error { return e.Err }

func explainDial(addrs []string, err error) error {
	msg := fmt.Sprintf("Can't connect to %s: %s.", addrs[0], reason(err))
	if n := len(addrs); n > 1 {
		msg = fmt.Sprintf("None of the %d servers could be reached. %s: %s.", n, addrs[0], reason(err))
	}
	if host, port, splitErr := net.SplitHostPort(addrs[0]); splitErr == nil && isLoopback(host) && inContainer() {
		msg += fmt.Sprintf(" Kafscope runs in a container, where %s is the container itself. For Kafka on your computer, try host.docker.internal:%s.", host, port)
	}
	return &ConnectError{Message: msg, Err: err}
}

func explainRequest(c cluster.Cluster, addr string, err error) error {
	msg := fmt.Sprintf("Connected to %s, but Kafka did not answer: %s.", addr, reason(err))
	_, closed := errors.AsType[*kgo.ErrFirstReadEOF](err)
	closed = closed || errors.Is(err, io.EOF)
	switch {
	case errors.Is(err, kerr.SaslAuthenticationFailed):
		msg = "Kafka rejected the login. Check the username, password and mechanism."
	case errors.Is(err, kerr.UnsupportedSaslMechanism), errors.Is(err, kerr.IllegalSaslState):
		msg = fmt.Sprintf("Kafka does not accept %s logins on %s. Choose another mechanism, or no login.", c.SASL.Mechanism, addr)
	case errors.Is(err, kerr.ClusterAuthorizationFailed):
		msg = "The login works, but this user is not allowed to read cluster information."
	case closed && !c.TLS.Enabled && c.SASL.Mechanism == cluster.NoSASL:
		msg = fmt.Sprintf("%s closed the connection. It probably needs TLS or a login.", addr)
	case closed && !c.TLS.Enabled:
		msg = fmt.Sprintf("%s closed the connection. It probably needs TLS.", addr)
	case closed:
		msg = fmt.Sprintf("%s closed the connection. Check the login settings.", addr)
	}
	return &ConnectError{Message: msg, Err: err}
}

// explainAdvertised covers the most common Kafka setup mistake: the first
// connection works, then the broker sends an address that does not.
func explainAdvertised(bootstrap string, b kadm.BrokerDetail, err error) string {
	msg := fmt.Sprintf("Connected to %s, but broker %d tells clients to use %s, and Kafscope can't use that address: %s.",
		bootstrap, b.NodeID, brokerAddr(b), reason(err))
	if isLoopback(b.Host) && inContainer() {
		return msg + fmt.Sprintf(" Kafscope runs in a container, where %s is the container itself. Set advertised.listeners on the broker to an address that containers can reach, such as host.docker.internal:%d.", b.Host, b.Port)
	}
	return msg + " Check advertised.listeners on the broker."
}

// Answered is true if err is an answer from Kafka, not a connection problem.
func Answered(err error) bool {
	_, ok := errors.AsType[*kerr.Error](err)
	_, denied := errors.AsType[*kadm.AuthError](err)
	return ok || denied
}

// Explain describes a failed request for the user.
func Explain(err error) string {
	if _, denied := errors.AsType[*kadm.AuthError](err); denied {
		return "This cluster's user is not allowed to do that."
	}
	ke, ok := errors.AsType[*kerr.Error](err)
	switch {
	case !ok:
		return "Kafka did not answer: " + reason(err) + "."
	case errors.Is(ke, kerr.ClusterAuthorizationFailed), errors.Is(ke, kerr.TopicAuthorizationFailed), errors.Is(ke, kerr.GroupAuthorizationFailed):
		return "This cluster's user is not allowed to do that."
	}
	if re, ok := errors.AsType[*RequestError](err); ok {
		return "Kafka refused the request: " + strings.TrimSuffix(re.Message, ".") + "."
	}
	return "Kafka refused the request: " + strings.TrimSuffix(ke.Description, ".") + "."
}

// reason turns a low-level error into a few plain words.
func reason(err error) string {
	var (
		dns       *net.DNSError
		unknownCA x509.UnknownAuthorityError
		hostname  x509.HostnameError
		invalid   x509.CertificateInvalidError
		record    tls.RecordHeaderError
		alert     tls.AlertError
		netErr    net.Error
	)
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded), errors.As(err, &netErr) && netErr.Timeout():
		return "it did not answer in time"
	case errors.As(err, &dns):
		return "the host name can't be found"
	// Windows uses its own error number, so this also looks at the text.
	case errors.Is(err, syscall.ECONNREFUSED), strings.Contains(err.Error(), "refused"):
		return "the connection was refused, so nothing is listening there"
	case errors.As(err, &unknownCA):
		return "its certificate is signed by an unknown authority, so add its CA certificate"
	case errors.As(err, &hostname):
		return "its certificate is for a different host name"
	case errors.As(err, &invalid):
		return "its certificate is not valid (" + invalid.Error() + ")"
	case errors.As(err, &record):
		return "it does not use TLS"
	case errors.As(err, &alert):
		return "it refused the TLS connection (" + alert.Error() + ")"
	case errors.Is(err, io.EOF), errors.Is(err, syscall.ECONNRESET):
		return "it closed the connection"
	}
	return strings.TrimSuffix(err.Error(), ".")
}
