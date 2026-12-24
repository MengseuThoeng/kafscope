// Package cluster describes a Kafka cluster connection. It has no dependencies
// on storage, HTTP or a Kafka client, so every layer can share it.
package cluster

import (
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

type Cluster struct {
	ID               string
	Name             string
	BootstrapServers []string
	// ReadOnly rejects every change to the cluster.
	ReadOnly bool
	// Color marks the cluster in the UI, such as red for production. It may be empty.
	Color Color
	TLS   TLS
	SASL  SASL
	// SchemaRegistry is optional. It says how to read Avro and Protobuf data.
	SchemaRegistry SchemaRegistry
	// Managed clusters come from environment variables and can't be edited in the UI.
	Managed bool
}

type Color string

// colors are the names that the UI has a colour for, in light and dark.
var colors = []Color{"red", "orange", "green", "blue", "purple"}

type TLS struct {
	Enabled bool
	// SkipVerify accepts any server certificate.
	SkipVerify bool
	// CACert, ClientCert and ClientKey are PEM text.
	CACert     string
	ClientCert string
	ClientKey  string
}

type Mechanism string

const (
	NoSASL      Mechanism = ""
	Plain       Mechanism = "PLAIN"
	ScramSHA256 Mechanism = "SCRAM-SHA-256"
	ScramSHA512 Mechanism = "SCRAM-SHA-512"
)

type SASL struct {
	Mechanism Mechanism
	Username  string
	Password  string
}

// SchemaRegistry is the address of a server with Confluent's API. It uses the TLS
// settings of the cluster. Without a Username there is no login.
type SchemaRegistry struct {
	URL      string
	Username string
	Password string
}

// FieldError is a validation error for one field, named as in the API.
type FieldError struct {
	Field   string
	Message string
}

func (e *FieldError) Error() string { return e.Message }

func invalid(field, message string) error { return &FieldError{field, message} }

// Normalize trims input and drops settings that are switched off, so that
// unused secrets are never stored.
func (c *Cluster) Normalize() {
	c.Name = strings.TrimSpace(c.Name)
	c.Color = Color(strings.ToLower(strings.TrimSpace(string(c.Color))))
	var servers []string
	for _, s := range c.BootstrapServers {
		if s = strings.TrimSpace(s); s != "" && !slices.Contains(servers, s) {
			servers = append(servers, s)
		}
	}
	c.BootstrapServers = servers
	if !c.TLS.Enabled {
		c.TLS = TLS{}
	}
	if c.TLS.ClientCert == "" {
		c.TLS.ClientKey = ""
	}
	if c.SASL.Mechanism == NoSASL {
		c.SASL = SASL{}
	}
	r := &c.SchemaRegistry
	r.URL = strings.TrimRight(strings.TrimSpace(r.URL), "/")
	if r.Username = strings.TrimSpace(r.Username); r.Username == "" {
		r.Password = ""
	}
	if r.URL == "" {
		*r = SchemaRegistry{}
	}
}

// ValidateConnection checks everything needed to connect. Call Normalize first.
func (c *Cluster) ValidateConnection() error {
	if len(c.BootstrapServers) == 0 {
		return invalid("bootstrapServers", "Enter at least one server, such as localhost:9092.")
	}
	for _, s := range c.BootstrapServers {
		host, port, err := net.SplitHostPort(s)
		n, portErr := strconv.Atoi(port)
		if err != nil || host == "" || portErr != nil || n < 1 || n > 65535 || strings.ContainsAny(host, "/ @") {
			return invalid("bootstrapServers", `"`+s+`" is not a valid server. Use host:port, such as localhost:9092.`)
		}
	}

	switch c.SASL.Mechanism {
	case NoSASL:
	case Plain, ScramSHA256, ScramSHA512:
		if c.SASL.Username == "" {
			return invalid("sasl.username", "Enter a username.")
		}
		if c.SASL.Password == "" {
			return invalid("sasl.password", "Enter a password.")
		}
	default:
		return invalid("sasl.mechanism", "Choose PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512.")
	}

	if c.TLS.CACert != "" && !x509.NewCertPool().AppendCertsFromPEM([]byte(c.TLS.CACert)) {
		return invalid("tls.caCert", "This is not a PEM certificate. It should start with -----BEGIN CERTIFICATE-----.")
	}
	if c.TLS.ClientCert != "" {
		if c.TLS.ClientKey == "" {
			return invalid("tls.clientKey", "Enter the private key for the client certificate.")
		}
		if _, err := tls.X509KeyPair([]byte(c.TLS.ClientCert), []byte(c.TLS.ClientKey)); err != nil {
			return invalid("tls.clientCert", "The client certificate and key are not a valid PEM pair.")
		}
	}
	return c.SchemaRegistry.validate()
}

func (r SchemaRegistry) validate() error {
	if r.URL == "" {
		return nil
	}
	u, err := url.Parse(r.URL)
	switch {
	case err != nil, u.Scheme != "http" && u.Scheme != "https", u.Hostname() == "", u.RawQuery != "", u.Fragment != "":
		return invalid("schemaRegistry.url", "Enter an address such as http://localhost:8081.")
	case u.User != nil:
		// The address is shown in the UI, so it must not hold a password.
		return invalid("schemaRegistry.url", "Leave the login out of the address, and use the fields for the username and password.")
	case r.Username != "" && r.Password == "":
		return invalid("schemaRegistry.password", "Enter a password.")
	}
	return nil
}

// Validate checks the whole cluster. Call Normalize first.
func (c *Cluster) Validate() error {
	if c.Name == "" {
		return invalid("name", "Enter a name.")
	}
	if utf8.RuneCountInString(c.Name) > 60 {
		return invalid("name", "Use a name of 60 characters or fewer.")
	}
	if c.Color != "" && !slices.Contains(colors, c.Color) {
		return invalid("color", "Choose red, orange, green, blue or purple as the color.")
	}
	return c.ValidateConnection()
}
