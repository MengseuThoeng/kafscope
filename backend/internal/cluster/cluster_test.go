package cluster

import (
	"errors"
	"strings"
	"testing"
)

func TestValidate(t *testing.T) {
	base := func() Cluster { return Cluster{Name: "Local", BootstrapServers: []string{"localhost:9092"}} }
	for name, tc := range map[string]struct {
		change func(*Cluster)
		field  string
	}{
		"valid":                 {func(*Cluster) {}, ""},
		"ipv6":                  {func(c *Cluster) { c.BootstrapServers = []string{"[::1]:9092"} }, ""},
		"no name":               {func(c *Cluster) { c.Name = "  " }, "name"},
		"long name":             {func(c *Cluster) { c.Name = strings.Repeat("é", 61) }, "name"},
		"no servers":            {func(c *Cluster) { c.BootstrapServers = []string{" "} }, "bootstrapServers"},
		"no port":               {func(c *Cluster) { c.BootstrapServers = []string{"kafka"} }, "bootstrapServers"},
		"bad port":              {func(c *Cluster) { c.BootstrapServers = []string{"kafka:99999"} }, "bootstrapServers"},
		"url":                   {func(c *Cluster) { c.BootstrapServers = []string{"http://kafka:9092"} }, "bootstrapServers"},
		"no username":           {func(c *Cluster) { c.SASL = SASL{Mechanism: Plain, Password: "x"} }, "sasl.username"},
		"no password":           {func(c *Cluster) { c.SASL = SASL{Mechanism: Plain, Username: "x"} }, "sasl.password"},
		"unknown login":         {func(c *Cluster) { c.SASL = SASL{Mechanism: "GSSAPI"} }, "sasl.mechanism"},
		"bad CA":                {func(c *Cluster) { c.TLS = TLS{Enabled: true, CACert: "x"} }, "tls.caCert"},
		"cert without key":      {func(c *Cluster) { c.TLS = TLS{Enabled: true, ClientCert: "x"} }, "tls.clientKey"},
		"registry":              {func(c *Cluster) { c.SchemaRegistry = SchemaRegistry{URL: " https://sr:8081/api/ "} }, ""},
		"registry no scheme":    {func(c *Cluster) { c.SchemaRegistry.URL = "sr:8081" }, "schemaRegistry.url"},
		"registry other scheme": {func(c *Cluster) { c.SchemaRegistry.URL = "file:///etc" }, "schemaRegistry.url"},
		"registry login in URL": {func(c *Cluster) { c.SchemaRegistry.URL = "http://a:b@sr" }, "schemaRegistry.url"},
		"connect":               {func(c *Cluster) { c.Connect = []Connect{{URL: "http://a:8083/"}, {URL: "http://b:8083"}} }, ""},
		"connect no address":    {func(c *Cluster) { c.Connect = []Connect{{URL: "http://a"}, {Name: "b"}} }, "connect.1.url"},
		"connect login in URL":  {func(c *Cluster) { c.Connect = []Connect{{URL: "http://a:b@c"}} }, "connect.0.url"},
		"connect no password":   {func(c *Cluster) { c.Connect = []Connect{{URL: "http://a", Username: "u"}} }, "connect.0.password"},
		"connect same name":     {func(c *Cluster) { c.Connect = []Connect{{URL: "http://a"}, {Name: "A", URL: "http://b"}} }, "connect.1.name"},
		"connect too many":      {func(c *Cluster) { c.Connect = make([]Connect, 21) }, "connect"},
		"registry no password":  {func(c *Cluster) { c.SchemaRegistry = SchemaRegistry{URL: "http://sr", Username: "a"} }, "schemaRegistry.password"},
		"bad cert pair":         {func(c *Cluster) { c.TLS = TLS{Enabled: true, ClientCert: "x", ClientKey: "y"} }, "tls.clientCert"},
	} {
		t.Run(name, func(t *testing.T) {
			c := base()
			tc.change(&c)
			c.Normalize()
			err := c.Validate()
			var fe *FieldError
			if tc.field == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if !errors.As(err, &fe) || fe.Field != tc.field {
				t.Fatalf("want error on %s, got %v", tc.field, err)
			}
		})
	}
}

func TestNormalizeDropsUnusedSecrets(t *testing.T) {
	c := Cluster{
		BootstrapServers: []string{" a:1", "a:1", ""},
		TLS:              TLS{ClientKey: "secret"},
		SASL:             SASL{Password: "secret"},
	}
	c.Normalize()
	if len(c.BootstrapServers) != 1 || c.TLS.ClientKey != "" || c.SASL.Password != "" {
		t.Fatalf("got %+v", c)
	}
}
