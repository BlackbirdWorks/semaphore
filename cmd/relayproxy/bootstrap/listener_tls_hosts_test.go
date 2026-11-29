package bootstrap_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
)

// tls.selfSigned.hosts holds DNS names and addresses only: what a certificate can not hold is refused at the key.
func TestListener_TLSSelfSignedHosts(t *testing.T) {
	t.Parallel()

	const (
		head     = "version: 2\nserver:\n  listeners:\n    - {name: api, address: \":1031\", tls: {selfSigned: {hosts: ["
		hostPath = "server.listeners[0].tls.selfSigned.hosts[0]"
	)

	label63 := strings.Repeat("a", 63)

	tests := []struct {
		name    string
		host    string
		wantErr bool
	}{
		{name: "dns name", host: "relay.internal"},
		{name: "wildcard", host: "*.example.com"},
		{name: "ipv4", host: "10.0.0.7"},
		{name: "ipv6", host: "2001:db8::7"},
		{name: "label of 63", host: label63 + ".example"},
		{name: "empty", host: `""`, wantErr: true},
		{name: "space", host: `"a b"`, wantErr: true},
		{name: "empty label", host: "a..b", wantErr: true},
		{name: "leading hyphen", host: "-a.example", wantErr: true},
		{name: "trailing dot", host: `"a.example."`, wantErr: true},
		{name: "label of 64", host: strings.Repeat("a", 64) + ".example", wantErr: true},
		{name: "longer than 253", host: strings.Repeat(label63+".", 4) + "ab", wantErr: true},
		{name: "wildcard alone", host: `"*"`, wantErr: true},
		{name: "wildcard inside", host: `"a.*.example"`, wantErr: true},
		{name: "control character", host: `"a\u0001b"`, wantErr: true},
		{name: "not ascii", host: `"relais-é"`, wantErr: true},
		{name: "address with a zone", host: `"fe80::1%eth0"`, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := bootstrap.Parse([]byte(head+quoted(tt.host)+"]}}}\n"), nil, options(nil, nil, false))

			if tt.wantErr {
				require.Error(t, err)
				assert.NotNil(t, findError(t, err, bootstrap.ErrInvalidValue, hostPath))

				return
			}

			require.NoError(t, err)
		})
	}

	t.Run("more than 32 hosts", func(t *testing.T) {
		t.Parallel()

		hosts := strings.TrimSuffix(strings.Repeat("a.example, ", 33), ", ")
		_, err := bootstrap.Parse([]byte(head+hosts+"]}}}\n"), nil, options(nil, nil, false))
		require.Error(t, err)
		assert.NotNil(t, findError(t, err, bootstrap.ErrInvalidValue, "server.listeners[0].tls.selfSigned.hosts"))
	})

	t.Run("fromFile for cert and key", func(t *testing.T) {
		t.Parallel()

		doc := "version: 2\nserver:\n  listeners:\n    - {name: api, address: \":1031\", " +
			"tls: {cert: {fromFile: /c.pem}, key: {fromFile: /k.pem}}}\n"
		_, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
		require.Error(t, err)
		assert.NotNil(t, findError(t, err, bootstrap.ErrInvalidValue, "server.listeners[0].tls.cert"))
		assert.NotNil(t, findError(t, err, bootstrap.ErrInvalidValue, "server.listeners[0].tls.key"))
	})
}

// quoted writes the host as a YAML string, unless the table already quotes it.
func quoted(host string) string {
	if strings.HasPrefix(host, `"`) {
		return host
	}

	return `"` + host + `"`
}
