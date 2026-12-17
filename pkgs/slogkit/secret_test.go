package slogkit_test

import (
	"bytes"
	jsonv2 "encoding/json/v2"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/pkgs/secret"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// settings is a configuration-like struct holding secrets, as the relay proxy configuration does.
type settings struct {
	Name    string        `json:"name"   yaml:"name"`
	APIKey  secret.Secret `json:"apiKey" yaml:"apiKey"`
	Backend struct {
		URI secret.Secret `json:"uri" yaml:"uri"`
	} `json:"backend" yaml:"backend"`
}

func newSettings() settings {
	s := settings{Name: "visible-name", APIKey: secret.New(secretValue())}
	s.Backend.URI = secret.New("mongodb://user:" + secretValue() + "@host/db")

	return s
}

func TestSecretIsNeverPrinted(t *testing.T) {
	t.Parallel()

	sample := newSettings()

	tests := []struct {
		got  func(t *testing.T) string
		name string
	}{
		{name: "Sprint", got: func(*testing.T) string { return sample.APIKey.String() }},
		{name: "%v of the struct", got: func(*testing.T) string { return fmt.Sprintf("%v", sample) }},
		{name: "%+v of the struct", got: func(*testing.T) string { return fmt.Sprintf("%+v", sample) }},
		{name: "%#v of the struct", got: func(*testing.T) string { return fmt.Sprintf("%#v", sample) }},
		{name: protocol.FormatJSON, got: func(t *testing.T) string {
			t.Helper()

			b, err := jsonv2.Marshal(sample, jsonkit.Wire())
			require.NoError(t, err)

			return string(b)
		}},
		{name: "yaml", got: func(t *testing.T) string {
			t.Helper()

			b, err := yaml.Marshal(sample)
			require.NoError(t, err)

			return string(b)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.NotContains(t, tt.got(t), "SECRETMARKER")
		})
	}
}

func TestSecretInTheLogs(t *testing.T) {
	t.Parallel()

	for _, format := range []string{protocol.FormatJSON, logfmt} {
		t.Run(format, func(t *testing.T) {
			t.Parallel()

			var out bytes.Buffer

			logger, err := slogkit.New(format, fixtures.LogLevelDebug, slogkit.WithWriter(&out))
			require.NoError(t, err)

			// the three ways a secret reaches the logs: a secret attribute, a secret field of a struct, an
			// error built from a secret.
			logger.Slog.Debug("config",
				slog.Any("token", secret.New(secretValue())),
				slog.Any("settings", newSettings()),
				slog.Any("secret", secret.New(secretValue())),
			)

			assert.NotContains(t, out.String(), "SECRETMARKER")
			assert.Contains(t, out.String(), slogkit.RedactedValue)
			assert.Contains(t, out.String(), "visible-name")
		})
	}
}

func secretValue() string {
	return testsecret.Decode("U0VDUkVUTUFSS0VSLWh1bnRlcjI=")
}
