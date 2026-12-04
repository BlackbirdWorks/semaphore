package bootstrap_test

import (
	"bytes"
	"embed"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

//go:embed testdata/fixtures
var fixturesFS embed.FS

func loadExample(t *testing.T) *bootstrap.Config {
	t.Helper()

	data, err := os.ReadFile("testdata/bootstrap.yaml")
	require.NoError(t, err)

	cfg, err := bootstrap.Parse(data, nil, options(nil, nil, false))
	require.NoError(t, err)

	return cfg
}

func TestExampleEffectivePrint(t *testing.T) {
	t.Parallel()

	cfg := loadExample(t)

	var got bytes.Buffer
	require.NoError(t, cfg.Print(&got))

	fixture.Assert(t, fixturesFS, "bootstrap.effective.yaml", got.String())
}

func TestExampleContent(t *testing.T) {
	t.Parallel()

	cfg := loadExample(t)

	assert.Len(t, cfg.Connections, 9)
	assert.Len(t, cfg.Exporters, 6)
	assert.Len(t, cfg.Notifiers, 2)
	assert.Equal(t, "control", cfg.FlagSets.Sources[0].Connection)
	assert.Equal(t, bootstrap.TypeS3, cfg.Connections["dev-s3"].Type())
	assert.Equal(t, bootstrap.CredentialsStatic, cfg.Connections["dev-s3"].S3.Credentials.Type)
	assert.True(t, cfg.Connections["dev-s3"].S3.PathStyle)
}

func TestPrintIsIdempotent(t *testing.T) {
	t.Parallel()

	cfg := loadExample(t)

	var first bytes.Buffer
	require.NoError(t, cfg.Print(&first))

	// the printed form is itself a valid file, once the redaction markers are replaced by a reference
	again, err := bootstrap.Parse(bytes.ReplaceAll(first.Bytes(), []byte("'[REDACTED]'"), []byte("key")),
		nil, options(nil, nil, false))
	require.NoError(t, err)

	var second bytes.Buffer
	require.NoError(t, again.Print(&second))
	assert.Equal(t, first.String(), second.String())
}

// The effective print of an http connection shows the names of its headers and never their values.
func TestPrintShowsHeaderNamesOnly(t *testing.T) {
	t.Parallel()

	doc := "version: 2\nconnections:\n  web: {type: http, url: \"https://h.example/c\", " +
		"headers: {X-Flags-Token: CANARY-http-header-7c1d}}\n"

	cfg, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, true))
	require.NoError(t, err)

	var printed bytes.Buffer
	require.NoError(t, cfg.Print(&printed))

	assert.Contains(t, printed.String(), "X-Flags-Token")
	assert.NotContains(t, printed.String(), "CANARY-http-header-7c1d")
}
