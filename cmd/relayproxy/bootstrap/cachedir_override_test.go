package bootstrap_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
)

// A cache directory flag that is given empty means "no cache directory" and wins over the variable and the file; a
// flag that is not given leaves them in charge.
const fromEnvDir = "/from-env"

func TestCacheDirFlagGivenEmpty(t *testing.T) {
	t.Parallel()

	const fileDoc = "version: 2\nconnections:\n  c: {type: file, path: /x}\ncontrolPlane:\n  connection: c\n" +
		"  manifest: {key: m.yaml}\n  cacheDir: /from-file\n"

	tests := []struct {
		env       envMap
		name      string
		flag      string
		wantDir   string
		flagGiven bool
	}{
		{name: "not given, file only", wantDir: "/from-file"},
		{name: "not given, env set", env: envMap{bootstrap.EnvCacheDir: fromEnvDir}, wantDir: fromEnvDir},
		{name: "given empty, file set", flagGiven: true, wantDir: ""},
		{
			name:      "given empty, env and file set",
			flagGiven: true,
			env:       envMap{bootstrap.EnvCacheDir: fromEnvDir},
			wantDir:   "",
		},
		{name: "given a value, env and file set", flagGiven: true, flag: "/from-flag",
			env: envMap{bootstrap.EnvCacheDir: fromEnvDir}, wantDir: "/from-flag"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse(
				[]byte(fileDoc),
				&bootstrap.Overrides{CacheDir: tt.flag, CacheDirGiven: tt.flagGiven},
				options(tt.env, nil, false),
			)
			require.NoError(t, err)
			assert.Equal(t, tt.wantDir, cfg.ControlPlane.CacheDir)
		})
	}
}

// The old name of the cache directory, stateDir, is not read: it is an unknown key at its place in the file.
func TestStateDirIsAnUnknownKey(t *testing.T) {
	t.Parallel()

	const doc = "version: 2\nconnections:\n  c: {type: file, path: /x}\ncontrolPlane:\n  connection: c\n" +
		"  manifest: {key: m.yaml}\n  stateDir: /old\n"

	_, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
	require.ErrorIs(t, err, bootstrap.ErrUnknownKey)
	assert.Contains(t, err.Error(), "controlPlane.stateDir")
}
