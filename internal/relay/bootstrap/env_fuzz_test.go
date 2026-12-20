package bootstrap_test

import (
	"net"
	"regexp"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

// portPast is the first port that does not exist.
const portPast = ":65536"

var octalMode = regexp.MustCompile(`^[0-7]{3,4}$`)

// FuzzParseUnixSocketMode holds the reader of server.unixSocketMode to its rule: the empty text is the default; any
// other text that is accepted is three or four octal digits that read to permission bits (never past 0777, never a
// type bit); every refusal is an invalid value.
func FuzzParseUnixSocketMode(f *testing.F) {
	for _, seed := range []string{
		"", "0660", "660", "0777", "0778", "1777", "7777", "0o660", "0x1f0", "-660", "+660", "066", "00660", "6 60",
		" 660", "660\n", "６６０", "0000", "000", "0444", "17777777777777777777",
	} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, mode string) {
		bits, err := bootstrap.ParseUnixSocketMode(mode)
		if err != nil {
			require.ErrorIs(t, err, bootstrap.ErrInvalidValue)

			return
		}

		assert.Zero(t, bits&^0o777, "mode %q gives bits past the permission bits", mode)

		if mode == "" {
			want, defaultErr := bootstrap.ParseUnixSocketMode(bootstrap.DefaultUnixSocketMode)
			require.NoError(t, defaultErr)
			assert.Equal(t, want, bits)

			return
		}

		require.True(t, octalMode.MatchString(mode), "mode %q is accepted but is no 3 or 4 octal digits", mode)

		parsed, parseErr := strconv.ParseUint(mode, 8, 32)
		require.NoError(t, parseErr)
		assert.Equal(t, parsed, uint64(bits))
	})
}

// FuzzListenEnv holds the listen variables of the relay (SEMAPHORE_LISTEN and SEMAPHORE_OPS_LISTEN, read from the
// environment of a process) to the rule of the loader: a configuration that loads has listeners whose address is a
// host and a port, the port a plain number from 0 to 65535 with no sign, no blank and no leading zero, and the
// two roles never share an address.
func FuzzListenEnv(f *testing.F) {
	for _, pair := range [][2]string{
		{addr8080, ":8081"}, {"", ":1"}, {":1", ""}, {"0.0.0.0:80", "[::1]:81"}, {":0", ":0"}, {addr8080, addr8080},
		{":080", ":+81"}, {":-1", portPast}, {portPast, ""}, {":1", portPast}, {":65535", ":99999999999999999999"},
		{"host", ":1"}, {":1:2", ":x"},
		{"[::1", ":1"}, {" :80", ":81 "}, {":８０", ":1"}, {"a\x00b:1", ":2"}, {"unix:/tmp/s", ":1"},
	} {
		f.Add(pair[0], pair[1])
	}

	f.Fuzz(func(t *testing.T, api, ops string) {
		env := map[string]string{bootstrap.EnvListen: api, bootstrap.EnvOpsListen: ops}
		opts := bootstrap.LoadOptions{
			LookupEnv:          envMap(env).lookup,
			ReadFile:           nil,
			AllowInlineSecrets: false,
			SkipRelayChecks:    false,
		}

		cfg, err := bootstrap.Parse([]byte("version: 2\n"), nil, opts)
		if err != nil {
			require.NotEmpty(t, pathErrors(err))

			return
		}

		seen := map[string]bool{}

		for _, listener := range cfg.Server.Listeners {
			_, port, splitErr := net.SplitHostPort(listener.Address)
			require.NoError(t, splitErr, "address %q loads", listener.Address)

			n, convErr := strconv.Atoi(port)
			require.NoError(t, convErr, "port of %q loads", listener.Address)
			assert.True(t, n >= 0 && n <= 65535, "port of %q", listener.Address)
			assert.Equal(t, strconv.Itoa(n), port, "port %q of %q is not a plain number", port, listener.Address)
			assert.False(t, seen[listener.Address], "two listeners at %q", listener.Address)

			seen[listener.Address] = true
		}
	})
}
