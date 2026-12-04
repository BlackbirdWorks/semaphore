package service_test

import (
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
)

// keySource accepts the keys of its two lists.
type keySource struct {
	enabled bool
	keys    map[string]bool
	admins  map[string]bool
}

func (s *keySource) AuthenticationEnabled() bool       { return s.enabled }
func (s *keySource) KeyExists(apiKey string) bool      { return s.keys[apiKey] }
func (s *keySource) AdminKeyExists(apiKey string) bool { return s.admins[apiKey] }

func TestAPIKeys(t *testing.T) {
	t.Parallel()

	live := &keySource{enabled: true, keys: map[string]bool{"k": true, "root": true}, admins: map[string]bool{"root": true}}

	tests := []struct {
		name        string
		keys        service.APIKeys
		key         string
		wantEnabled bool
		wantExists  bool
		wantAdmin   bool
	}{
		{name: "no source accepts no key and needs none", keys: service.APIKeys{}, key: "k"},
		{name: "a nil source is the same", keys: service.NewAPIKeysFrom(nil), key: "k"},
		{
			name: "a known key", keys: service.NewAPIKeysFrom(live), key: "k",
			wantEnabled: true, wantExists: true,
		},
		{
			name: "an admin key is a key and an admin key", keys: service.NewAPIKeysFrom(live), key: "root",
			wantEnabled: true, wantExists: true, wantAdmin: true,
		},
		{name: "an unknown key", keys: service.NewAPIKeysFrom(live), key: "other", wantEnabled: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.wantEnabled, tt.keys.AuthenticationEnabled())
			assert.Equal(t, tt.wantExists, tt.keys.KeyExists(tt.key))
			assert.Equal(t, tt.wantAdmin, tt.keys.AdminKeyExists(tt.key))
		})
	}
}

// A copy of APIKeys shares the live keys: a change of the source at reload is seen by every copy.
func TestAPIKeys_Reload(t *testing.T) {
	t.Parallel()

	src := &keySource{keys: map[string]bool{}}
	keys := service.NewAPIKeysFrom(src)
	copied := keys

	assert.False(t, copied.KeyExists("new"))
	assert.False(t, copied.AuthenticationEnabled())

	src.keys["new"] = true
	src.enabled = true

	assert.True(t, copied.KeyExists("new"), "the copy asks the same source")
	assert.True(t, keys.AuthenticationEnabled())
}

func TestNewAdminKeyError(t *testing.T) {
	t.Parallel()

	err := service.NewAdminKeyError("admin keys evaluate nothing")

	require.ErrorIs(t, err, service.ErrAdminKey)
	assert.EqualError(t, err, "admin keys evaluate nothing")
	assert.NotErrorIs(t, errors.New("admin keys evaluate nothing"), service.ErrAdminKey)
}

func TestUnorderedConfig_ConfigSnapshot(t *testing.T) {
	t.Parallel()

	assert.Equal(t, uint64(0), service.UnorderedConfig{}.ConfigSnapshot(), "unknown order is zero")
}

func TestProbes_Served(t *testing.T) {
	t.Parallel()

	answer := func() (int, model.ReadyResponse) { return http.StatusOK, model.ReadyResponse{} }

	tests := []struct {
		name   string
		probes service.Probes
		want   bool
	}{
		{name: "no probe", probes: service.Probes{}},
		{name: "only ready", probes: service.Probes{Ready: answer}},
		{name: "only started", probes: service.Probes{Started: answer}},
		{name: "both", probes: service.Probes{Ready: answer, Started: answer}, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.probes.Served())
		})
	}
}
