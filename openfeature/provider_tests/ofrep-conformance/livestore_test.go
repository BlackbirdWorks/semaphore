package ofrepconformance_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

const (
	storeDirMode  = 0o750
	storeFileMode = 0o600
)

// flagSetSpec is one flag set of a published store: its name, its API keys (none: the public flag set) and the
// name of the flag document it serves.
type flagSetSpec struct {
	Name     string   `json:"name"`
	Document string   `json:"document"`
	Keys     []string `json:"keys"`
}

// liveStore is a file store that tests publish new generations to, while relays follow it.
type liveStore struct {
	documents map[string]string
	// published is the time of the last publish, on the clock of the relay: a configuration that the relay makes
	// after it is dated after it.
	published time.Time
	// lastPublished is the time of the publish before: the next one is at least a second later.
	lastPublished time.Time
	dir           string
	generation    int
}

// relayOptions are the settings of a relay that follows a live store.
type relayOptions struct {
	Poll string `json:"poll"`
	// PublicURL, when set, is the address the relay advertises its change stream at, in place of its own.
	PublicURL string `json:"-"`
	// AdminKeys authenticate and are refused by the flag set endpoints.
	AdminKeys []string `json:"adminKeys"`
	// Stream makes the relay advertise its own flag change stream in the bulk evaluation.
	Stream bool `json:"stream"`
}

func newLiveStore(t *testing.T, documents map[string]string) *liveStore {
	t.Helper()

	return &liveStore{dir: t.TempDir(), documents: documents}
}

// put writes a file of the store aside and renames it, so a relay never reads half of it.
func (s *liveStore) put(t *testing.T, key, content string) {
	t.Helper()

	full := filepath.Join(s.dir, key)
	require.NoError(t, os.MkdirAll(filepath.Dir(full), storeDirMode))

	tmp := full + ".tmp"
	require.NoError(t, os.WriteFile(tmp, []byte(content), storeFileMode))
	require.NoError(t, os.Rename(tmp, full))

	// the date of a configuration is the modification time of its files: one later second for each publish, so that
	// two generations are told apart by their dates, as the files of a bucket are
	if !s.published.IsZero() {
		require.NoError(t, os.Chtimes(full, s.published, s.published))
	}
}

// publish writes the next generation: the flag set files and the flag files they serve. The relay finds them on its
// next
// pass, the flag set files last.
func (s *liveStore) publish(t *testing.T, sets []flagSetSpec) {
	t.Helper()

	s.generation++
	s.published = clock.Now().Truncate(time.Second)

	if prev := s.lastPublished; !prev.IsZero() && !s.published.After(prev) {
		s.published = prev.Add(time.Second)
	}

	s.lastPublished = s.published

	require.NoError(t, os.RemoveAll(filepath.Join(s.dir, "flagsets")))

	for _, set := range sets {
		content, known := s.documents[set.Document]
		require.True(t, known, "unknown flag document %q", set.Document)

		s.put(t, "flags/"+set.Name+".yaml", content)
	}

	for _, set := range sets {
		var doc strings.Builder

		_, _ = doc.WriteString("name: " + set.Name + "\n")

		if len(set.Keys) > 0 {
			_, _ = doc.WriteString("apiKeys: [" + strings.Join(set.Keys, ", ") + "]\n")
		} else {
			_, _ = doc.WriteString("public: true\n")
		}

		_, _ = doc.WriteString("flags:\n  - {key: flags/" + set.Name + ".yaml}\n")

		s.put(t, "flagsets/"+set.Name+".yaml", doc.String())
	}
}

// startLiveRelay starts a relay that follows the store, from the generation the store is at.
func startLiveRelay(t *testing.T, store *liveStore, opts relayOptions) string {
	t.Helper()

	cfgPath := filepath.Join("..", "bootstrap.yaml")

	if len(opts.AdminKeys) > 0 {
		raw, err := os.ReadFile(cfgPath)
		require.NoError(t, err)

		cfgPath = filepath.Join(t.TempDir(), "bootstrap.yaml")
		require.NoError(t, os.WriteFile(cfgPath,
			append(raw, []byte("auth:\n  adminKeys: ["+strings.Join(opts.AdminKeys, ", ")+"]\n")...), storeFileMode))
	}

	load := bootstrap.LoadOptions{ReadFile: os.ReadFile, LookupEnv: noEnv}

	cfg, err := bootstrap.Load(&bootstrap.Overrides{Config: cfgPath}, load)
	require.NoError(t, err)

	conn := cfg.Connections["control"]
	require.NotNil(t, conn.File)
	conn.File.Path = store.dir

	poll := time.Second
	if opts.Poll != "" {
		poll, err = time.ParseDuration(opts.Poll)
		require.NoError(t, err)
	}

	interval := bootstrap.Duration(poll)
	cfg.FlagSets.PollInterval = &interval

	if opts.PublicURL != "" {
		cfg.Server.Streams.SSE = bootstrap.SSEStream{Enabled: true, PublicURL: opts.PublicURL}
		opts.Stream = false
	}

	return startRelayFromConfig(t, cfg, load, opts.Stream, store.generation)
}

// createdAt is the time of the last publish: the configuration that the relay makes of it is dated after it.
func (s *liveStore) createdAt() time.Time { return s.published }
