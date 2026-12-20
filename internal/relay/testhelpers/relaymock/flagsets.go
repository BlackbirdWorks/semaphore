// Package relaymock holds the fixtures of the tests of the HTTP layer: flag sets served from the engine, the API keys
// of a test and canned services.
package relaymock

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/blackbirdworks/huma-middleware/middleware/etag"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/exporter/fileexporter"
	"github.com/blackbirdworks/semaphore/exporter/logsexporter"
	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	cmodel "github.com/blackbirdworks/semaphore/modules/core/model"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/stringsx"
	"github.com/blackbirdworks/semaphore/retriever/fileretriever"
)

// pollingInterval is the polling of the clients of the fixtures: the files of the tests do not change.
const pollingInterval = time.Hour

const (
	// logExporterMaxEvents and fileExporterMaxEvents are the events the exporters of the fixtures hold in memory.
	logExporterMaxEvents  = 1000
	fileExporterMaxEvents = 10000
)

// The errors of the lookup of a flag set, the texts are the ones that the handlers answer in the body of a 400.
var (
	errNoAPIKey        = errors.New("no API key provided")
	errFlagSetNotFound = service.ErrFlagSetNotFound
	errKeyRequired     = errors.New("apiKey is required when using flagsets")
	errNoFlagSetOfKey  = errors.New("no flag set associated to the API key")
)

var (
	_ service.FlagSet          = Engine{}
	_ service.FlagChanger      = Engine{}
	_ service.FlagChangeTagger = Engine{}
	_ service.ConfigTagger     = Engine{}
)

var _ service.FlagSetResolver = (*FlagSets)(nil)

// adminKeyError is the error of the lookup with an admin key: the text of a flag set that is not found, and it wraps
// [service.ErrAdminKey], so the handlers answer 401.
type adminKeyError struct{}

// Engine serves an engine client as a [service.FlagSet]: the client has no evaluation that takes the context of the
// request, so the context is not used.
type Engine struct{ *semaphore.Client }

// Named is a flag set of a fixture with several flag sets.
type Named struct {
	// Name is the name of the flag set.
	Name string
	// APIKeys are the keys that evaluate against the flag set.
	APIKeys []string
	// Config is the engine configuration of the flag set.
	Config semaphore.Config
}

// FlagSets finds the flag set of an API key in engine clients. It is a [service.FlagSetResolver] for the tests of the
// handlers and of the server: with one flag set it serves every key (the default mode), with named flag sets a key
// finds its own.
type FlagSets struct {
	service.NoResolverCapabilities

	byKey   map[string]string
	admin   map[string]struct{}
	wrap    func(Engine) service.FlagSet
	sets    map[string]*semaphore.Client
	def     *semaphore.Client
	hook    func(apiKey string) error
	defName string
}

// monitoring is the monitoring service of the flag sets of a fixture: the information is the refresh date of each
// flag set.
type monitoring struct {
	service.NoProbes

	flags *FlagSets
}

func (adminKeyError) Error() string { return errFlagSetNotFound.Error() }

func (adminKeyError) Unwrap() error { return service.ErrAdminKey }

// FileConfig is the engine configuration of a flag file: the file retriever and no logs.
func FileConfig(path string) semaphore.Config {
	return semaphore.Config{
		PollingInterval:                 pollingInterval,
		Retriever:                       &fileretriever.Retriever{Path: path},
		LeveledLogger:                   nilguard.Discard(),
		Name:                            nil,
		EvaluationContextEnrichment:     nil,
		Segments:                        nil,
		SegmentProvider:                 nil,
		PersistentFlagConfigurationFile: "",
		FileFormat:                      "",
		Environment:                     "",
		Notifiers:                       nil,
		DataExporters:                   nil,
		Retrievers:                      nil,
		DataExporter: semaphore.DataExporter{
			Exporter:          nil,
			ExporterEventType: "",
			FlushInterval:     0,
			MaxEventInMemory:  0,
			MaxQueuedEvents:   0,
		},
		EventQueueSize:             0,
		ExporterCleanQueueInterval: 0,
		StartWithRetrieverError:    false,
		Offline:                    false,
		DisableNotifierOnInit:      false,
		EnablePollingJitter:        false,
	}
}

// NewClient starts the engine client of the configuration, the test closes it.
func NewClient(tb testing.TB, cfg *semaphore.Config) *semaphore.Client {
	tb.Helper()

	client, err := semaphore.New(cfg)
	require.NoError(tb, err)
	tb.Cleanup(client.Close)

	return client
}

// Capabilities implements [service.FlagSet]: the engine keeps the hashes of its flags and knows the tag of the
// configuration answer, and has no other optional behaviour.
func (e Engine) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{Changes: e, ChangeTags: e, ConfigTags: e}
}

// RawVariation evaluates one flag without a type.
func (e Engine) RawVariation(
	_ context.Context, flagKey string, evalCtx ffcontext.Context, defaultValue any,
) (cmodel.RawVarResult, error) {
	res, err := e.Client.RawVariation(flagKey, evalCtx, defaultValue)
	if err != nil {
		return res, fmt.Errorf("raw variation: %w", err)
	}

	return res, nil
}

// GetFlagStates evaluates the listed flags.
func (e Engine) GetFlagStates(_ context.Context, evalCtx ffcontext.Context, flags []string) flagstate.AllFlags {
	return e.Client.FlagStates(evalCtx, flags)
}

// GetFlagsFromCache forwards to [semaphore.Client.FlagsFromCache].
func (e Engine) GetFlagsFromCache() (map[string]flagdef.Flag, error) {
	res, err := e.Client.FlagsFromCache()
	if err != nil {
		return res, fmt.Errorf("flags from cache: %w", err)
	}

	return res, nil
}

// GetFlagsFromCacheWithContext forwards to [semaphore.Client.FlagsFromCacheWithContext].
func (e Engine) GetFlagsFromCacheWithContext(ctx context.Context) (map[string]flagdef.Flag, error) {
	res, err := e.Client.FlagsFromCacheWithContext(ctx)
	if err != nil {
		return res, fmt.Errorf("flags from cache: %w", err)
	}

	return res, nil
}

// GetCacheRefreshDate forwards to [semaphore.Client.CacheRefreshDate].
func (e Engine) GetCacheRefreshDate() time.Time { return e.Client.CacheRefreshDate() }

// GetEvaluationContextEnrichment forwards to [semaphore.Client.EvaluationContextEnrichment].
func (e Engine) GetEvaluationContextEnrichment() map[string]any {
	return e.Client.EvaluationContextEnrichment()
}

// AllFlagsState evaluates every flag.
func (e Engine) AllFlagsState(_ context.Context, evalCtx ffcontext.Context) flagstate.AllFlags {
	return e.Client.AllFlagsState(evalCtx)
}

// FlagChange hashes the JSON encoding of every flag and of the whole table, as the version 1 endpoint did: the test
// double stands for the flag change memo of the flag set of the runtime.
func (e Engine) FlagChange() (map[string]uint32, uint32, error) {
	flags, err := e.Client.FlagsFromCache()
	if err != nil {
		return nil, 0, fmt.Errorf("reading the flags: %w", err)
	}

	table, err := json.Marshal(flags, jsonkit.Wire())
	if err != nil {
		return nil, 0, fmt.Errorf("encoding the flags: %w", err)
	}

	hashes := make(map[string]uint32, len(flags))

	for key, flag := range flags {
		encoded, encErr := json.Marshal(flag, jsonkit.Wire())
		if encErr != nil {
			return nil, 0, fmt.Errorf("encoding the flag %q: %w", key, encErr)
		}

		hashes[key] = evalcore.Hash(string(encoded))
	}

	return hashes, evalcore.Hash(string(table)), nil
}

// FlagChangeTag is the tag of the body that the flag change endpoint sends for the flags of the engine.
func (e Engine) FlagChangeTag() (string, error) {
	flags, hash, err := e.FlagChange()
	if err != nil {
		return "", err
	}

	body, err := json.Marshal(struct {
		Flags map[string]uint32 `json:"flags"`
		Hash  uint32            `json:"hash"`
	}{Flags: flags, Hash: hash}, jsonkit.Wire())
	if err != nil {
		return "", fmt.Errorf("encoding the flag change: %w", err)
	}

	return etag.BodyTag(append(body, '\n')), nil
}

// ConfigTag is a tag of the encoding of the listed flags: the test double stands for the hash that the flag set of the
// runtime makes of what the configuration answer holds.
func (e Engine) ConfigTag(flagsToList []string) (string, bool) {
	flags, err := e.Client.FlagsFromCache()
	if err != nil {
		return "", false
	}

	if len(flagsToList) > 0 {
		listed := make(map[string]flagdef.Flag, len(flagsToList))

		for _, key := range flagsToList {
			if flag, ok := flags[key]; ok {
				listed[key] = flag
			}
		}

		flags = listed
	}

	encoded, err := json.Marshal(flags, jsonkit.Wire())
	if err != nil {
		return "", false
	}

	return `"cfg-` + fmt.Sprintf("%016x", evalcore.Hash(string(encoded))) + `"`, true
}

// NewDefault serves every key from one flag set.
func NewDefault(tb testing.TB, cfg *semaphore.Config) *FlagSets {
	tb.Helper()

	client := NewClient(tb, cfg)

	return &FlagSets{
		def:     client,
		defName: stringsx.DefaultFlagSetName,
		sets:    map[string]*semaphore.Client{stringsx.DefaultFlagSetName: client},
	}
}

// NewNamed serves the keys of each flag set from it.
func NewNamed(tb testing.TB, sets ...Named) *FlagSets {
	tb.Helper()

	flagSets := &FlagSets{byKey: map[string]string{}, sets: map[string]*semaphore.Client{}}

	for i := range sets {
		flagSets.sets[sets[i].Name] = NewClient(tb, &sets[i].Config)

		for _, key := range sets[i].APIKeys {
			flagSets.byKey[key] = sets[i].Name
		}
	}

	return flagSets
}

// WithAdminKeys makes the keys admin keys: they resolve to no flag set, with the error of an admin key.
func (f *FlagSets) WithAdminKeys(keys ...string) *FlagSets {
	f.admin = make(map[string]struct{}, len(keys))
	for _, key := range keys {
		f.admin[key] = struct{}{}
	}

	return f
}

// WithWrap makes the fixture serve what wrap makes of the engine of the flag set of a key: a test double of the flag
// set that adds to the engine (a counter, a tag).
func (f *FlagSets) WithWrap(wrap func(Engine) service.FlagSet) *FlagSets {
	f.wrap = wrap

	return f
}

// WithLookupHook makes every lookup of a flag set call hook first, with the key: the lookup fails with the error it
// returns, when it is not nil. A test uses it to change what the resolver answers between two lookups (a reload).
func (f *FlagSets) WithLookupHook(hook func(apiKey string) error) *FlagSets {
	f.hook = hook

	return f
}

// FlagSet returns the flag set of the key.
//
//nolint:ireturn // implements service.FlagSetResolver
func (f *FlagSets) FlagSet(apiKey string) (service.FlagSet, error) {
	if f.hook != nil {
		err := f.hook(apiKey)
		if err != nil {
			return nil, err
		}
	}

	if f.def != nil {
		if f.wrap != nil {
			return f.wrap(Engine{f.def}), nil
		}

		return Engine{f.def}, nil
	}

	if apiKey == "" {
		return nil, errNoAPIKey
	}

	if _, isAdmin := f.admin[apiKey]; isAdmin {
		return nil, adminKeyError{}
	}

	name, found := f.byKey[apiKey]
	if !found {
		return nil, errFlagSetNotFound
	}

	if f.wrap != nil {
		return f.wrap(Engine{f.sets[name]}), nil
	}

	return Engine{f.sets[name]}, nil
}

// FlagSetName returns the name of the flag set of the key.
func (f *FlagSets) FlagSetName(apiKey string) (string, error) {
	if f.def != nil {
		return f.defName, nil
	}

	if apiKey == "" {
		return "", errKeyRequired
	}

	name, found := f.byKey[apiKey]
	if !found {
		return "", errNoFlagSetOfKey
	}

	return name, nil
}

// IsDefaultFlagSet reports whether the fixture has one flag set for every key.
func (f *FlagSets) IsDefaultFlagSet() bool { return f.def != nil }

// Client returns the engine client of a flag set, nil when there is none of the name.
func (f *FlagSets) Client(name string) *semaphore.Client { return f.sets[name] }

// Names returns the names of the flag sets, sorted.
func (f *FlagSets) Names() []string {
	return slices.Sorted(maps.Keys(f.sets))
}

// LogFileConfig is the engine configuration of a flag file, with an exporter that logs the events.
func LogFileConfig(path string) semaphore.Config {
	cfg := FileConfig(path)
	cfg.DataExporters = append(cfg.DataExporters, semaphore.DataExporter{
		FlushInterval:    time.Minute,
		MaxEventInMemory: logExporterMaxEvents,
		Exporter:         &logsexporter.Exporter{},
	})

	return cfg
}

// Close closes the clients of the flag sets: the exporters flush the events they hold. The test closes them anyway,
// closing twice is harmless.
func (f *FlagSets) Close() {
	for _, name := range f.Names() {
		f.sets[name].Close()
	}
}

// FileExporter is a data exporter that writes the events as JSON to the file when the client closes. An empty
// eventType exports the feature events.
func FileExporter(filename, eventType string) semaphore.DataExporter {
	return semaphore.DataExporter{
		FlushInterval:     time.Hour,
		MaxEventInMemory:  fileExporterMaxEvents,
		ExporterEventType: eventType,
		Exporter:          &fileexporter.Exporter{Format: "json", Filename: filename},
	}
}

// NewMonitoring returns the monitoring service of the flag sets: /health says it is initialized, /info lists the
// refresh dates of the flag sets.
//
//nolint:ireturn // service.Monitoring fixes the return type: the result feeds the interface-typed MonitoringService
func NewMonitoring(flags *FlagSets) service.Monitoring { return monitoring{flags: flags} }

func (monitoring) Health() model.HealthResponse { return model.HealthResponse{Initialized: true} }

func (m monitoring) Info() (model.InfoResponse, error) {
	if m.flags.IsDefaultFlagSet() {
		date := m.flags.def.CacheRefreshDate()

		return model.InfoResponse{
			LatestCacheRefresh: &date, Flagsets: nil, Config: nil, OpenTelemetry: nil, Listeners: nil,
		}, nil
	}

	dates := make(map[string]time.Time, len(m.flags.sets))
	latest := time.Time{}

	for name, client := range m.flags.sets {
		dates[name] = client.CacheRefreshDate()
		if dates[name].After(latest) {
			latest = dates[name]
		}
	}

	return model.InfoResponse{
		Flagsets: dates, LatestCacheRefresh: &latest, Config: nil, OpenTelemetry: nil, Listeners: nil,
	}, nil
}
