package cache_test

import (
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/cache"
	"github.com/blackbirdworks/semaphore/internal/notification"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/mock"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	trueVar                  = "true_var"
	updateCacheErrorVWantErr = "UpdateCache() error = %v, wantErr %v"
)

const (
	persistYaml = "persist.yaml"
)

func Test_FlagCacheNotInit(t *testing.T) {
	t.Parallel()

	fCache := cache.New(nil, "", nil)
	require.NoError(t, fCache.Close(t.Context()))
	got, err := fCache.GetFlag(fixtures.FlagKeyTest)
	assert.Nil(t, got)
	assert.EqualError(t, err, "impossible to read the flag before the initialisation")
}

func Test_GetFlagNotExist(t *testing.T) {
	t.Parallel()

	fCache := cache.New(nil, "", nil)
	got, err := fCache.GetFlag("not-exists-flag")
	assert.Equal(t, &flagdef.InternalFlag{}, got)
	assert.EqualError(t, err, "flag [not-exists-flag] does not exists")
}

func Test_FlagCache(t *testing.T) {
	t.Parallel()

	yamlFile := []byte(`
test-flag:
  variations:
    true_var: true
    false_var: false
  targeting:
    - query: key eq "random-key"
      percentage:
        true_var: 100
        false_var: 0
  defaultRule:
    variation: false_var	
  trackEvents: false`)

	jsonFile := []byte(`{
  "test-flag": {
    "variations": {
      "true_var": true,
      "false_var": false
    },
    "targeting": [
      {
        "query": "key eq \"random-key\"",
        "percentage": {
          "true_var": 100,
          "false_var": 0
        }
      }
    ],
    "defaultRule": {
      "variation": "false_var"
    },
		"trackEvents": false
  }
}
	`)

	tomlFile := []byte(`[test-flag]
trackEvents = false

  [test-flag.variations]
  true_var = true
  false_var = false

  [[test-flag.targeting]]
  query = 'key eq "random-key"'

    [test-flag.targeting.percentage]
    true_var = 100.00
    false_var = 0.00

  [test-flag.defaultRule]
  variation = "false_var"`)

	type args struct {
		loadedFlags []byte
	}

	tests := []struct {
		expected   map[string]flagdef.InternalFlag
		name       string
		flagFormat string
		args       args
		wantErr    bool
	}{
		{
			name:       "Yaml valid",
			flagFormat: protocol.FormatYAML,
			args: args{
				loadedFlags: yamlFile,
			},
			expected: map[string]flagdef.InternalFlag{
				fixtures.FlagKeyTest: {
					Rules: &[]flagdef.Rule{
						{
							Query: new(fixtures.QueryKeyEqRandomKey),
							Percentages: &map[string]float64{
								fixtures.FalseVar: 0,
								trueVar:           100,
							},
						},
					},
					Variations: &map[string]*any{
						fixtures.FalseVar: new(any(false)),
						trueVar:           new(any(true)),
					},
					DefaultRule: &flagdef.Rule{
						VariationResult: new(fixtures.FalseVar),
					},
					TrackEvents: new(false),
				},
			},
			wantErr: false,
		},
		{
			name:       "Yaml invalid file",
			flagFormat: protocol.FormatYAML,
			args: args{
				loadedFlags: []byte(`
test-flag:
  variations:
    true_var: true
    false_var: false
  targeting:
    - query: key eq "random-key"
      percentage: "toto"
  defaultRule:
    variation: false_var	
  trackEvents: false`),
			},
			wantErr: true,
		},
		{
			name: "JSON valid",
			args: args{
				loadedFlags: jsonFile,
			},
			flagFormat: protocol.FormatJSON,
			expected: map[string]flagdef.InternalFlag{
				fixtures.FlagKeyTest: {
					Rules: &[]flagdef.Rule{
						{
							Query: new(fixtures.QueryKeyEqRandomKey),
							Percentages: &map[string]float64{
								fixtures.FalseVar: 0,
								trueVar:           100,
							},
						},
					},
					Variations: &map[string]*any{
						fixtures.FalseVar: new(any(false)),
						trueVar:           new(any(true)),
					},
					DefaultRule: &flagdef.Rule{
						VariationResult: new(fixtures.FalseVar),
					},
					TrackEvents: new(false),
				},
			},
			wantErr: false,
		},
		{
			name:       "JSON invalid file",
			flagFormat: protocol.FormatJSON,
			args: args{
				loadedFlags: []byte(`{
  "test-flag": {
    "variations": {
      "true_var": true,
      "false_var": false
    },
    "targeting": [
      {
        "query": "key eq \"random-key\"",
        "percentage": "toto"
      }
    ],
    "defaultRule": {
      "variation": "false_var"
    },
    "trackEvents": false
  }
}`),
			},
			wantErr: true,
		},
		{
			name: "TOML valid",
			args: args{
				loadedFlags: tomlFile,
			},
			flagFormat: protocol.FormatTOML,
			expected: map[string]flagdef.InternalFlag{
				fixtures.FlagKeyTest: {
					Rules: &[]flagdef.Rule{
						{
							Query: new(fixtures.QueryKeyEqRandomKey),
							Percentages: &map[string]float64{
								fixtures.FalseVar: 0,
								trueVar:           100,
							},
						},
					},
					Variations: &map[string]*any{
						fixtures.FalseVar: new(any(false)),
						trueVar:           new(any(true)),
					},
					DefaultRule: &flagdef.Rule{
						VariationResult: new(fixtures.FalseVar),
					},
					TrackEvents: new(false),
				},
			},
			wantErr: false,
		},
		{
			name: "TOML invalid file",
			args: args{
				loadedFlags: []byte(`
[test-flag]
trackEvents = false
[test-flag.variations]
true_var = true
false_var = false
[[test-flag.targeting]]
query = 'key eq "random-key"'
percentage = "toto
[test-flag.defaultRule]
variation = "false_var"
`),
			},
			flagFormat: protocol.FormatTOML,
			wantErr:    true,
		},
		{
			name: "TOML nested deeper than the parser limit",
			args: args{
				loadedFlags: []byte("a = " + strings.Repeat("{b=", 20000) + "1" + strings.Repeat("}", 20000)),
			},
			flagFormat: protocol.FormatTOML,
			wantErr:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fCache := cache.New(notification.NewDispatcher([]notifier.Notifier{}), "",
				slog.Default())

			newFlags, err := dto.ConvertToFlagStruct(tt.args.loadedFlags, tt.flagFormat)
			if tt.wantErr {
				assert.Error(t, err)

				return
			}

			fCache.UpdateCache(t.Context(), newFlags, true)

			require.NoError(t, err, updateCacheErrorVWantErr, err, tt.wantErr)
			// If no error we compare with expected
			for key, expected := range tt.expected {
				//nolint:errcheck // error is intentionally ignored; test asserts resulting state or logs
				got, _ := fCache.GetFlag(key)
				assert.Equal(
					t,
					&expected,
					unresolved(got),
				)
			}

			require.NoError(t, fCache.Close(t.Context()))
		})
	}
}

func Test_AllFlags(t *testing.T) {
	t.Parallel()

	yamlFile := []byte(`
test-flag:
  variations:
    true_var: true
    false_var: false
  targeting:
    - query: key eq "random-key"
      percentage:
        true_var: 100
        false_var: 0
  defaultRule:
    variation: false_var	
  trackEvents: false`)

	type args struct {
		loadedFlags []byte
	}

	tests := []struct {
		expected   map[string]flagdef.InternalFlag
		name       string
		flagFormat string
		args       args
		wantErr    bool
	}{
		{
			name:       "Yaml valid",
			flagFormat: protocol.FormatYAML,
			args: args{
				loadedFlags: yamlFile,
			},
			expected: map[string]flagdef.InternalFlag{
				fixtures.FlagKeyTest: {
					Variations: &map[string]*any{
						fixtures.FalseVar: new(any(false)),
						trueVar:           new(any(true)),
					},
					Rules: &[]flagdef.Rule{
						{
							Query: new(fixtures.QueryKeyEqRandomKey),
							Percentages: &map[string]float64{
								fixtures.FalseVar: 0,
								trueVar:           100,
							},
						},
					},
					DefaultRule: &flagdef.Rule{
						VariationResult: new(fixtures.FalseVar),
					},
					TrackEvents: new(false),
				},
			},
			wantErr: false,
		},
		{
			name:       "Yaml multiple flags",
			flagFormat: protocol.FormatYAML,
			args: args{
				loadedFlags: []byte(`
test-flag:
  variations:
    true_var: true
    false_var: false
  targeting:
    - query: key eq "random-key"
      percentage:
        true_var: 100
        false_var: 0
  defaultRule:
    variation: false_var	
  trackEvents: false

test-flag2:
  variations:
    true_var: "true"
    false_var: "false"
  targeting:
    - query: key eq "random-key"
      percentage:
        true_var: 0
        false_var: 100
  defaultRule:
    variation: false_var  
  trackEvents: false
`),
			},
			expected: map[string]flagdef.InternalFlag{
				fixtures.FlagKeyTest: {
					Variations: &map[string]*any{
						fixtures.FalseVar: new(any(false)),
						trueVar:           new(any(true)),
					},
					Rules: &[]flagdef.Rule{
						{
							Query: new(fixtures.QueryKeyEqRandomKey),
							Percentages: &map[string]float64{
								fixtures.FalseVar: 0,
								trueVar:           100,
							},
						},
					},
					DefaultRule: &flagdef.Rule{
						VariationResult: new(fixtures.FalseVar),
					},
					TrackEvents: new(false),
				},
				"test-flag2": {
					Variations: &map[string]*any{
						fixtures.FalseVar: new(any(fixtures.FalseLiteral)),
						trueVar:           new(any(fixtures.TrueLiteral)),
					},
					Rules: &[]flagdef.Rule{
						{
							Query: new(fixtures.QueryKeyEqRandomKey),
							Percentages: &map[string]float64{
								fixtures.FalseVar: 100,
								trueVar:           0,
							},
						},
					},
					DefaultRule: &flagdef.Rule{
						VariationResult: new(fixtures.FalseVar),
					},
					TrackEvents: new(false),
				},
			},
			wantErr: false,
		},
		{
			name:       "empty",
			flagFormat: protocol.FormatYAML,
			args: args{
				loadedFlags: []byte(``),
			},
			expected: map[string]flagdef.InternalFlag{},
			wantErr:  false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fCache := cache.New(notification.NewDispatcher([]notifier.Notifier{}), "", nil)

			newFlags, err := dto.ConvertToFlagStruct(tt.args.loadedFlags, tt.flagFormat)
			if tt.wantErr {
				assert.Error(t, err)

				return
			}

			fCache.UpdateCache(t.Context(), newFlags, true)

			allFlags, err := fCache.AllFlags()
			if tt.wantErr {
				assert.Error(t, err, updateCacheErrorVWantErr, err, tt.wantErr)

				return
			}

			require.NoError(t, err)

			// If no error we compare with expected
			for key, expected := range tt.expected {
				got := allFlags[key]
				assert.Equal(
					t,
					&expected,
					unresolved(got),
				)
			}

			require.NoError(t, fCache.Close(t.Context()))
		})
	}
}

func Test_cacheManager_GetLatestUpdateDate(t *testing.T) {
	t.Parallel()

	loadedFlags := []byte(`test-flag:
  variations:
    true_var: true
    false_var: false
  targeting:
    - query: key eq "random-key"
      percentage:
        true_var: 100
        false_var: 0
  defaultRule:
    variation: false_var	
  trackEvents: false
`)

	fCache := cache.New(notification.NewDispatcher([]notifier.Notifier{}), "", nil)
	timeBefore := fCache.GetLatestUpdateDate()
	//nolint:errcheck // error is intentionally ignored; test asserts resulting state or logs
	newFlags, _ := dto.ConvertToFlagStruct(loadedFlags, protocol.FormatYAML)
	fCache.UpdateCache(t.Context(), newFlags, true)
	timeAfter := fCache.GetLatestUpdateDate()

	assert.True(t, timeBefore.Before(timeAfter))
}

func Test_persistCacheAndRestartCacheWithIt(t *testing.T) {
	t.Parallel()

	file, err := os.CreateTemp(t.TempDir(), "")
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = file.Close() }()

	// We start without any cache and we persist it on disk
	loadedFlags := []byte(`test-flag:
  variations:
    true_var: true
    false_var: false
  targeting:
    - query: key eq "random-key"
      percentage:
        true_var: 100
        false_var: 0
  defaultRule:
    variation: false_var	
  trackEvents: false
`)
	loadedFlagsMap := map[string]dto.DTO{}
	err = yaml.Unmarshal(loadedFlags, &loadedFlagsMap)
	require.NoError(t, err)

	fCache := cache.New(notification.NewDispatcher([]notifier.Notifier{}), file.Name(), nil)
	fCache.UpdateCache(t.Context(), loadedFlagsMap, true)
	allFlags1, err := fCache.AllFlags()
	require.NoError(t, err)

	// the go routine writes the file: wait until it holds the flag
	require.Eventually(t, func() bool {
		written, readErr := os.ReadFile(file.Name())

		persisted := map[string]dto.DTO{}

		return readErr == nil && yaml.Unmarshal(written, &persisted) == nil && len(persisted) == len(loadedFlagsMap)
	}, 30*time.Second, 5*time.Millisecond, "the cache file was never written")

	// we start a new cache with the file persisted
	fCache2 := cache.New(notification.NewDispatcher([]notifier.Notifier{}), "", nil)
	content, err := os.ReadFile(file.Name())
	require.NoError(t, err)

	loadedFlagsMap2 := map[string]dto.DTO{}
	err = yaml.Unmarshal(content, &loadedFlagsMap2)
	require.NoError(t, err)
	require.Len(t, loadedFlagsMap2, 1)
	fCache2.UpdateCache(t.Context(), loadedFlagsMap2, true)
	allFlags2, err := fCache2.AllFlags()
	require.NoError(t, err)

	// Compare the 2 caches
	assert.Equal(t, unresolvedAll(allFlags1), unresolvedAll(allFlags2))
}

// unresolved is the flag without the evaluators that validating it kept on its rules: they belong to the Service that
// validated the flag, and are not part of what the flag says. It is nil for something that is not an InternalFlag.
func unresolved(f flagdef.Flag) *flagdef.InternalFlag {
	//nolint:errcheck // optional type assertion; zero value fails assertion
	flg, _ := f.(*flagdef.InternalFlag)
	if flg == nil {
		return nil
	}

	out := flg.DeepCopy()
	if out.Rules != nil {
		for i := range *out.Rules {
			(*out.Rules)[i].Resolved = nil
		}
	}

	return out
}

func unresolvedAll(flags map[string]flagdef.Flag) map[string]*flagdef.InternalFlag {
	out := make(map[string]*flagdef.InternalFlag, len(flags))
	for key, flg := range flags {
		out[key] = unresolved(flg)
	}

	return out
}

func TestCacheManager_UpdateCache(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		initialFlags map[string]dto.DTO
		updatedFlags map[string]dto.DTO
		wantFlags    []string
	}{
		{
			name: "Update existing flags",
			initialFlags: map[string]dto.DTO{
				fixtures.FlagKeyOne: {
					Variations: &map[string]*any{},
					DefaultRule: &flagdef.Rule{
						VariationResult: new(fixtures.TrueLiteral),
					},
					TrackEvents:     nil,
					Disable:         nil,
					Version:         nil,
					Converter:       nil,
					Rules:           nil,
					BucketingKey:    nil,
					Scheduled:       nil,
					Experimentation: nil,
					Metadata:        nil,
					SpanAttributes:  nil,
				},
			},
			updatedFlags: map[string]dto.DTO{
				fixtures.FlagKeyOne: {
					Variations: &map[string]*any{
						fixtures.TrueLiteral: new(any(true)),
					},
					DefaultRule: &flagdef.Rule{
						VariationResult: new(fixtures.TrueLiteral),
					},
					TrackEvents:     nil,
					Disable:         nil,
					Version:         nil,
					Converter:       nil,
					Rules:           nil,
					BucketingKey:    nil,
					Scheduled:       nil,
					Experimentation: nil,
					Metadata:        nil,
					SpanAttributes:  nil,
				},
				fixtures.FlagKeyTwo: {
					Variations: &map[string]*any{
						fixtures.FalseLiteral: new(any(false)),
					},
					DefaultRule: &flagdef.Rule{
						VariationResult: new(fixtures.FalseLiteral),
					},
					TrackEvents:     nil,
					Disable:         nil,
					Version:         nil,
					Converter:       nil,
					Rules:           nil,
					BucketingKey:    nil,
					Scheduled:       nil,
					Experimentation: nil,
					Metadata:        nil,
					SpanAttributes:  nil,
				},
			},
			wantFlags: []string{fixtures.FlagKeyOne, fixtures.FlagKeyTwo},
		},
		{
			name:         "Empty initial flags",
			initialFlags: map[string]dto.DTO{},
			updatedFlags: map[string]dto.DTO{
				fixtures.FlagKeyOne: {
					Variations: &map[string]*any{
						fixtures.TrueLiteral: new(any(true)),
					},
					DefaultRule: &flagdef.Rule{
						VariationResult: new(fixtures.TrueLiteral),
					},
					TrackEvents:     nil,
					Disable:         nil,
					Version:         nil,
					Converter:       nil,
					Rules:           nil,
					BucketingKey:    nil,
					Scheduled:       nil,
					Experimentation: nil,
					Metadata:        nil,
					SpanAttributes:  nil,
				},
			},
			wantFlags: []string{fixtures.FlagKeyOne},
		},
		{
			name: "Remove a flag",
			initialFlags: map[string]dto.DTO{
				fixtures.FlagKeyOne: {
					Variations: &map[string]*any{
						fixtures.TrueLiteral: new(any(true)),
					},
					DefaultRule: &flagdef.Rule{
						VariationResult: new(fixtures.TrueLiteral),
					},
					TrackEvents:     nil,
					Disable:         nil,
					Version:         nil,
					Converter:       nil,
					Rules:           nil,
					BucketingKey:    nil,
					Scheduled:       nil,
					Experimentation: nil,
					Metadata:        nil,
					SpanAttributes:  nil,
				},
				fixtures.FlagKeyTwo: {
					Variations: &map[string]*any{
						fixtures.FalseLiteral: new(any(false)),
					},
					DefaultRule: &flagdef.Rule{
						VariationResult: new(fixtures.FalseLiteral),
					},
					TrackEvents:     nil,
					Disable:         nil,
					Version:         nil,
					Converter:       nil,
					Rules:           nil,
					BucketingKey:    nil,
					Scheduled:       nil,
					Experimentation: nil,
					Metadata:        nil,
					SpanAttributes:  nil,
				},
			},
			updatedFlags: map[string]dto.DTO{
				fixtures.FlagKeyOne: {
					Variations: &map[string]*any{
						fixtures.TrueLiteral: new(any(true)),
					},
					DefaultRule: &flagdef.Rule{
						VariationResult: new(fixtures.TrueLiteral),
					},
					TrackEvents:     nil,
					Disable:         nil,
					Version:         nil,
					Converter:       nil,
					Rules:           nil,
					BucketingKey:    nil,
					Scheduled:       nil,
					Experimentation: nil,
					Metadata:        nil,
					SpanAttributes:  nil,
				},
			},
			wantFlags: []string{fixtures.FlagKeyOne},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Test UpdateCache without notification
			mockNotificationService := &mock.NotificationService{}
			cacheMgr := cache.New(
				mockNotificationService,
				"",
				slog.Default(),
			)

			cacheMgr.UpdateCache(t.Context(), tt.initialFlags, false)

			cacheMgr.UpdateCache(t.Context(), tt.updatedFlags, false)
			assert.Equal(
				t,
				0,
				mockNotificationService.GetNotifyCalls(),
				"Notify should not be called for UpdateCache",
			)

			flags, err := cacheMgr.AllFlags()
			require.NoError(t, err)
			assert.ElementsMatch(t, tt.wantFlags, slices.Collect(maps.Keys(flags)),
				"Cache should hold the updated flags")

			// Test UpdateCacache with notification
			mockNotificationService = &mock.NotificationService{}
			cacheMgr = cache.New(
				mockNotificationService,
				"",
				slog.Default(),
			)

			cacheMgr.UpdateCache(t.Context(), tt.initialFlags, false)

			cacheMgr.UpdateCache(t.Context(), tt.updatedFlags, true)
			assert.Equal(
				t,
				1,
				mockNotificationService.GetNotifyCalls(),
				"Notify should be called once for UpdateCache with notification",
			)

			flags, err = cacheMgr.AllFlags()
			require.NoError(t, err)
			assert.ElementsMatch(t, tt.wantFlags, slices.Collect(maps.Keys(flags)),
				"Cache should hold the updated flags")
		})
	}
}

// GetFlag and AllFlags are lock free and must see a complete cache while UpdateCache replaces it.
func Test_CacheManager_ReadWhileUpdating(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		flags     int
		close     bool
		wantFlags int
	}{
		{name: "10 flags", flags: 10, wantFlags: 10},
		{name: "200 flags", flags: 200, wantFlags: 200},
		{name: "readers racing with Close", flags: 10, close: true, wantFlags: 10},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flags := map[string]dto.DTO{}
			maps.Copy(flags, benchFlagsMap(t, tt.flags))

			mgr := cache.New(nil, "", slog.New(slog.DiscardHandler))
			mgr.UpdateCache(t.Context(), flags, false)

			var (
				stop atomic.Bool
				wg   sync.WaitGroup
			)
			for range 4 {
				wg.Go(func() {
					for !stop.Load() {
						readCompleteCache(t, mgr, tt.wantFlags, tt.close)
					}
				})
			}

			for range 50 {
				mgr.UpdateCache(t.Context(), flags, false)
			}

			if tt.close {
				require.NoError(t, mgr.Close(t.Context()))
			}

			stop.Store(true)
			wg.Wait()
		})
	}
}

// readCompleteCache reads one flag and all the flags, and checks that they are complete. Only a reader racing with
// Close (mayFail) may see the "not initialised" error.
func readCompleteCache(t *testing.T, mgr *cache.Manager, wantFlags int, mayFail bool) {
	t.Helper()

	f, err := mgr.GetFlag(flagOne)
	if err == nil {
		assert.NotNil(t, f)
	} else if !mayFail {
		assert.Fail(t, "get the flag", "%v", err)
	}

	all, err := mgr.AllFlags()
	if err == nil {
		assert.Len(t, all, wantFlags)
	} else if !mayFail {
		assert.Fail(t, "get all the flags", "%v", err)
	}
}

func persistFlags(t *testing.T) map[string]dto.DTO {
	t.Helper()

	flags := map[string]dto.DTO{}
	require.NoError(t, yaml.Unmarshal([]byte(`f:
  variations:
    A: true
    B: false
  defaultRule:
    variation: A
`), &flags))

	return flags
}

func TestCacheManagerPersist(t *testing.T) {
	t.Parallel()

	const sentinel = "sentinel"

	tests := []struct {
		fileInDir   func(dir string) string
		flags       func(t *testing.T) map[string]dto.DTO
		wantContent func(t *testing.T, path string)
		name        string
		wantMessage string
		existing    bool
	}{
		{
			name:        "the flags are written to the persistent file",
			fileInDir:   func(dir string) string { return filepath.Join(dir, persistYaml) },
			flags:       persistFlags,
			wantMessage: "Flags cache persisted to file",
			wantContent: func(t *testing.T, path string) {
				t.Helper()

				b, err := os.ReadFile(path)
				require.NoError(t, err)
				assert.Contains(t, string(b), "variations")
			},
		},
		{
			name:        "an unchanged cache does not rewrite the file",
			fileInDir:   func(dir string) string { return filepath.Join(dir, persistYaml) },
			existing:    true,
			flags:       func(*testing.T) map[string]dto.DTO { return map[string]dto.DTO{} },
			wantMessage: "No change in the cache, skipping the persist",
			wantContent: func(t *testing.T, path string) {
				t.Helper()

				b, err := os.ReadFile(path)
				require.NoError(t, err)
				assert.Equal(t, sentinel, string(b))
			},
		},
		{
			name:        "a file that cannot be written is logged",
			fileInDir:   func(dir string) string { return filepath.Join(dir, "missing-dir", persistYaml) },
			flags:       persistFlags,
			wantMessage: "Error while writing flags to file",
			wantContent: func(t *testing.T, path string) {
				t.Helper()

				_, err := os.Stat(path)
				assert.ErrorIs(t, err, os.ErrNotExist)
			},
		},
		{
			// the temporary file would have a name longer than the file system allows: the write fails before the
			// target is touched
			name:        "a failed write leaves the old content and no other file",
			fileInDir:   func(dir string) string { return filepath.Join(dir, strings.Repeat("a", 250)) },
			existing:    true,
			flags:       persistFlags,
			wantMessage: "Error while writing flags to file",
			wantContent: func(t *testing.T, path string) {
				t.Helper()

				b, err := os.ReadFile(path)
				require.NoError(t, err)
				assert.Equal(t, sentinel, string(b))

				entries, err := os.ReadDir(filepath.Dir(path))
				require.NoError(t, err)
				assert.Len(t, entries, 1)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			path := tt.fileInDir(t.TempDir())
			if tt.existing {
				require.NoError(t, os.WriteFile(path, []byte(sentinel), 0o600))
			}

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			m := cache.New(notification.NewDispatcher([]notifier.Notifier{}), path, logger)

			m.UpdateCache(logctx.With(t.Context(), logger), tt.flags(t), false)
			require.NoError(t, m.Close(t.Context())) // waits for the persistence goroutine

			entries := logs.All()
			require.Len(t, entries, 1, logs.Dump())
			assert.Equal(t, tt.wantMessage, entries[0].Message)
			tt.wantContent(t, path)
		})
	}
}

func TestCacheManagerReadsAfterClose(t *testing.T) {
	t.Parallel()

	m := cache.New(notification.NewDispatcher([]notifier.Notifier{}), "", nil)
	require.NoError(t, m.Close(t.Context()))

	_, err := m.AllFlags()
	require.ErrorContains(t, err, "before the initialisation")
	_, err = m.GetFlag("f")
	assert.ErrorContains(t, err, "before the initialisation")
}

// A reader of the persistent file sees a whole file at every moment of the writes, and the file keeps its mode.
func TestCacheManagerPersistReaderNeverSeesAPartialFile(t *testing.T) {
	t.Parallel()

	const rounds = 30

	path := filepath.Join(t.TempDir(), persistYaml)
	require.NoError(t, os.WriteFile(path, []byte("{}\n"), 0o640))

	manager := cache.New(notification.NewDispatcher([]notifier.Notifier{}), path, nil)

	var (
		stop     atomic.Bool
		readers  sync.WaitGroup
		partials atomic.Int64
	)

	readers.Go(func() {
		for !stop.Load() {
			b, err := os.ReadFile(path)
			parsed := map[string]dto.DTO{}

			if err != nil || yaml.Unmarshal(b, &parsed) != nil {
				partials.Add(1)
			}
		}
	})

	for i := range rounds {
		flags := map[string]dto.DTO{}
		for j := range 200 {
			flags["flag-"+strconv.Itoa(i)+"-"+strconv.Itoa(j)] = persistFlags(t)["f"]
		}

		manager.UpdateCache(t.Context(), flags, false)
	}

	require.NoError(t, manager.Close(t.Context())) // waits for the persistence goroutines
	stop.Store(true)
	readers.Wait()

	assert.Zero(t, partials.Load(), "a read saw a missing or partial file")

	info, err := os.Stat(path)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o640), info.Mode().Perm())
}

func TestCacheManagerPersistDoesNotInheritSymlinkMode(t *testing.T) {
	t.Parallel()

	if runtime.GOOS == "windows" {
		t.Skip("POSIX file permissions are not enforced on Windows")
	}

	const (
		regularMode os.FileMode = 0o640
		targetMode  os.FileMode = 0o644
		persistMode os.FileMode = 0o600
	)

	tests := []struct {
		name     string
		symlink  bool
		wantPerm os.FileMode
	}{
		{name: "regular file keeps mode 0640", symlink: false, wantPerm: regularMode},
		{name: "symlink target mode is not inherited and becomes 0600", symlink: true, wantPerm: persistMode},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			persistPath := filepath.Join(dir, persistYaml)
			targetPath := filepath.Join(dir, "target.yaml")
			origTarget := []byte("untouched: true\n")

			if tt.symlink {
				require.NoError(t, os.WriteFile(targetPath, origTarget, targetMode))
				require.NoError(t, os.Chmod(targetPath, targetMode))
				require.NoError(t, os.Symlink(targetPath, persistPath))
			} else {
				require.NoError(t, os.WriteFile(persistPath, []byte("{}\n"), regularMode))
				require.NoError(t, os.Chmod(persistPath, regularMode))
			}

			manager := cache.New(notification.NewDispatcher([]notifier.Notifier{}), persistPath, nil)
			manager.UpdateCache(t.Context(), persistFlags(t), false)
			require.NoError(t, manager.Close(t.Context()))

			info, err := os.Lstat(persistPath)
			require.NoError(t, err)
			assert.True(t, info.Mode().IsRegular())
			assert.Equal(t, tt.wantPerm, info.Mode().Perm())

			if tt.symlink {
				gotTarget, readErr := os.ReadFile(targetPath)
				require.NoError(t, readErr)
				assert.Equal(t, origTarget, gotTarget)

				targetInfo, statErr := os.Stat(targetPath)
				require.NoError(t, statErr)
				assert.Equal(t, targetMode, targetInfo.Mode().Perm())
			}
		})
	}
}
