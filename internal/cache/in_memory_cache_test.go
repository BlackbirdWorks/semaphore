package cache_test

import (
	"bytes"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/cache"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

func TestAll(t *testing.T) {
	t.Parallel()

	tests := []struct {
		param map[string]dto.DTO
		want  map[string]flagdef.Flag
		name  string
	}{
		{
			name: "all with 1 flag",
			param: map[string]dto.DTO{
				fixtures.PlaceholderTest: {
					Variations: &map[string]*any{
						fixtures.VariationTrue:    new(any(fixtures.TrueLiteral)),
						fixtures.VariationFalse:   new(any(fixtures.FalseLiteral)),
						fixtures.VariationDefault: new(any(fixtures.FlagsetDefault)),
					},
					DefaultRule: &flagdef.Rule{
						Percentages: &map[string]float64{
							fixtures.VariationTrue:  40,
							fixtures.VariationFalse: 60,
						},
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
			want: map[string]flagdef.Flag{
				fixtures.PlaceholderTest: &flagdef.InternalFlag{
					Variations: &map[string]*any{
						fixtures.VariationDefault: new(any(fixtures.FlagsetDefault)),
						fixtures.VariationFalse:   new(any(fixtures.FalseLiteral)),
						fixtures.VariationTrue:    new(any(fixtures.TrueLiteral)),
					},
					DefaultRule: &flagdef.Rule{
						Percentages: &map[string]float64{
							fixtures.VariationFalse: 60,
							fixtures.VariationTrue:  40,
						},
					},
				},
			},
		},
		{
			name: "all with multiple flags",
			param: map[string]dto.DTO{
				fixtures.PlaceholderTest: {
					Variations: &map[string]*any{
						fixtures.VariationTrue:    new(any(fixtures.TrueLiteral)),
						fixtures.VariationFalse:   new(any(fixtures.FalseLiteral)),
						fixtures.VariationDefault: new(any(fixtures.FlagsetDefault)),
					},
					DefaultRule: &flagdef.Rule{
						Name: new(fixtures.RuleDefault),
						Percentages: &map[string]float64{
							fixtures.VariationTrue:  40,
							fixtures.VariationFalse: 60,
						},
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
				"test1": {
					Variations: &map[string]*any{
						fixtures.VariationTrue:    new(any(true)),
						fixtures.VariationFalse:   new(any(false)),
						fixtures.VariationDefault: new(any(false)),
					},
					DefaultRule: &flagdef.Rule{
						Name: new(fixtures.RuleDefault),
						Percentages: &map[string]float64{
							fixtures.VariationTrue:  30,
							fixtures.VariationFalse: 70,
						},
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
			want: map[string]flagdef.Flag{
				fixtures.PlaceholderTest: &flagdef.InternalFlag{
					Variations: &map[string]*any{
						fixtures.VariationDefault: new(any(fixtures.FlagsetDefault)),
						fixtures.VariationFalse:   new(any(fixtures.FalseLiteral)),
						fixtures.VariationTrue:    new(any(fixtures.TrueLiteral)),
					},
					DefaultRule: &flagdef.Rule{
						Name: new(fixtures.RuleDefault),
						Percentages: &map[string]float64{
							fixtures.VariationFalse: 60,
							fixtures.VariationTrue:  40,
						},
					},
				},
				"test1": &flagdef.InternalFlag{
					Variations: &map[string]*any{
						fixtures.VariationDefault: new(any(false)),
						fixtures.VariationFalse:   new(any(false)),
						fixtures.VariationTrue:    new(any(true)),
					},
					DefaultRule: &flagdef.Rule{
						Name: new(fixtures.RuleDefault),
						Percentages: &map[string]float64{
							fixtures.VariationFalse: 70,
							fixtures.VariationTrue:  30,
						},
					},
				},
			},
		},
		{
			name:  "empty",
			param: map[string]dto.DTO{},
			want:  map[string]flagdef.Flag{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c := cache.NewInMemoryCache(flagdef.NewService())
			c.Init(t.Context(), tt.param)
			assert.Equal(t, tt.want, c.All())
		})
	}
}

func TestCopy(t *testing.T) {
	t.Parallel()

	tests := []struct {
		param map[string]dto.DTO
		name  string
		// wantEqual is whether the copy equals the cache it was taken from
		wantEqual bool
	}{
		{
			name:      "copy with 1 flag",
			wantEqual: true,
			param: map[string]dto.DTO{
				fixtures.PlaceholderTest: {
					Variations: &map[string]*any{
						fixtures.VariationTrue:    new(any(fixtures.TrueLiteral)),
						fixtures.VariationFalse:   new(any(fixtures.FalseLiteral)),
						fixtures.VariationDefault: new(any(fixtures.FlagsetDefault)),
					},
					DefaultRule: &flagdef.Rule{
						Name: new(fixtures.RuleDefault),
						Percentages: &map[string]float64{
							fixtures.VariationTrue:  40,
							fixtures.VariationFalse: 60,
						},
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
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c := cache.NewInMemoryCache(flagdef.NewService())
			c.Init(t.Context(), tt.param)
			got := c.Copy(t.Context())
			assert.Equal(t, tt.wantEqual, assert.ObjectsAreEqual(c, got))
		})
	}
}

func TestCopy_SharesNothingWithTheCache(t *testing.T) {
	t.Parallel()

	flags, err := dto.ConvertToFlagStruct([]byte(`my-flag:
  variations: {on: true, off: false}
  defaultRule:
    percentage: {on: 40, off: 60}
`), protocol.FormatYAML)
	require.NoError(t, err)

	memory := cache.NewInMemoryCache(flagdef.NewService())
	memory.Init(t.Context(), flags)

	got := memory.Copy(t.Context())

	want := memory.Flags["my-flag"]
	have := got.Flags["my-flag"]
	require.NotNil(t, have)
	assert.NotSame(t, want, have)
	assert.NotSame(t, want.Variations, have.Variations)
	assert.NotSame(t, want.DefaultRule, have.DefaultRule)
	assert.NotSame(t, (*want.Variations)["on"], (*have.Variations)["on"])
	assert.Equal(t, *want.Variations, *have.Variations)
}

func TestInit_LogsAnInvalidFlagThroughTheLoggerOfTheContext(t *testing.T) {
	t.Parallel()

	flags, err := dto.ConvertToFlagStruct([]byte("bad-flag: {}\n"), protocol.FormatYAML)
	require.NoError(t, err)

	logs := &bytes.Buffer{}
	ctx := logctx.With(t.Context(), slog.New(slog.NewTextHandler(logs, nil)))

	memory := cache.NewInMemoryCache(flagdef.NewService())
	memory.Init(ctx, flags)

	assert.Empty(t, memory.Flags)
	assert.Contains(t, logs.String(), "[cache] invalid configuration for flag")
	assert.Contains(t, logs.String(), "key=bad-flag")
}

// The line of an invalid flag carries the attributes of the logger of the context; a context without a logger gives the
// default logger and does not panic.
func TestInit_InvalidFlagLogsWithTheAttributesOfTheContext(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		withLogger bool
	}{
		{name: "the context carries a logger", withLogger: true},
		{name: "the context carries no logger"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flags, err := dto.ConvertToFlagStruct([]byte("bad-flag: {}\n"), protocol.FormatYAML)
			require.NoError(t, err)

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			ctx := t.Context()

			if tt.withLogger {
				ctx = logctx.With(ctx, logger.With(slog.String("probe", "cache")))
			}

			memory := cache.NewInMemoryCache(flagdef.NewService())
			memory.Init(ctx, flags)

			assert.Empty(t, memory.Flags)

			if !tt.withLogger {
				assert.Zero(t, logs.Len())

				return
			}

			entries := logs.FilterMessage("[cache] invalid configuration for flag").All()
			require.Len(t, entries, 1, logs.Dump())
			assert.Equal(t, "cache", entries[0].ContextMap()["probe"])
		})
	}
}
