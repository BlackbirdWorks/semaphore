package flagdef_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/rules/parser"
)

const (
	lateSegment = "late"
	// rulesLateQuery is a Rules query that targets the segment "late", jsonLogicLateQuery the same in JsonLogic.
	rulesLateQuery     = `targetingKey in segment("late")`
	jsonLogicLateQuery = `{"inSegment": [{"var": "targetingKey"}, "late"]}`
	// escapedLateQuery writes the operator with a JSON escape: it has no literal marker of the operation.
	escapedLateQuery = `{"\u0069nSegment": [{"var": "targetingKey"}, "late"]}`
)

// A validated flag evaluates the segment queries of its rules and of its scheduled steps, whatever the format of the
// query and the way it is written: the step is only due from its date.
func TestInternalFlag_Value_SegmentQueriesOfAValidatedFlag(t *testing.T) {
	t.Parallel()

	base := clocktest.Instant()

	tests := []struct {
		name        string
		query       string
		wantVariant string
		wantNames   []string
		offset      time.Duration
		inStep      bool
	}{
		{name: "rules query of a rule", query: rulesLateQuery, wantVariant: "on", wantNames: []string{lateSegment}},
		{
			name:        "jsonlogic query of a rule",
			query:       jsonLogicLateQuery,
			wantVariant: "on",
			wantNames:   []string{lateSegment},
		},
		{
			name:        "jsonlogic query with an escaped operator",
			query:       escapedLateQuery,
			wantVariant: "on",
			wantNames:   []string{lateSegment},
		},
		{
			name: "rules query of a step that is due", query: rulesLateQuery, inStep: true, offset: time.Hour,
			wantVariant: "on", wantNames: []string{lateSegment},
		},
		{
			name: "rules query of a step that is not due yet", query: rulesLateQuery, inStep: true, offset: -time.Hour,
			wantVariant: variantOff, wantNames: []string{lateSegment},
		},
		{
			name: "jsonlogic query of a step that is due", query: jsonLogicLateQuery, inStep: true, offset: time.Hour,
			wantVariant: "on", wantNames: []string{lateSegment},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			flg := onOffFlag(queryRule("r0", `age gt 1`))

			if tt.inStep {
				patch := flagdef.InternalFlag{Rules: &[]flagdef.Rule{{Name: new("r0"), Query: new(tt.query)}}}
				flg.Scheduled = &[]flagdef.ScheduledStep{{Date: flagspec.UTCPtr(base), InternalFlag: patch}}
			} else {
				(*flg.Rules)[0].Query = new(tt.query)
			}

			require.NoError(t, flg.IsValid(svc))
			assert.Equal(t, tt.wantNames, flg.SegmentNames(svc))
			assert.True(t, flg.UsesSegments(svc))

			provider := segment.NewMemoryProvider(map[string][]string{lateSegment: {"k"}})

			// the same evaluation twice: the second one reads what the first one left in the Service
			for range 2 {
				_, details := flg.Value(
					"f",
					atDate(ffcontext.NewEvaluationContext("k"), base.Add(tt.offset)),
					flagdef.Context{Service: svc, Segments: provider},
				)
				assert.Equal(t, tt.wantVariant, details.Variant)

				if tt.wantVariant == "on" {
					assert.Equal(t, segment.StatusHealthy, details.SegmentStatus)
				}
			}
		})
	}
}

// TestInternalFlag_UsesSegments checks which queries the flag takes for queries with segment terms: a word segment, or
// the name of the operation inside a string or a variable, is not a term.
func TestInternalFlag_UsesSegments(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		query       string
		want        bool
		wantInvalid bool
	}{
		{name: "a call", query: `key in segment("a")`, want: true},
		{name: "an invalid call is refused by the validation", query: `key in segment(a)`, wantInvalid: true},
		{name: "an attribute named segment", query: `segment eq "x"`},
		{name: "an attribute named segment in a list", query: `segment in ["a"]`},
		{name: "the text in a string", query: `name eq "segment(\"a\")"`},
		{name: "a nested attribute", query: `a.segment eq "x"`},
		{name: "a string that looks like a call", query: `k eq "segment(x)"`},
		{name: "no segment at all", query: `age gt 1`},
		{name: "json with the operation", query: `{"inSegment": [{"var": "k"}, "a"]}`, want: true},
		{
			name:  "json with the operation, nested",
			query: `{"and": [{"!": {"inSegment": [{"var": "k"}, "a"]}}]}`,
			want:  true,
		},
		{name: "json with the text in a string", query: `{"==": [{"var": "k"}, "inSegment"]}`},
		{name: "json with a variable named like it", query: `{"==": [{"var": "inSegment"}, 1]}`},
		{name: "json without it", query: `{"==": [{"var": "k"}, 1]}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			flag := onOffFlag(queryRule("r", tt.query))

			assert.Equal(t, tt.want, flag.UsesSegments(svc))

			err := flag.IsValid(svc)
			if tt.wantInvalid {
				require.ErrorContains(t, err, "segment")
			}
		})
	}
}

func TestSegmentStateConstantsAgreeWithTheParser(t *testing.T) {
	t.Parallel()

	assert.Equal(t, uint8(segment.Unknown), uint8(parser.SegmentUnknown))
	assert.Equal(t, uint8(segment.NotMember), uint8(parser.SegmentNotMember))
	assert.Equal(t, uint8(segment.Member), uint8(parser.SegmentMember))
}

// staleProvider answers from a memory set and reports whether its data is older than it should be.
type staleProvider struct {
	segment.NoCapabilities

	inner segment.Provider
	stale bool
}

func (p staleProvider) Contains(ctx context.Context, lookups []segment.Lookup) error {
	err := p.inner.Contains(ctx, lookups)
	if err != nil {
		return fmt.Errorf("contains: %w", err)
	}

	return nil
}

func (p staleProvider) Stale() bool { return p.stale }

// A provider that serves a last known good set reports STALE: the answers are used, the status says they are old.
func TestSegmentStatusStale(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		key         string
		wantVariant string
		wantStatus  segment.Status
		stale       bool
	}{
		{name: "fresh member", key: keyAlice, wantVariant: variantOn, wantStatus: segment.StatusHealthy},
		{
			name: "stale member is still a member", key: keyAlice, stale: true,
			wantVariant: variantOn, wantStatus: segment.StatusStale,
		},
		{
			name: "stale non member", key: keyBob, stale: true,
			wantVariant: variantOff, wantStatus: segment.StatusStale,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			provider := staleProvider{
				inner: segment.NewMemoryProvider(map[string][]string{segBeta: {keyAlice}}),
				stale: tt.stale,
			}
			svc := flagdef.NewService()
			flag := onOffFlag(queryRule("r", nikunjyInclude))
			require.NoError(t, flag.IsValid(svc))

			_, details := flag.Value(
				"f", ffcontext.NewEvaluationContext(tt.key), flagdef.Context{Service: svc, Segments: provider},
			)

			assert.Equal(t, tt.wantVariant, details.Variant)
			assert.Equal(t, tt.wantStatus, details.SegmentStatus)
		})
	}
}

// panicsOnStale answers and then panics when it is asked whether it is stale.
type panicsOnStale struct {
	segment.NoCapabilities

	inner segment.Provider
}

func (p panicsOnStale) Contains(ctx context.Context, lookups []segment.Lookup) error {
	err := p.inner.Contains(ctx, lookups)
	if err != nil {
		return fmt.Errorf("contains: %w", err)
	}

	return nil
}

func (panicsOnStale) Stale() bool { panic("stale") }

// A provider that panics in Stale is not trusted: the answers are unanswered, the failure policy applies and the
// status is STORE_ERROR; the rule does not become false as a whole.
func TestSegmentStalePanicIsAProviderPanic(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		query       string
		wantVariant string
	}{
		{name: "member is not a member", query: nikunjyInclude, wantVariant: variantOff},
		{name: "negated: matches", query: nikunjyExclude, wantVariant: variantOn},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			provider := panicsOnStale{inner: segment.NewMemoryProvider(map[string][]string{segBeta: {keyAlice}})}
			svc := flagdef.NewService()
			flag := onOffFlag(queryRule("r", tt.query))
			require.NoError(t, flag.IsValid(svc))

			_, details := flag.Value(
				"f", ffcontext.NewEvaluationContext(keyAlice), flagdef.Context{Service: svc, Segments: provider},
			)

			assert.Equal(t, tt.wantVariant, details.Variant)
			assert.Equal(t, segment.StatusStoreError, details.SegmentStatus)
		})
	}
}

// Capabilities states the behaviour of the fake.
func (p staleProvider) Capabilities() segment.Capabilities {
	return segment.Capabilities{Stale: p}
}

// Capabilities states the behaviour of the fake.
func (p panicsOnStale) Capabilities() segment.Capabilities {
	return segment.Capabilities{Stale: p}
}

// recordsCalls is a provider that records the segments that it is asked and answers NotMember.
type recordsCalls struct {
	segment.NoCapabilities

	got *[]string
}

func (p recordsCalls) Contains(_ context.Context, lookups []segment.Lookup) error {
	for i := range lookups {
		*p.got = append(*p.got, lookups[i].Segment)
		lookups[i].State = segment.NotMember
	}

	return nil
}

func staticCatalog(t *testing.T) *segment.Catalog {
	t.Helper()

	catalog, err := segment.NewCatalogWithSets(
		map[string]*segment.MemberSet{segBeta: segment.NewMemberSet([]string{keyAlice})},
		segment.Definition{Name: segBeta},
		segment.Definition{Name: segChurned, Dynamic: true},
	)
	require.NoError(t, err)

	return catalog
}

// A static segment of the catalog of the evaluation is answered from memory: the provider is not called for it,
// and a dynamic segment of the same rule still goes to the provider.
func TestStaticSegmentsAreAnsweredFromMemory(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		query       string
		key         string
		wantVariant string
		wantAsked   []string
		wantStatus  segment.Status
	}{
		{
			name:        nameMember,
			query:       nikunjyInclude,
			key:         keyAlice,
			wantVariant: variantOn,
			wantStatus:  segment.StatusHealthy,
		},
		{
			name:        "not a member",
			query:       nikunjyInclude,
			key:         keyBob,
			wantVariant: variantOff,
			wantStatus:  segment.StatusHealthy,
		},
		{
			name: "negated, not a member", query: nikunjyExclude, key: keyBob,
			wantVariant: variantOn, wantStatus: segment.StatusHealthy,
		},
		{
			name:        "static and dynamic: only the dynamic one is asked",
			query:       `targetingKey in segment("beta") or targetingKey in segment("churned")`,
			key:         keyBob,
			wantVariant: variantOff,
			wantStatus:  segment.StatusHealthy,
			wantAsked:   []string{segChurned},
		},
		{
			name:        "static member: the dynamic term of the rule is still asked, the static answer stands",
			query:       `targetingKey in segment("beta") or targetingKey in segment("churned")`,
			key:         keyAlice,
			wantVariant: variantOn,
			wantStatus:  segment.StatusHealthy,
			wantAsked:   []string{segChurned},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var asked []string

			flag := onOffFlag(queryRule("r", tt.query))
			svc := flagdef.NewService()
			require.NoError(t, flag.IsValid(svc))

			_, details := flag.Value("f", ffcontext.NewEvaluationContext(tt.key), flagdef.Context{
				Service: svc, SegmentCatalog: staticCatalog(t), Segments: recordsCalls{got: &asked},
			})

			assert.Equal(t, tt.wantVariant, details.Variant)
			assert.Equal(t, tt.wantStatus, details.SegmentStatus)
			assert.Equal(t, tt.wantAsked, asked)
		})
	}
}

// A dynamic segment with no provider answers by the default and reports NOT_CONFIGURED.
func TestDynamicSegmentWithoutProviderIsNotConfigured(t *testing.T) {
	t.Parallel()

	flag := onOffFlag(queryRule("r", `targetingKey in segment("churned")`))
	svc := flagdef.NewService()
	require.NoError(t, flag.IsValid(svc))

	_, details := flag.Value("f", ffcontext.NewEvaluationContext(keyAlice), flagdef.Context{
		Service: svc, SegmentCatalog: staticCatalog(t),
	})

	assert.Equal(t, variantOff, details.Variant)
	assert.Equal(t, segment.StatusNotConfigured, details.SegmentStatus)
}
