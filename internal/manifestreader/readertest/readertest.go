package readertest

import (
	"bytes"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

// Names of the cases. They are the names of the subtests and the keys of the table in the documentation.
const (
	CaseReadsEveryKind    = "reads-every-kind"
	CaseChangeReadsOne    = "a-change-reads-only-the-changed-object"
	CaseChecksumMismatch  = "checksum-mismatch"
	CaseMissingObject     = "missing-object"
	CaseInvalidManifest   = "invalid-manifest"
	CaseUnsupportedAPI    = "unsupported-api-version"
	CaseUnsupportedObject = "unsupported-object-version"
	CaseLastKnownGood     = "last-known-good"
	CaseManifestGone      = "manifest-gone-keeps-the-snapshot"
	CaseSteadyStateCost   = "steady-state-costs-one-conditional-request"
)

const (
	betaThree = "beta: 3\n"
	betaNine  = "beta: 9\n"
	betaEight = "beta: 8\n"
)

const (
	generationTwo           = 2
	heldDocs                = 3
	flagSetsMedium          = 20
	flagSetsLarge           = 80
	steadyStateRounds       = 3
	unsupportedAPIVersion   = "semaphore/v999"
	unsupportedObjectNumber = 99
)

type contractCase struct {
	run  func(t TB, fixture Fixture)
	name string
}

func allCases() []contractCase {
	return []contractCase{
		{run: caseReadsEveryKind, name: CaseReadsEveryKind},
		{run: caseChangeReadsOne, name: CaseChangeReadsOne},
		{run: caseChecksumMismatch, name: CaseChecksumMismatch},
		{run: caseMissingObject, name: CaseMissingObject},
		{run: caseInvalidManifest, name: CaseInvalidManifest},
		{run: caseUnsupportedAPI, name: CaseUnsupportedAPI},
		{run: caseUnsupportedObject, name: CaseUnsupportedObject},
		{run: caseLastKnownGood, name: CaseLastKnownGood},
		{run: caseManifestGone, name: CaseManifestGone},
		{run: caseSteadyStateCost, name: CaseSteadyStateCost},
	}
}

// CaseNames returns the names of all cases, sorted.
func CaseNames() []string {
	cases := allCases()
	names := make([]string, 0, len(cases))

	for i := range cases {
		names = append(names, cases[i].name)
	}

	slices.Sort(names)

	return names
}

// Factory returns a fresh, empty fixture: no object of another case is visible. It is called once per case.
type Factory func(t *testing.T) Fixture

// Run runs every case against the stores the factory makes, as parallel subtests of t named after name.
func Run(t *testing.T, name string, factory Factory) {
	t.Helper()

	t.Run(name, func(t *testing.T) {
		for _, current := range allCases() {
			t.Run(current.name, func(t *testing.T) {
				t.Parallel()

				current.run(t, factory(t))
			})
		}
	})
}

// recorder is a [TB] that records instead of failing.
type recorder struct {
	fails []string
	mu    sync.Mutex
}

func (r *recorder) Errorf(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.fails = append(r.fails, fmt.Sprintf(format, args...))
}

// FailNow ends the goroutine of the case, as testing.T.FailNow does.
func (*recorder) FailNow() { runtime.Goexit() }

func (*recorder) Helper() {}

// Check runs the named case against fixture and returns what it reported as failed, and whether the name is a case.
// It exists so that a test can show that the suite catches a broken store.
func Check(name string, fixture Fixture) ([]string, bool) {
	cases := allCases()

	index := slices.IndexFunc(cases, func(c contractCase) bool { return c.name == name })
	if index < 0 {
		return nil, false
	}

	return runRecorded(&cases[index], fixture), true
}

// runRecorded runs the case on a goroutine of its own, as a failed case ends it with FailNow.
func runRecorded(current *contractCase, fixture Fixture) []string {
	rec := &recorder{}
	done := make(chan struct{})

	go func() {
		defer close(done)

		current.run(rec, fixture)
	}()

	<-done

	rec.mu.Lock()
	defer rec.mu.Unlock()

	return slices.Clone(rec.fails)
}

// threeDocs are one document of each kind.
func threeDocs() (doc, doc, doc) {
	return doc{name: "alpha", kind: controlplane.KindFlags, format: controlplane.FormatJSON, content: `{"alpha":1}`},
		doc{name: "beta", kind: controlplane.KindFlagSets, format: controlplane.FormatYAML, content: "beta: 2\n"},
		doc{name: "gamma", kind: controlplane.KindSegments, format: controlplane.FormatJSON, content: `{"gamma":3}`}
}

func states(t TB, docs ...doc) map[string]manifestreader.ObjectState {
	t.Helper()

	out := map[string]manifestreader.ObjectState{}
	for i := range docs {
		out[docs[i].name] = docs[i].state(t)
	}

	return out
}

func keys(calls []call) []string {
	out := make([]string, 0, len(calls))
	for _, c := range calls {
		out = append(out, c.Key)
	}

	slices.Sort(out)

	return out
}

func objectKeys(t TB, docs ...doc) []string {
	t.Helper()

	out := make([]string, 0, len(docs))
	for i := range docs {
		out = append(out, docs[i].entry(t).Key)
	}

	slices.Sort(out)

	return out
}

func caseReadsEveryKind(t TB, fixture Fixture) {
	t.Helper()

	alpha, beta, gamma := threeDocs()

	run := start(t, fixture, "kinds")
	defer run.stop()

	run.publish(1, alpha, beta, gamma)

	calls := run.round()

	assert.Equal(t, snapOf(1, states(t, alpha, beta, gamma)), run.snapshot(),
		"the manifest and the documents of every kind are read as they were published")
	require.NotEmpty(t, calls, "the round requests the manifest")
	assert.Equal(t, call{Key: run.key}, calls[0], "the manifest is requested first and unconditionally")
	assert.Equal(t, objectKeys(t, alpha, beta, gamma), keys(calls[1:]), "a cold start requests each document once")
}

func caseChangeReadsOne(t TB, fixture Fixture) {
	t.Helper()

	alpha, beta, gamma := threeDocs()
	betaNext := beta
	betaNext.content = betaThree

	run := start(t, fixture, "change")
	defer run.stop()

	run.publish(1, alpha, beta, gamma)
	run.round()
	require.NotNil(t, run.snapshot(), "the first generation is delivered")

	held := run.store.etag(run.key)
	require.NotEmpty(t, held, "the store gave the manifest an ETag")

	run.publish(generationTwo, alpha, betaNext, gamma)

	assert.Equal(t, []call{{Key: run.key, ETag: held}, {Key: betaNext.entry(t).Key}}, run.round(),
		"a new generation costs the conditional manifest request and one request for the changed document")
	assert.Equal(t, snapOf(generationTwo, states(t, alpha, betaNext, gamma)), run.snapshot(),
		"the snapshot of the new generation carries the new document and the held ones")
}

func caseChecksumMismatch(t TB, fixture Fixture) {
	t.Helper()

	alpha, beta, gamma := threeDocs()
	corrupt := beta
	corrupt.content = betaNine // the same length as the listed content: only the checksum tells

	run := start(t, fixture, "mismatch")
	defer run.stop()

	for _, d := range []doc{alpha, gamma} {
		require.NoError(t, fixture.Backend.Put(d.entry(t).Key, []byte(d.content)))
	}

	require.NoError(t, fixture.Backend.Put(beta.entry(t).Key, []byte(corrupt.content)))
	require.NoError(t, fixture.Backend.Put(run.key, run.manifest(1, alpha, beta, gamma)))

	run.round()

	want := states(t, alpha, beta, gamma)
	missing := want["beta"]
	missing.State, missing.Reason, missing.Bytes = manifestreader.StateMissing, manifestreader.ReasonChecksumMismatch, nil
	want["beta"] = missing

	assert.Equal(t, snapOf(1, want), run.snapshot(),
		"a download whose checksum is not the listed one is missing with the reason checksum-mismatch, never served")
}

func caseMissingObject(t TB, fixture Fixture) {
	t.Helper()

	alpha, beta, gamma := threeDocs()

	run := start(t, fixture, "missing")
	defer run.stop()

	for _, d := range []doc{alpha, gamma} {
		require.NoError(t, fixture.Backend.Put(d.entry(t).Key, []byte(d.content)))
	}

	require.NoError(t, fixture.Backend.Put(run.key, run.manifest(1, alpha, beta, gamma)))

	run.round()

	want := states(t, alpha, beta, gamma)
	missing := want["beta"]
	missing.State, missing.Reason, missing.Bytes = manifestreader.StateMissing, manifestreader.ReasonMissing, nil
	want["beta"] = missing

	assert.Equal(t, snapOf(1, want), run.snapshot(),
		"an object the manifest lists and the store does not have is missing with the reason missing")
}

func caseInvalidManifest(t TB, fixture Fixture) {
	t.Helper()

	alpha, beta, gamma := threeDocs()
	betaNext := beta
	betaNext.content = betaThree

	run := start(t, fixture, "invalid")
	defer run.stop()

	run.publish(1, alpha, beta, gamma)
	run.round()
	require.NotNil(t, run.snapshot(), "the first generation is delivered")

	require.NoError(t, fixture.Backend.Put(run.key, []byte("{this is: [not a manifest")))
	run.round()

	status := run.status()

	assert.Nil(t, run.snapshot(), "an invalid manifest delivers no snapshot")
	assert.Equal(
		t,
		manifestreader.OutcomeInvalid,
		status.Manifest.Outcome,
		"an invalid manifest is rejected as invalid",
	)
	assert.Equal(t, uint64(1), status.Manifest.Generation, "an invalid manifest keeps the held generation")
	assert.Equal(t, manifestreader.Counts{OK: heldDocs}, status.Counts, "an invalid manifest keeps every held document")

	run.publish(generationTwo, alpha, betaNext, gamma)
	run.round()

	assert.Equal(t, snapOf(generationTwo, states(t, alpha, betaNext, gamma)), run.snapshot(),
		"a corrected manifest is read after an invalid one")
}

func caseUnsupportedAPI(t TB, fixture Fixture) {
	t.Helper()

	alpha, beta, gamma := threeDocs()

	run := start(t, fixture, "apiversion")
	defer run.stop()

	run.publish(1, alpha, beta, gamma)
	run.round()
	require.NotNil(t, run.snapshot(), "the first generation is delivered")

	future := replaceOnce(
		run.manifest(generationTwo, alpha, beta, gamma),
		controlplane.APIVersion,
		unsupportedAPIVersion,
	)
	require.NoError(t, fixture.Backend.Put(run.key, future))
	run.round()

	status := run.status()

	assert.Nil(t, run.snapshot(), "a manifest of an unsupported apiVersion delivers no snapshot")
	assert.Equal(t, manifestreader.OutcomeInvalid, status.Manifest.Outcome,
		"a manifest of an unsupported apiVersion is rejected")
	assert.Equal(t, string(controlplane.CodeUnsupportedVersion), status.Manifest.Reason,
		"the reason of the rejection is the unsupported version")
	assert.Equal(t, uint64(1), status.Manifest.Generation, "a rejected manifest keeps the held generation")
	assert.Equal(t, manifestreader.Counts{OK: heldDocs}, status.Counts, "a rejected manifest keeps every held document")
}

func caseUnsupportedObject(t TB, fixture Fixture) {
	t.Helper()

	alpha, beta, gamma := threeDocs()
	betaNext := beta
	betaNext.content = betaThree

	run := start(t, fixture, "objectversion")
	defer run.stop()

	run.publish(1, alpha, beta, gamma)
	run.round()
	require.NotNil(t, run.snapshot(), "the first generation is delivered")

	require.NoError(t, fixture.Backend.Put(betaNext.entry(t).Key, []byte(betaNext.content)))

	next := betaNext.entry(t)
	next.Version = unsupportedObjectNumber

	manifest := &controlplane.Manifest{
		APIVersion: controlplane.APIVersion,
		Kind:       controlplane.DocumentKindManifest,
		Channel:    channel,
		Generation: generationTwo,
		Objects:    []controlplane.ManifestObject{alpha.entry(t), next, gamma.entry(t)},
	}

	data, err := controlplane.MarshalManifest(manifest)
	require.NoError(t, err)
	require.NoError(t, fixture.Backend.Put(run.key, data))

	run.round()

	want := states(t, alpha, beta, gamma)
	stale := want["beta"]
	stale.State, stale.Reason = manifestreader.StateStale, string(controlplane.CodeUnsupportedVersion)
	want["beta"] = stale

	assert.Equal(t, snapOf(generationTwo, want), run.snapshot(),
		"a document of a newer content version is stale with the last known good bytes, and never requested")
}

func caseLastKnownGood(t TB, fixture Fixture) {
	t.Helper()

	alpha, beta, gamma := threeDocs()
	betaNext := beta
	betaNext.content = betaThree
	corrupt := beta
	corrupt.content = betaEight

	run := start(t, fixture, "lkg")
	defer run.stop()

	run.publish(1, alpha, beta, gamma)
	run.round()
	require.NotNil(t, run.snapshot(), "the first generation is delivered")

	// generation 2 lists new content for beta, and the store holds other bytes under its key
	require.NoError(t, fixture.Backend.Put(betaNext.entry(t).Key, []byte(corrupt.content)))
	require.NoError(t, fixture.Backend.Put(run.key, run.manifest(generationTwo, alpha, betaNext, gamma)))
	run.round()

	want := states(t, alpha, beta, gamma)
	stale := want["beta"]
	stale.State, stale.Reason = manifestreader.StateStale, manifestreader.ReasonChecksumMismatch
	want["beta"] = stale

	assert.Equal(t, snapOf(generationTwo, want), run.snapshot(),
		"a document that fails to verify keeps its last known good bytes, marked stale")

	// the store now has what the manifest lists: the reader catches up with the next round
	require.NoError(t, fixture.Backend.Put(betaNext.entry(t).Key, []byte(betaNext.content)))
	run.round()

	assert.Equal(t, snapOf(generationTwo, states(t, alpha, betaNext, gamma)), run.snapshot(),
		"the stale document is read again and becomes ok")
}

func caseManifestGone(t TB, fixture Fixture) {
	t.Helper()

	alpha, beta, gamma := threeDocs()

	run := start(t, fixture, "gone")
	defer run.stop()

	run.publish(1, alpha, beta, gamma)
	run.round()
	require.NotNil(t, run.snapshot(), "the first generation is delivered")

	require.NoError(t, fixture.Backend.Delete(run.key))
	run.round()

	status := run.status()

	assert.Nil(t, run.snapshot(), "a manifest that is gone delivers no snapshot")
	assert.Equal(t, manifestreader.PollNotFound, status.Poll.Result, "a manifest that is gone is a not-found poll")
	assert.Equal(t, uint64(1), status.Manifest.Generation, "a manifest that is gone keeps the held generation")
	assert.Equal(
		t,
		manifestreader.Counts{OK: heldDocs},
		status.Counts,
		"a manifest that is gone keeps every held document",
	)
}

func caseSteadyStateCost(t TB, fixture Fixture) {
	t.Helper()

	for _, flagSets := range []int{1, flagSetsMedium, flagSetsLarge} {
		docs := make([]doc, flagSets)
		for i := range docs {
			docs[i] = doc{
				name: fmt.Sprintf("set-%03d", i), kind: controlplane.KindFlagSets, format: controlplane.FormatJSON,
				content: fmt.Sprintf(`{"flag-%d-of-%d":{"state":"ENABLED"}}`, i, flagSets),
			}
		}

		run := start(t, fixture, fmt.Sprintf("cost-%d", flagSets))

		run.publish(1, docs...)
		run.round()
		require.NotNil(t, run.snapshot(), "the manifest of %d flag sets is delivered", flagSets)

		etag := run.store.etag(run.key)
		require.NotEmpty(t, etag, "the store gave the manifest an ETag")

		for range steadyStateRounds {
			calls := run.round()

			assert.Equal(t, []call{{Key: run.key, ETag: etag}}, calls,
				"a round of a steady state is one conditional request of the manifest with %d flag sets", flagSets)
			assert.Nil(t, run.snapshot(), "a round of a steady state delivers no snapshot")
		}

		assert.Equal(t, manifestreader.PollNotModified, run.status().Poll.Result,
			"the poll of a steady state is a not-modified one")

		run.stop()
	}
}

func replaceOnce(data []byte, old, replacement string) []byte {
	return bytes.Replace(data, []byte(old), []byte(replacement), 1)
}
