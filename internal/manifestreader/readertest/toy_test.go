package readertest_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/manifestreader"
	"github.com/blackbirdworks/semaphore/internal/manifestreader/readertest"
	"github.com/blackbirdworks/semaphore/internal/manifestreader/storetest"
)

// The defects a toy store can have.
const (
	defectNone         = "none"
	defectNoETag       = "no ETag"
	defectConstantETag = "constant ETag"
	defectMissingEmpty = "a missing object is an empty one"

	defectFirstReadFails     = "the first read of an object fails"
	defectDropsCorrupt       = "a write whose bytes are not the ones of the key is dropped"
	defectDropsGarbage       = "a manifest that is not a manifest is dropped"
	defectDropsFutureAPI     = "a manifest of a future apiVersion is dropped"
	defectDropsFutureObject  = "a manifest that lists a future object version is dropped"
	defectImmutable          = "an object that exists is never overwritten"
	defectIgnoresDelete      = "a delete does nothing"
	defectIgnoresConditional = "a conditional read is answered in full"
	defectDropsSegments      = "a segment definition is dropped"
)

// errToy is the cause of the failed reads of the toy.
var errToy = errors.New("toy: read failed")

var futureObject = regexp.MustCompile(`"?version"?:\s*99\b`)

const manifestsPrefix = "control/manifests/"

type toyObject struct {
	etag    string
	content []byte
}

// toyStore is an in-memory store whose ETags are generation numbers (not content addressed), with one defect that a
// test can switch on. A conforming toy has to pass the suite, a defective one has to fail it.
type toyStore struct {
	manifestreader.NoLifecycle

	objects map[string]toyObject
	seen    map[string]bool
	defect  string
	mu      sync.Mutex
	counter int
}

var (
	_ manifestreader.ObjectStore = (*toyStore)(nil)
	_ storetest.Backend          = (*toyStore)(nil)
)

func (s *toyStore) Get(_ context.Context, req manifestreader.GetRequest) (manifestreader.Object, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	obj, ok := s.objects[req.Key]
	if !ok && s.defect == defectMissingEmpty {
		return manifestreader.Object{ETag: "empty"}, nil
	}

	if !ok {
		return manifestreader.Object{}, manifestreader.ErrNotFound
	}

	if int64(len(obj.content)) > max(req.Limit, 0) {
		return manifestreader.Object{}, manifestreader.ErrTooLarge
	}

	if s.defect == defectFirstReadFails && !s.seen[req.Key] {
		s.seen[req.Key] = true

		return manifestreader.Object{}, &manifestreader.FetchError{
			Err: errToy, Reason: manifestreader.ReasonError, Retryable: true,
		}
	}

	etag := obj.etag

	switch s.defect {
	case defectNoETag:
		etag = ""
	case defectConstantETag:
		etag = "constant"
	}

	if req.ETag != "" && req.ETag == etag && s.defect != defectIgnoresConditional {
		return manifestreader.Object{}, manifestreader.ErrNotModified
	}

	return manifestreader.Object{ETag: etag, Bytes: append([]byte(nil), obj.content...)}, nil
}

func (s *toyStore) Put(key string, content []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.drops(key, content) {
		return nil
	}

	s.counter++
	s.objects[key] = toyObject{etag: `"gen-` + strconv.Itoa(s.counter) + `"`, content: append([]byte(nil), content...)}

	return nil
}

func (s *toyStore) Overwrite(key string, content []byte) error { return s.Put(key, content) }

func (s *toyStore) Delete(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.defect != defectIgnoresDelete {
		delete(s.objects, key)
	}

	return nil
}

func (*toyStore) Fail(string, storetest.Fault) error { return storetest.ErrUnsupported }

func (*toyStore) Hang(string) (*storetest.Hang, error) { return nil, storetest.ErrUnsupported }

func (*toyStore) HangBody(string) (*storetest.Hang, error) { return nil, storetest.ErrUnsupported }

func (*toyStore) PutVersion(string, []byte) (string, error) { return "", storetest.ErrUnsupported }

// drops tells whether the defect makes the store silently ignore the write.
func (s *toyStore) drops(key string, content []byte) bool {
	manifest := strings.HasPrefix(key, manifestsPrefix)
	sum := sha256.Sum256(content)

	switch s.defect {
	case defectDropsCorrupt:
		return !manifest && !strings.Contains(key, hex.EncodeToString(sum[:]))
	case defectDropsGarbage:
		return manifest && !strings.Contains(string(content), "apiVersion")
	case defectDropsFutureAPI:
		return manifest && strings.Contains(string(content), "semaphore/v999")
	case defectDropsFutureObject:
		return manifest && futureObject.Match(content)
	case defectImmutable:
		_, exists := s.objects[key]

		return !manifest && exists
	case defectDropsSegments:
		return strings.Contains(string(content), `"gamma"`)
	default:
		return false
	}
}

func toyFixture(defect string) readertest.Fixture {
	toy := &toyStore{objects: map[string]toyObject{}, seen: map[string]bool{}, defect: defect}

	return readertest.Fixture{Store: toy, Backend: toy}
}

func TestRun(t *testing.T) {
	t.Parallel()

	readertest.Run(t, "toy", func(*testing.T) readertest.Fixture { return toyFixture(defectNone) })
}

func TestCheck(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		defect      string
		caseName    string
		wantFailure string
	}{
		{
			name: "no ETag", defect: defectNoETag, caseName: readertest.CaseSteadyStateCost,
			wantFailure: "the store gave the manifest an ETag for a steady state",
		},
		{
			name: "constant ETag", defect: defectConstantETag, caseName: readertest.CaseChangeReadsOne,
			wantFailure: "the snapshot of the new generation carries the new document and the held ones",
		},
		{
			name: "missing object is an empty one", defect: defectMissingEmpty, caseName: readertest.CaseMissingObject,
			wantFailure: "an object the manifest lists and the store does not have is missing with the reason missing",
		},
		{
			name: "first read fails", defect: defectFirstReadFails, caseName: readertest.CaseReadsEveryKind,
			wantFailure: "the manifest and the documents of every kind are read as they were published",
		},
		{
			name:        "segment definitions are dropped",
			defect:      defectDropsSegments,
			caseName:    readertest.CaseReadsEveryKind,
			wantFailure: "the manifest and the documents of every kind are read as they were published",
		},
		{
			name:        "corrupt bytes cannot be stored",
			defect:      defectDropsCorrupt,
			caseName:    readertest.CaseChecksumMismatch,
			wantFailure: "a download whose checksum is not the listed one is missing with the reason checksum-mismatch",
		},
		{
			name:        "invalid manifest cannot be stored",
			defect:      defectDropsGarbage,
			caseName:    readertest.CaseInvalidManifest,
			wantFailure: "an invalid manifest is rejected as invalid",
		},
		{
			name:        "future apiVersion cannot be stored",
			defect:      defectDropsFutureAPI,
			caseName:    readertest.CaseUnsupportedAPI,
			wantFailure: "a manifest of an unsupported apiVersion is rejected",
		},
		{
			name: "future object version cannot be stored", defect: defectDropsFutureObject,
			caseName:    readertest.CaseUnsupportedObject,
			wantFailure: "a document of a newer content version is stale with the last known good bytes",
		},
		{
			name: "objects are immutable", defect: defectImmutable, caseName: readertest.CaseLastKnownGood,
			wantFailure: "the stale document is read again and becomes ok",
		},
		{
			name: "delete does nothing", defect: defectIgnoresDelete, caseName: readertest.CaseManifestGone,
			wantFailure: "a manifest that is gone is a not-found poll",
		},
		{
			name: "conditional reads are answered in full", defect: defectIgnoresConditional,
			caseName:    readertest.CaseSteadyStateCost,
			wantFailure: "the poll of a steady state is a not-modified one",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fails, ran := readertest.Check(tt.caseName, toyFixture(tt.defect))

			assert.True(t, ran)
			require.NotEmpty(t, fails)
			assert.Contains(t, strings.Join(fails, "\n"), tt.wantFailure)
		})
	}
}

func TestCheck_Conforming(t *testing.T) {
	t.Parallel()

	for _, name := range readertest.CaseNames() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			fails, ran := readertest.Check(name, toyFixture(defectNone))

			assert.True(t, ran)
			assert.Empty(t, fails)
		})
	}
}

func TestCheck_UnknownCase(t *testing.T) {
	t.Parallel()

	fails, ran := readertest.Check("no-such-case", toyFixture(defectNone))

	assert.False(t, ran)
	assert.Empty(t, fails)
}

func TestCaseNames(t *testing.T) {
	t.Parallel()

	assert.Equal(t, []string{
		readertest.CaseChangeReadsOne, readertest.CaseChecksumMismatch, readertest.CaseInvalidManifest,
		readertest.CaseLastKnownGood, readertest.CaseManifestGone, readertest.CaseMissingObject,
		readertest.CaseReadsEveryKind, readertest.CaseSteadyStateCost, readertest.CaseUnsupportedAPI,
		readertest.CaseUnsupportedObject,
	}, readertest.CaseNames())
}
