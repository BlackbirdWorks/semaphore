package readertest_test

import (
	"context"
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
)

type toyObject struct {
	etag    string
	content []byte
}

// toyStore is an in-memory store whose ETags are generation numbers (not content addressed), with one defect that a
// test can switch on. A conforming toy has to pass the suite, a defective one has to fail it.
type toyStore struct {
	objects map[string]toyObject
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

	etag := obj.etag

	switch s.defect {
	case defectNoETag:
		etag = ""
	case defectConstantETag:
		etag = "constant"
	}

	if req.ETag != "" && req.ETag == etag {
		return manifestreader.Object{}, manifestreader.ErrNotModified
	}

	return manifestreader.Object{ETag: etag, Bytes: append([]byte(nil), obj.content...)}, nil
}

func (s *toyStore) Put(key string, content []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.counter++
	s.objects[key] = toyObject{etag: `"gen-` + strconv.Itoa(s.counter) + `"`, content: append([]byte(nil), content...)}

	return nil
}

func (s *toyStore) Overwrite(key string, content []byte) error { return s.Put(key, content) }

func (s *toyStore) Delete(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.objects, key)

	return nil
}

func (*toyStore) Fail(string, storetest.Fault) error { return storetest.ErrUnsupported }

func (*toyStore) Hang(string) (*storetest.Hang, error) { return nil, storetest.ErrUnsupported }

func (*toyStore) HangBody(string) (*storetest.Hang, error) { return nil, storetest.ErrUnsupported }

func (*toyStore) PutVersion(string, []byte) (string, error) { return "", storetest.ErrUnsupported }

func toyFixture(defect string) readertest.Fixture {
	toy := &toyStore{objects: map[string]toyObject{}, defect: defect}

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
		wantRan     bool
	}{
		{
			name: "a conforming store passes every case", defect: defectNone, caseName: "",
		},
		{
			name: "no ETag", defect: defectNoETag, caseName: readertest.CaseSteadyStateCost, wantRan: true,
			wantFailure: "the store gave the manifest an ETag",
		},
		{
			name: "constant ETag", defect: defectConstantETag, caseName: readertest.CaseChangeReadsOne, wantRan: true,
			wantFailure: "the snapshot of the new generation carries the new document and the held ones",
		},
		{
			name: "missing object is an empty one", defect: defectMissingEmpty, caseName: readertest.CaseMissingObject,
			wantRan:     true,
			wantFailure: "an object the manifest lists and the store does not have is missing with the reason missing",
		},
		{name: "unknown case", defect: defectNone, caseName: "no-such-case"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if tt.caseName == "" {
				for _, name := range readertest.CaseNames() {
					fails, ran := readertest.Check(name, toyFixture(tt.defect))

					assert.True(t, ran, name)
					assert.Empty(t, fails, name)
				}

				return
			}

			fails, ran := readertest.Check(tt.caseName, toyFixture(tt.defect))

			assert.Equal(t, tt.wantRan, ran)

			if tt.wantFailure == "" {
				assert.Empty(t, fails)

				return
			}

			require.NotEmpty(t, fails)
			assert.Contains(t, strings.Join(fails, "\n"), tt.wantFailure)
		})
	}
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
