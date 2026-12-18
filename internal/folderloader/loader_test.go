package folderloader_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/folderloader"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	fileCJSON     = "f/c.json"
	readmeFile    = "f/readme.txt"
	flagBig       = "flagBig"
	flagC         = "flagC"
	keyReadmeFile = "key=f/readme.txt"
)

var (
	errNoSuchKey = errors.New("no such key")
	errBoom      = errors.New("boom")
	errKaboom    = errors.New("kaboom")
)

const (
	yamlA = "flagA:\n  variations:\n    on: true\n    off: false\n  defaultRule:\n    variation: on\n"
	yamlB = "flagB:\n  variations:\n    on: true\n    off: false\n  defaultRule:\n    variation: off\n"
	jsonC = `{"flagC": {"variations": {"on": true, "off": false}, "defaultRule": {"variation": "on"}}}`
	tomlD = "[flagD]\n[flagD.variations]\non = true\noff = false\n[flagD.defaultRule]\nvariation = \"on\"\n"
)

// fakeStore is an in-memory Store. The version of a file is derived from its content.
type fakeStore struct {
	listErr error
	getErr  error
	// beforeGet is called at the start of Get, without the lock held.
	beforeGet func(key string)
	// files are the objects by key.
	files      map[string]string
	getErrKeys map[string]error
	getCalls   map[string]int
	// listVersion / getVersion, if set, replace the version of every file in List / Get.
	listVersion  string
	getVersion   string
	listPrefixes []string
	listRecurse  []bool
	mu           sync.Mutex
	// getNoVersion makes Get return an empty version, the listed one is used then.
	getNoVersion bool
	// noVersion lists the files with an empty version, and Get returns an empty one too.
	noVersion bool
}

func (f *fakeStore) List(_ context.Context, prefix string, recursive bool) ([]folderloader.Entry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.listPrefixes = append(f.listPrefixes, prefix)

	f.listRecurse = append(f.listRecurse, recursive)
	if f.listErr != nil {
		return nil, f.listErr
	}

	var res []folderloader.Entry

	for key, content := range f.files {
		rest, ok := strings.CutPrefix(key, prefix)
		if !ok || (!recursive && strings.Contains(strings.TrimSuffix(rest, "/"), "/")) {
			continue
		}

		v := f.version(content)
		if f.listVersion != "" {
			v = f.listVersion
		}

		res = append(res, folderloader.Entry{Key: key, Version: v})
	}

	return res, nil
}

func (f *fakeStore) Get(_ context.Context, key string) ([]byte, string, error) {
	if f.beforeGet != nil {
		f.beforeGet(key)
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	if f.getCalls == nil {
		f.getCalls = map[string]int{}
	}

	f.getCalls[key]++
	if f.getErr != nil {
		return nil, "", f.getErr
	}

	err := f.getErrKeys[key]
	if err != nil {
		return nil, "", err
	}

	content, ok := f.files[key]
	if !ok {
		return nil, "", fmt.Errorf("%w: %s", errNoSuchKey, key)
	}

	if f.getNoVersion {
		return []byte(content), "", nil
	}

	if f.getVersion != "" {
		return []byte(content), f.getVersion, nil
	}

	return []byte(content), f.version(content), nil
}

func (f *fakeStore) put(key, content string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.files == nil {
		f.files = map[string]string{}
	}

	f.files[key] = content
}

func (f *fakeStore) del(key string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	delete(f.files, key)
}

func (f *fakeStore) setGetErrKey(key string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.getErrKeys == nil {
		f.getErrKeys = map[string]error{}
	}

	if err == nil {
		delete(f.getErrKeys, key)

		return
	}

	f.getErrKeys[key] = err
}

func (f *fakeStore) calls(key string) int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.getCalls[key]
}

func (f *fakeStore) version(content string) string {
	if f.noVersion {
		return ""
	}

	return "v:" + content
}

// options is the loader configuration of a test that reads one prefix: every other setting is its zero value.
func options(prefix string) folderloader.Options {
	return folderloader.Options{
		Prefix:      prefix,
		Pattern:     "",
		Location:    "",
		LocationKey: "",
		Provider:    "",
		Recursive:   false,
	}
}

type step struct {
	mutate         func(s *fakeStore)
	check          func(t *testing.T, flags map[string]dto.DTO)
	wantGets       map[string]int // cumulative number of Get per key
	wantFormat     string         // expected OutputFormat after the step, "" means not checked
	wantLog        string
	wantNoLog      string
	wantLogCountOf string
	wantErr        string
	wantContent    string   // exact content expected for the flag file(s), "" means not checked
	wantFlags      []string // flag names of the merged flag set, nil means not checked
	wantSameAs     []string // local files whose decoding (merged) must equal the decoded result
	wantLogCount   int
}

type loadCase struct {
	name  string
	setup func(s *fakeStore)
	opts  folderloader.Options
	steps []step
}

func TestLoader_Load(t *testing.T) {
	t.Parallel()

	tests := slices.Concat(
		folderListingCases(),
		cacheAndVersionCases(),
		errorAndEmptyCases(),
		roundTripCases(t),
	)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			runLoadCase(t, &tt)
		})
	}
}

func folderListingCases() []loadCase {
	return []loadCase{
		{
			name: "non recursive only loads the direct children and ignores folder markers",
			setup: func(s *fakeStore) {
				s.put(fixtures.FlagsAYAML, yamlA)
				s.put(fixtures.FlagsBYAML, yamlB)
				s.put(fixtures.FlagsSubCYAML, fixtures.FlagCEmptyYAML)
				s.put(fixtures.FlagsDirSlash, "")
				s.put("other/d.yaml", "flagD: {}\n")
			},
			opts:  options(fixtures.FlagsDirSlash),
			steps: []step{{wantFlags: []string{fixtures.FlagKeyA, fixtures.FlagKeyB}, wantFormat: protocol.FormatYAML}},
		},
		{
			name: "prefix without trailing slash is the folder",
			setup: func(s *fakeStore) {
				s.put(fixtures.FlagsAYAML, yamlA)
				s.put(fixtures.FlagsSubCYAML, fixtures.FlagCEmptyYAML)
				s.put("flags-old/z.yaml", "flagZ: {}\n")
			},
			opts:  options("flags"),
			steps: []step{{wantFlags: []string{fixtures.FlagKeyA}}},
		},
		{
			name: "leading and trailing slash are the same folder",
			setup: func(s *fakeStore) {
				s.put(fixtures.FlagsAYAML, yamlA)
				s.put("flags-old/z.yaml", "flagZ: {}\n")
				s.put(fixtures.AYAML, yamlB)
			},
			opts:  options("/flags/"),
			steps: []step{{wantFlags: []string{fixtures.FlagKeyA}}},
		},
		{
			name: "empty prefix is the root, non recursive",
			setup: func(s *fakeStore) {
				s.put(fixtures.AYAML, yamlA)
				s.put(fixtures.FlagsBYAML, yamlB)
			},
			opts: folderloader.Options{
				Prefix:      "",
				Pattern:     "",
				Location:    "",
				LocationKey: "",
				Provider:    "",
				Recursive:   false,
			},
			steps: []step{{wantFlags: []string{fixtures.FlagKeyA}}},
		},
		{
			name: "slash prefix is the root, recursive",
			setup: func(s *fakeStore) {
				s.put(fixtures.AYAML, yamlA)
				s.put(fixtures.FlagsBYAML, yamlB)
				s.put("flags/deep/c.yaml", fixtures.FlagCEmptyYAML)
			},
			opts: folderloader.Options{
				Prefix:      "/",
				Recursive:   true,
				Pattern:     "",
				Location:    "",
				LocationKey: "",
				Provider:    "",
			},
			steps: []step{{wantFlags: []string{fixtures.FlagKeyA, fixtures.FlagKeyB, flagC}}},
		},
		{
			name: "recursive ignores nested folder markers",
			setup: func(s *fakeStore) {
				s.put(fixtures.FlagsAYAML, yamlA)
				s.put("flags/sub/b.yml", yamlB)
				s.put("flags/sub/deep/", "")
				s.put("other/d.yaml", "flagD: {}\n")
			},
			opts: folderloader.Options{
				Prefix:      fixtures.FlagsDirSlash,
				Recursive:   true,
				Pattern:     "",
				Location:    "",
				LocationKey: "",
				Provider:    "",
			},
			steps: []step{{wantFlags: []string{fixtures.FlagKeyA, fixtures.FlagKeyB}}},
		},
		{
			name: "pattern is matched on the file name",
			setup: func(s *fakeStore) {
				s.put(fixtures.FlagsAYAML, yamlA)
				s.put("flags/b.yml", yamlB)
				s.put("flags/notes.txt", "not a flag file")
				s.put(fixtures.FlagsSubCYAML, fixtures.FlagCEmptyYAML)
			},
			opts: folderloader.Options{
				Prefix:      fixtures.FlagsDirSlash,
				Pattern:     fixtures.YAMLGlob,
				Recursive:   true,
				Location:    "",
				LocationKey: "",
				Provider:    "",
			},
			steps: []step{{wantFlags: []string{fixtures.FlagKeyA, flagC}, wantNoLog: "notes.txt"}},
		},
		{
			name:  "json files",
			setup: func(s *fakeStore) { s.put(fileCJSON, jsonC) },
			opts:  options("f/"),
			steps: []step{{wantFlags: []string{flagC}, wantFormat: protocol.FormatJSON}},
		},
		{
			name:  "toml files",
			setup: func(s *fakeStore) { s.put("f/d.toml", tomlD) },
			opts:  options("f/"),
			steps: []step{{wantFlags: []string{"flagD"}, wantFormat: "toml"}},
		},
		{
			name: "yaml with non string keys behaves like a single file",
			setup: func(s *fakeStore) {
				s.put("f/k.yaml", "flagK:\n  variations:\n    true: x\n    1: y\n  defaultRule:\n    variation: x\n")
			},
			opts:  options("f/"),
			steps: []step{{wantFlags: []string{"flagK"}}},
		},
		{
			name: "large integers keep their precision in yaml",
			setup: func(s *fakeStore) {
				s.put("f/big.yaml",
					"flagBig:\n  variations:\n    big: 9007199254740993\n  defaultRule:\n    variation: big\n")
			},
			opts: options("f/"),
			steps: []step{{
				wantFlags: []string{flagBig},
				check: func(t *testing.T, flags map[string]dto.DTO) {
					t.Helper()
					assert.Equal(t, 9007199254740993, variationOf(flags, flagBig, "big"))
				},
			}},
		},
		{
			name: "large integers keep their precision in toml",
			setup: func(s *fakeStore) {
				s.put("f/big.toml",
					"[flagBig.variations]\nbig = 9007199254740993\n[flagBig.defaultRule]\nvariation = \"big\"\n")
			},
			opts: options("f/"),
			steps: []step{{
				wantFlags: []string{flagBig},
				check: func(t *testing.T, flags map[string]dto.DTO) {
					t.Helper()
					assert.Equal(t, int64(9007199254740993), variationOf(flags, flagBig, "big"))
				},
			}},
		},
		{
			name: "unchanged version does not redownload",
			setup: func(s *fakeStore) {
				s.put(fixtures.FileAYAML, yamlA)
				s.put(fixtures.FileBYAML, yamlB)
			},
			opts: options("f/"),
			steps: []step{
				{wantFlags: []string{fixtures.FlagKeyA, fixtures.FlagKeyB}},
				{
					wantFlags: []string{fixtures.FlagKeyA, fixtures.FlagKeyB},
					wantGets:  map[string]int{fixtures.FileAYAML: 1, fixtures.FileBYAML: 1},
				},
			},
		},
		{
			name: "changed version and new file are downloaded, others are not",
			setup: func(s *fakeStore) {
				s.put(fixtures.FileAYAML, yamlA)
				s.put(fixtures.FileBYAML, yamlB)
			},
			opts: options("f/"),
			steps: []step{
				{wantFlags: []string{fixtures.FlagKeyA, fixtures.FlagKeyB}},
				{
					mutate: func(s *fakeStore) {
						s.put(fixtures.FileAYAML, "flagA2:\n  defaultRule:\n    variation: on\n")
						s.put("f/c.yaml", fixtures.FlagCEmptyYAML)
					},
					wantFlags: []string{"flagA2", fixtures.FlagKeyB, flagC},
					wantGets:  map[string]int{fixtures.FileAYAML: 2, fixtures.FileBYAML: 1, "f/c.yaml": 1},
				},
			},
		},
		{
			name: "empty version never hits the cache",
			setup: func(s *fakeStore) {
				s.noVersion = true
				s.put(fixtures.FileAYAML, yamlA)
			},
			opts: options("f/"),
			steps: []step{
				{wantFlags: []string{fixtures.FlagKeyA}},
				{
					mutate:    func(s *fakeStore) { s.put(fixtures.FileAYAML, yamlB) },
					wantFlags: []string{fixtures.FlagKeyB},
					wantGets:  map[string]int{fixtures.FileAYAML: 2},
				},
			},
		},
	}
}

func cacheAndVersionCases() []loadCase {
	return []loadCase{
		{
			name: "listed version is used when Get has none",
			setup: func(s *fakeStore) {
				s.getNoVersion = true
				s.put(fixtures.FileAYAML, yamlA)
			},
			opts: options("f/"),
			steps: []step{
				{wantFlags: []string{fixtures.FlagKeyA}},
				{wantFlags: []string{fixtures.FlagKeyA}, wantGets: map[string]int{fixtures.FileAYAML: 1}},
			},
		},
		{
			name: "quoting differences between listed and served versions are a cache hit",
			setup: func(s *fakeStore) {
				s.put(fixtures.FileAYAML, yamlA)
				s.listVersion = `"abc"`
				s.getVersion = "abc"
			},
			opts: options("f/"),
			steps: []step{
				{wantFlags: []string{fixtures.FlagKeyA}},
				{wantFlags: []string{fixtures.FlagKeyA}, wantGets: map[string]int{fixtures.FileAYAML: 1}},
				{
					mutate:    func(s *fakeStore) { s.listVersion = `W/"abc"` },
					wantFlags: []string{fixtures.FlagKeyA},
					wantGets:  map[string]int{fixtures.FileAYAML: 1},
				},
				{
					mutate:    func(s *fakeStore) { s.listVersion = `"other"` },
					wantFlags: []string{fixtures.FlagKeyA},
					wantGets:  map[string]int{fixtures.FileAYAML: 2},
				},
			},
		},
		{
			// the file is replaced between the list and the download: the cache must hold the
			// version actually downloaded, so that the next list (A again) triggers a new download
			name: "file replaced between list and download is downloaded again on the next poll",
			setup: func(store *fakeStore) {
				store.put(fixtures.FileAYAML, yamlA)

				swapped := false
				store.beforeGet = func(key string) {
					if !swapped {
						swapped = true

						store.put(key, yamlB)
					}
				}
			},
			opts: options("f/"),
			steps: []step{
				// listed A, but B is downloaded
				{wantFlags: []string{fixtures.FlagKeyB}},
				{
					// A is restored: it must not be served from the stale cache
					mutate:    func(s *fakeStore) { s.put(fixtures.FileAYAML, yamlA) },
					wantFlags: []string{fixtures.FlagKeyA},
					wantGets:  map[string]int{fixtures.FileAYAML: 2},
				},
			},
		},
		{
			name: "deleted file disappears and is downloaded again when it comes back",
			setup: func(s *fakeStore) {
				s.put(fixtures.FileAYAML, yamlA)
				s.put(fixtures.FileBYAML, yamlB)
			},
			opts: options("f/"),
			steps: []step{
				{wantFlags: []string{fixtures.FlagKeyA, fixtures.FlagKeyB}},
				{
					mutate:    func(s *fakeStore) { s.del(fixtures.FileBYAML) },
					wantFlags: []string{fixtures.FlagKeyA},
					wantGets:  map[string]int{fixtures.FileAYAML: 1, fixtures.FileBYAML: 1},
				},
				{
					mutate:    func(s *fakeStore) { s.put(fixtures.FileBYAML, yamlB) },
					wantFlags: []string{fixtures.FlagKeyA, fixtures.FlagKeyB},
					wantGets:  map[string]int{fixtures.FileAYAML: 1, fixtures.FileBYAML: 2},
				},
			},
		},
		{
			name: "duplicate flag key",
			setup: func(s *fakeStore) {
				s.put(fixtures.FileAYAML, yamlA)
				s.put("f/z.yaml", yamlA)
			},
			opts:  options("f/"),
			steps: []step{{wantErr: `duplicate flag "flagA" found in files "f/a.yaml" and "f/z.yaml"`}},
		},
		{
			name: "mixed formats",
			setup: func(s *fakeStore) {
				s.put(fixtures.FileAYAML, yamlA)
				s.put(fileCJSON, jsonC)
			},
			opts:  options("f/"),
			steps: []step{{wantErr: `"f/a.yaml" is yaml but "f/c.json" is json`}},
		},
		{
			name: "unsupported extension is skipped with a warning",
			setup: func(s *fakeStore) {
				s.put(fixtures.FileAYAML, yamlA)
				s.put(readmeFile, fixtures.BodyHello)
			},
			opts: folderloader.Options{
				Prefix:      "f/",
				Location:    "my-bucket",
				Pattern:     "",
				LocationKey: "",
				Provider:    "",
				Recursive:   false,
			},
			steps: []step{{wantFlags: []string{fixtures.FlagKeyA}, wantLog: `key=f/readme.txt`}},
		},
		{
			name:  "only unsupported extensions gives an empty flag set",
			setup: func(s *fakeStore) { s.put(readmeFile, fixtures.BodyHello) },
			opts: folderloader.Options{
				Prefix:      "f/",
				Location:    "my-bucket",
				Pattern:     "",
				LocationKey: "",
				Provider:    "",
				Recursive:   false,
			},
			steps: []step{{
				wantFlags: []string{}, wantFormat: protocol.FormatJSON, wantContent: "{}",
				wantLog: "no supported file matches the prefix",
			}},
		},
		{
			name: "unsupported extension warns once while it stays skipped",
			setup: func(s *fakeStore) {
				s.put(fixtures.FileAYAML, yamlA)
				s.put(readmeFile, fixtures.BodyHello)
			},
			opts: options("f/"),
			steps: []step{
				{wantFlags: []string{fixtures.FlagKeyA}, wantLogCount: 1, wantLogCountOf: keyReadmeFile},
				{wantFlags: []string{fixtures.FlagKeyA}, wantLogCount: 1, wantLogCountOf: keyReadmeFile},
				{
					mutate:       func(s *fakeStore) { s.del(readmeFile) },
					wantFlags:    []string{fixtures.FlagKeyA},
					wantLogCount: 1, wantLogCountOf: keyReadmeFile,
				},
				{
					// the file comes back: it is reported again
					mutate:       func(s *fakeStore) { s.put(readmeFile, fixtures.BodyHello) },
					wantFlags:    []string{fixtures.FlagKeyA},
					wantLogCount: 2, wantLogCountOf: keyReadmeFile,
				},
			},
		},
		{
			name: "mixed formats are still an error next to an unsupported file",
			setup: func(s *fakeStore) {
				s.put(fixtures.FileAYAML, yamlA)
				s.put(fileCJSON, jsonC)
				s.put(readmeFile, fixtures.BodyHello)
			},
			opts:  options("f/"),
			steps: []step{{wantErr: `"f/a.yaml" is yaml but "f/c.json" is json`}},
		},
		{
			name:  "invalid content",
			setup: func(s *fakeStore) { s.put("f/a.json", "{not json") },
			opts:  options("f/"),
			steps: []step{{wantErr: `unable to parse file "f/a.json"`}},
		},
		{
			name: "empty files are empty flag sets for all formats",
			setup: func(s *fakeStore) {
				s.put("j/empty.json", "")
				s.put("y/empty.yaml", "  \n")
				s.put("t/empty.toml", "\n\n")
			},
			opts: options("j/"),
			steps: []step{
				{wantFlags: []string{}},
				{
					mutate: func(s *fakeStore) {
						s.del("j/empty.json")
						s.put("j/a.yaml", yamlA)
						s.put("j/empty.yaml", " ")
					},
					wantFlags: []string{fixtures.FlagKeyA},
				},
				{
					mutate: func(s *fakeStore) {
						s.del("j/a.yaml")
						s.del("j/empty.yaml")
						s.put("j/empty.toml", "\n")
					},
					wantFlags: []string{},
				},
			},
		},
	}
}

func errorAndEmptyCases() []loadCase {
	return []loadCase{
		{
			name:  "empty result logs a warning",
			setup: func(s *fakeStore) { s.put("other/a.yaml", yamlA) },
			opts:  options("f/"),
			steps: []step{{wantFlags: []string{}, wantLog: "no supported file matches the prefix"}},
		},
		{
			name:  "list error",
			setup: func(s *fakeStore) { s.listErr = errBoom },
			opts:  options("f/"),
			steps: []step{{wantErr: `unable to list objects with prefix "f/", store: boom`}},
		},
		{
			name: "download error",
			setup: func(s *fakeStore) {
				s.put(fixtures.FileAYAML, yamlA)
				s.getErr = errKaboom
			},
			opts:  options("f/"),
			steps: []step{{wantErr: `unable to download item "f/a.yaml", kaboom`}},
		},
		{
			name: "partial download failure keeps the files already fetched",
			setup: func(s *fakeStore) {
				s.put(fixtures.FileAYAML, yamlA)
				s.put(fixtures.FileBYAML, yamlB)
				s.setGetErrKey(fixtures.FileBYAML, errKaboom)
			},
			opts: options("f/"),
			steps: []step{
				{wantErr: `unable to download item "f/b.yaml", kaboom`},
				{
					mutate:    func(s *fakeStore) { s.setGetErrKey(fixtures.FileBYAML, nil) },
					wantFlags: []string{fixtures.FlagKeyA, fixtures.FlagKeyB},
					wantGets:  map[string]int{fixtures.FileAYAML: 1, fixtures.FileBYAML: 2},
				},
			},
		},
		{
			name:  "failed load does not corrupt the cache",
			setup: func(s *fakeStore) { s.put(fixtures.FileAYAML, yamlA) },
			opts:  options("f/"),
			steps: []step{
				{wantFlags: []string{fixtures.FlagKeyA}},
				{
					mutate:  func(s *fakeStore) { s.put(fixtures.FileAYAML, "{ bad yaml") },
					wantErr: `unable to parse file "f/a.yaml"`,
				},
				{
					// same version as the cached good one: no new download is needed
					mutate:    func(s *fakeStore) { s.put(fixtures.FileAYAML, yamlA) },
					wantFlags: []string{fixtures.FlagKeyA},
					wantGets:  map[string]int{fixtures.FileAYAML: 2},
				},
			},
		},
	}
}

// roundTripCases checks that the merged output, decoded like the flag manager does, is the same
// as the decoding of the original file.
func roundTripCases(t *testing.T) []loadCase {
	t.Helper()

	files := []string{
		"flag-config.yaml", "flag-config.json", "flag-config.toml",
		"flag-config-multiline-query.json", "flag-config-scheduled-v0.yaml",
		"flag-config-3rd-file.yaml", "flag-config-custom-bucketingkey.yaml", "flag-config-rollouts.toml",
	}

	cases := make([]loadCase, 0, len(files))
	for _, fileName := range files {
		local := "../../testdata/" + fileName
		content, err := os.ReadFile(local)
		require.NoError(t, err)

		cases = append(cases, loadCase{
			name:  "round trip " + fileName,
			setup: func(s *fakeStore) { s.put("f/"+fileName, string(content)) },
			opts:  options("f/"),
			steps: []step{{wantSameAs: []string{local}}},
		})
	}

	return cases
}

func runLoadCase(t *testing.T, testCase *loadCase) {
	t.Helper()

	store := &fakeStore{}
	testCase.setup(store)

	logs := &bytes.Buffer{}
	ctx := logctx.With(t.Context(), slog.New(slog.NewTextHandler(logs, nil)))
	ldr := folderloader.New(store, &testCase.opts)

	for i := range testCase.steps {
		currStep := &testCase.steps[i]
		if currStep.mutate != nil {
			currStep.mutate(store)
		}

		got, err := ldr.Load(ctx)
		if currStep.wantErr != "" {
			require.ErrorContains(t, err, currStep.wantErr, fixtures.StepFormat, i)
		} else {
			require.NoError(t, err, fixtures.StepFormat, i)
			checkOutput(t, ldr.OutputFormat(), currStep, got, i)
		}

		if currStep.wantFormat != "" {
			assert.Equal(t, currStep.wantFormat, ldr.OutputFormat(), fixtures.StepFormat, i)
		}

		for k, n := range currStep.wantGets {
			assert.Equal(t, n, store.calls(k), "Get calls of %s at step %d", k, i)
		}

		checkLogs(t, logs, currStep, i)
	}
}

func checkLogs(t *testing.T, logs *bytes.Buffer, currStep *step, i int) {
	t.Helper()

	if currStep.wantLog != "" {
		assert.Contains(t, logs.String(), currStep.wantLog, fixtures.StepFormat, i)
	}

	if currStep.wantNoLog != "" {
		assert.NotContains(t, logs.String(), currStep.wantNoLog, fixtures.StepFormat, i)
	}

	if currStep.wantLogCountOf != "" {
		assert.Equal(
			t,
			currStep.wantLogCount,
			strings.Count(logs.String(), currStep.wantLogCountOf),
			fixtures.StepFormat,
			i,
		)
	}
}

func checkOutput(t *testing.T, format string, currStep *step, got []byte, i int) {
	t.Helper()

	if currStep.wantContent != "" {
		assert.Equal(t, currStep.wantContent, string(got), fixtures.StepFormat, i)
	}

	flags, err := dto.ConvertToFlagStruct(got, format)
	require.NoError(t, err, fixtures.StepFormat, i)

	if currStep.wantFlags != nil {
		keys := make([]string, 0, len(flags))
		for k := range flags {
			keys = append(keys, k)
		}

		assert.ElementsMatch(t, currStep.wantFlags, keys, fixtures.StepFormat, i)
	}

	if len(currStep.wantSameAs) > 0 {
		want := map[string]dto.DTO{}

		for _, f := range currStep.wantSameAs {
			content, rErr := os.ReadFile(f)
			require.NoError(t, rErr)

			parsed, pErr := dto.ConvertToFlagStruct(content, strings.TrimPrefix(filepath.Ext(f), "."))
			require.NoError(t, pErr)
			maps.Copy(want, parsed)
		}

		assert.Equal(t, want, flags, fixtures.StepFormat, i)
	}

	if currStep.check != nil {
		currStep.check(t, flags)
	}
}

func variationOf(flags map[string]dto.DTO, flagName, variation string) any {
	f, ok := flags[flagName]
	if !ok || f.Variations == nil {
		return nil
	}

	v := (*f.Variations)[variation]
	if v == nil {
		return nil
	}

	return *v
}

func TestLoader_Load_Provider(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		opts        folderloader.Options
		wantList    string
		wantGet     string
		wantLogs    []string
		wantNotLogs []string
	}{
		{
			name: "neutral wording",
			opts: folderloader.Options{
				Prefix:      "f/",
				Location:    "loc",
				Pattern:     "",
				LocationKey: "",
				Provider:    "",
				Recursive:   false,
			},
			wantList:    `unable to list objects with prefix "f/", store: boom`,
			wantGet:     `unable to download item "f/a.yaml", kaboom`,
			wantLogs:    []string{"no supported file", `loader="folder loader"`, "location=loc"},
			wantNotLogs: []string{"bucket="},
		},
		{
			name: "provider wording",
			opts: folderloader.Options{
				Prefix: "f/", Location: "loc", Provider: "S3", LocationKey: "bucket",
				Pattern:   "",
				Recursive: false,
			},
			wantList: `unable to list objects from S3 with prefix "f/", store: boom`,
			wantGet:  `unable to download item from S3 "f/a.yaml", kaboom`,
			wantLogs: []string{"no supported file", `loader="S3 retriever"`, "bucket=loc"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logs := &bytes.Buffer{}
			ctx := logctx.With(t.Context(), slog.New(slog.NewTextHandler(logs, nil)))

			ls := &fakeStore{listErr: errBoom}
			_, err := folderloader.New(ls, &tt.opts).Load(ctx)
			require.ErrorContains(t, err, tt.wantList)

			gs := &fakeStore{getErr: errKaboom}
			gs.put(fixtures.FileAYAML, yamlA)
			_, err = folderloader.New(gs, &tt.opts).Load(ctx)
			require.ErrorContains(t, err, tt.wantGet)

			_, err = folderloader.New(&fakeStore{}, &tt.opts).Load(ctx)
			require.NoError(t, err)

			for _, w := range tt.wantLogs {
				assert.Contains(t, logs.String(), w)
			}

			for _, w := range tt.wantNotLogs {
				assert.NotContains(t, logs.String(), w)
			}
		})
	}
}

func TestLoader_Load_StorePrefix(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		prefix        string
		wantPrefix    string
		recursive     bool
		wantRecursive bool
	}{
		{name: "empty", prefix: "", wantPrefix: ""},
		{name: "slash", prefix: "/", recursive: true, wantPrefix: "", wantRecursive: true},
		{name: "no trailing slash", prefix: "flags", wantPrefix: fixtures.FlagsDirSlash},
		{name: "leading slashes", prefix: "//flags/sub/", wantPrefix: "flags/sub/"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := &fakeStore{}
			loader := folderloader.New(store, &folderloader.Options{
				Prefix:      tt.prefix,
				Recursive:   tt.recursive,
				Pattern:     "",
				Location:    "",
				LocationKey: "",
				Provider:    "",
			})
			_, err := loader.Load(t.Context())
			require.NoError(t, err)
			assert.Equal(t, []string{tt.wantPrefix}, store.listPrefixes)
			assert.Equal(t, []bool{tt.wantRecursive}, store.listRecurse)
		})
	}
}

func TestLoader_OutputFormat(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		pattern string
		files   map[string]string
		want    string
		// afterLoad is the expected format once Load was called.
		afterLoad string
	}{
		{name: "no pattern is unknown before the first load", afterLoad: protocol.FormatJSON},
		{name: "yaml pattern", pattern: "*.yml", want: protocol.FormatYAML, afterLoad: protocol.FormatJSON},
		{name: "toml pattern", pattern: "*.toml", want: "toml", afterLoad: protocol.FormatJSON},
		{name: "json pattern", pattern: "*.json", want: protocol.FormatJSON, afterLoad: protocol.FormatJSON},
		{name: "wildcard pattern", pattern: "*", afterLoad: protocol.FormatJSON},
		{
			name: "files win over the pattern", pattern: "*", files: map[string]string{fixtures.FileAYAML: yamlA},
			afterLoad: protocol.FormatYAML,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := &fakeStore{files: tt.files}
			loader := folderloader.New(store, &folderloader.Options{
				Prefix:      "f/",
				Pattern:     tt.pattern,
				Location:    "",
				LocationKey: "",
				Provider:    "",
				Recursive:   false,
			})
			assert.Equal(t, tt.want, loader.OutputFormat())
			_, err := loader.Load(t.Context())
			require.NoError(t, err)
			assert.Equal(t, tt.afterLoad, loader.OutputFormat())
		})
	}
}

func TestLoader_Reset(t *testing.T) {
	t.Parallel()

	store := &fakeStore{}
	store.put(fixtures.FileAYAML, yamlA)
	store.put(readmeFile, fixtures.BodyHello)

	logs := &bytes.Buffer{}
	ctx := logctx.With(t.Context(), slog.New(slog.NewTextHandler(logs, nil)))
	ldr := folderloader.New(store, &folderloader.Options{
		Prefix:      "f/",
		Pattern:     "",
		Location:    "",
		LocationKey: "",
		Provider:    "",
		Recursive:   false,
	})

	for range 2 {
		_, err := ldr.Load(ctx)
		require.NoError(t, err)
	}

	assert.Equal(t, 1, store.calls(fixtures.FileAYAML))
	assert.Equal(t, 1, strings.Count(logs.String(), keyReadmeFile))

	// Reset drops the cache and the skipped files: all is downloaded and reported again.
	ldr.Reset()
	_, err := ldr.Load(ctx)
	require.NoError(t, err)
	assert.Equal(t, 2, store.calls(fixtures.FileAYAML))
	assert.Equal(t, 2, strings.Count(logs.String(), keyReadmeFile))
}

func TestReuse(t *testing.T) {
	t.Parallel()

	base := folderloader.Options{
		Prefix:      "f/",
		Pattern:     "a.*",
		Recursive:   true,
		Location:    "b",
		LocationKey: "",
		Provider:    "",
	}

	tests := []struct {
		opts      func(o folderloader.Options) folderloader.Options
		name      string
		nilLoader bool
		wantSame  bool
	}{
		{name: "nil loader", nilLoader: true},
		{name: "same options", opts: func(o folderloader.Options) folderloader.Options { return o }, wantSame: true},
		{name: "prefix changed", opts: func(o folderloader.Options) folderloader.Options {
			o.Prefix = "g/"

			return o
		}},
		{name: "pattern changed", opts: func(o folderloader.Options) folderloader.Options {
			o.Pattern = fixtures.YAMLGlob

			return o
		}},
		{name: "recursive changed", opts: func(o folderloader.Options) folderloader.Options {
			o.Recursive = false

			return o
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := &fakeStore{}
			store.put(fixtures.FileAYAML, yamlA)
			store.put("g/a.yaml", yamlA)
			old := folderloader.New(store, &base)
			_, err := old.Load(t.Context())
			require.NoError(t, err)

			var prev *folderloader.Loader
			if !tt.nilLoader {
				prev = old
			}

			opts := base
			if tt.opts != nil {
				opts = tt.opts(base)
			}

			got := folderloader.Reuse(prev, store, &opts)
			require.NotNil(t, got)

			if tt.wantSame {
				assert.Same(t, old, got)
				assert.Equal(t, "yaml", got.OutputFormat())

				return
			}

			assert.NotSame(t, old, got)
			// a new loader starts with an empty cache: the file is downloaded again
			_, err = got.Load(t.Context())
			require.NoError(t, err)
			assert.Equal(t, 2, store.calls(fixtures.FileAYAML)+store.calls("g/a.yaml"))
		})
	}
}

// The warning of a load goes to the logger of the context of the call, with the attributes that logger carries; a
// context without a logger gives the default logger and does not panic.
func TestLoader_Load_LogsThroughTheContext(t *testing.T) {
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

			store := &fakeStore{}
			store.put(readmeFile, fixtures.BodyHello)

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			ctx := t.Context()

			if tt.withLogger {
				ctx = logctx.With(ctx, logger.With(slog.String("probe", "loader")))
			}

			_, err := folderloader.New(store, &folderloader.Options{
				Prefix: "f/", Location: "probe-bucket", Pattern: "", LocationKey: "", Provider: "", Recursive: false,
			}).Load(ctx)
			require.NoError(t, err)

			if !tt.withLogger {
				assert.Zero(t, logs.Len())

				return
			}

			entries := logs.FilterMessageSnippet("no supported file matches the prefix").All()
			require.Len(t, entries, 1, logs.Dump())
			assert.Equal(t, "loader", entries[0].ContextMap()["probe"])
		})
	}
}
