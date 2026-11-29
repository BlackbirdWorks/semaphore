package fleet_test

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane/filepublish"
	"github.com/blackbirdworks/semaphore/testhelpers/cloudfake"
)

const (
	// httpBase is the path below which the HTTP store serves the objects.
	httpBase = "/control/"
	// azureKeyEnv is the variable that holds the account key of the Azure fake.
	azureKeyEnv = "FLEET_AZ_KEY"
)

// objectHandler serves the files below a root with an ETag, and answers 304 to a matching If-None-Match: the part of
// an HTTP object server that the HTTP store reads.
type objectHandler struct{ files fs.FS }

func (h objectHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(path.Clean("/"+strings.TrimPrefix(r.URL.Path, httpBase)), "/")

	data, err := fs.ReadFile(h.files, key)
	if err != nil {
		http.NotFound(w, r)

		return
	}

	sum := sha256.Sum256(data)
	tag := `"` + hex.EncodeToString(sum[:]) + `"`
	w.Header().Set("ETag", tag)

	if r.Header.Get("If-None-Match") == tag {
		w.WriteHeader(http.StatusNotModified)

		return
	}

	_, _ = w.Write(data)
}

// mirror copies the files that the publisher wrote below a root to a store, by their key, when they changed.
type mirror struct {
	files fs.FS
	put   func(key string, data []byte) error
	sums  map[string][sha256.Size]byte
}

func (m *mirror) sync() error {
	return fs.WalkDir(m.files, ".", func(key string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}

		data, err := fs.ReadFile(m.files, key)
		if err != nil {
			return fmt.Errorf("read %s: %w", key, err)
		}

		sum := sha256.Sum256(data)
		if old, ok := m.sums[key]; ok && old == sum {
			return nil
		}

		err = m.put(key, data)
		if err != nil {
			return fmt.Errorf("put %s: %w", key, err)
		}

		m.sums[key] = sum

		return nil
	})
}

// directory is a directory that the publisher writes to, and a read-only view of it.
func directory(t *testing.T) (*filepublish.Store, fs.FS) {
	t.Helper()

	dir := t.TempDir()

	store, err := filepublish.New(dir)
	require.NoError(t, err)

	root, err := os.OpenRoot(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, root.Close()) })

	return store, root.FS()
}

// openFile is the store of a directory that the relay reads.
func openFile(t *testing.T) *fleetStore {
	t.Helper()

	dir := t.TempDir()

	store, err := filepublish.New(dir)
	require.NoError(t, err)

	return &fleetStore{api: store, connection: fmt.Sprintf("{type: file, path: %q}", dir), bucket: storeBucket}
}

// openHTTP is an HTTP server of the objects that the publisher writes to a directory.
func openHTTP(t *testing.T) *fleetStore {
	t.Helper()

	store, files := directory(t)
	srv := httptest.NewServer(objectHandler{files: files})

	return &fleetStore{
		api: store, release: srv.Close, bucket: storeBucket,
		connection: "{type: http, url: \"" + srv.URL + strings.TrimSuffix(httpBase, "/") + "\"}",
	}
}

// openGCS is the fake of the JSON API of Google Cloud Storage. The publisher writes to a directory that is copied to
// the fake, which has no credentials, as an emulator.
func openGCS(t *testing.T) *fleetStore {
	t.Helper()

	store, files := directory(t)
	fake := cloudfake.NewGCS("")
	srv := httptest.NewServer(fake)
	copier := &mirror{files: files, put: fake.Put, sums: map[string][sha256.Size]byte{}}

	return &fleetStore{
		api: store, release: srv.Close, sync: copier.sync, bucket: storeBucket,
		connection: "{type: googleStorage, bucket: " + cloudfake.GCSBucket + ", endpoint: \"" +
			fake.Endpoint(srv.URL) + "\"}",
	}
}

// openAzure is the fake of the Blob service of Azure, with its account key in the environment of the relay.
func openAzure(t *testing.T) *fleetStore {
	t.Helper()

	store, files := directory(t)
	fake := cloudfake.NewAzure("")
	srv := httptest.NewServer(fake)
	copier := &mirror{files: files, put: fake.Put, sums: map[string][sha256.Size]byte{}}

	return &fleetStore{
		api: store, release: srv.Close, sync: copier.sync, bucket: storeBucket,
		env: map[string]string{azureKeyEnv: cloudfake.AzureKey()},
		connection: "{type: azureBlobStorage, accountName: " + cloudfake.AzureAccount + ", container: " +
			cloudfake.AzureContainer + ", endpoint: \"" + fake.Endpoint(srv.URL) + "\", accountKey: {fromEnv: " +
			azureKeyEnv + "}}",
	}
}

// The fleet on each store kind that needs no container: the same scenario, the same assertions (runFleet). The tests do
// not run in parallel: each one counts the goroutines of the process before and after the run. The S3 store has its
// own test on the emulator.

// TestFleet_FileStore runs the fleet on a directory.
func TestFleet_FileStore(t *testing.T) {
	t.Setenv(serialEnv, "1") // forbids t.Parallel: the test counts the goroutines of the process

	store := openFile(t)

	require.Contains(t, store.connection, "type: file")
	runFleet(t, store)
}

// TestFleet_HTTPStore runs the fleet on an object server that is read over HTTP.
func TestFleet_HTTPStore(t *testing.T) {
	t.Setenv(serialEnv, "1") // forbids t.Parallel: the test counts the goroutines of the process

	store := openHTTP(t)

	require.Contains(t, store.connection, "type: http")
	runFleet(t, store)
}

// TestFleet_GCSStore runs the fleet on the fake of Google Cloud Storage.
func TestFleet_GCSStore(t *testing.T) {
	t.Setenv(serialEnv, "1") // forbids t.Parallel: the test counts the goroutines of the process

	store := openGCS(t)

	require.Contains(t, store.connection, "type: googleStorage")
	runFleet(t, store)
}

// TestFleet_AzureStore runs the fleet on the fake of Azure Blob Storage.
func TestFleet_AzureStore(t *testing.T) {
	t.Setenv(serialEnv, "1") // forbids t.Parallel: the test counts the goroutines of the process

	store := openAzure(t)

	require.Contains(t, store.connection, "type: azureBlobStorage")
	runFleet(t, store)
}
