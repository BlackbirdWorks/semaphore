package githubretriever_test

import (
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"io/fs"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// keyFileName is the name of the key file in the test file systems.
const keyFileName = "key.pem"

// keyFS is a file system with a counted number of reads of its files; stats are counted apart.
type keyFS struct {
	files fstest.MapFS
	opens int
	stats int
	mu    sync.Mutex
}

func (k *keyFS) Open(name string) (fs.File, error) {
	k.mu.Lock()
	k.opens++
	k.mu.Unlock()

	file, err := k.files.Open(name)
	if err != nil {
		return nil, fmt.Errorf("open: %w", err)
	}

	return file, nil
}

func (k *keyFS) Stat(name string) (fs.FileInfo, error) {
	k.mu.Lock()
	k.stats++
	k.mu.Unlock()

	info, err := fs.Stat(k.files, name)
	if err != nil {
		return nil, fmt.Errorf("stat: %w", err)
	}

	return info, nil
}

func (k *keyFS) counts() (int, int) {
	k.mu.Lock()
	defer k.mu.Unlock()

	return k.opens, k.stats
}

func (k *keyFS) replace(name string, data []byte, modTime time.Time) {
	k.mu.Lock()
	defer k.mu.Unlock()

	k.files[name] = &fstest.MapFile{Data: data, ModTime: modTime}
}

// verifyingMock is a GitHub that checks the JWT of every mint against the public key it has now, as GitHub does.
type verifyingMock struct {
	pub   *rsa.PublicKey
	inner appMockHTTP
}

// signedBy tells whether the JWT of the request verifies with pub.
func signedBy(req *http.Request, pub *rsa.PublicKey) bool {
	jwt, _ := strings.CutPrefix(req.Header.Get(protocol.HeaderAuthorization), protocol.BearerPrefix)

	parts := strings.Split(jwt, ".")
	if len(parts) != 3 {
		return false
	}

	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return false
	}

	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))

	return rsa.VerifyPKCS1v15(pub, crypto.SHA256, digest[:], sig) == nil
}

func (v *verifyingMock) Do(req *http.Request) (*http.Response, error) {
	if !strings.HasSuffix(req.URL.Path, "/access_tokens") {
		return v.inner.Do(req)
	}

	v.inner.mu.Lock()
	pub := v.pub
	v.inner.mu.Unlock()

	if !signedBy(req, pub) {
		return newResponse(http.StatusUnauthorized, []byte(`{"message":"bad jwt"}`)), nil
	}

	return v.inner.Do(req)
}

// A key file that is replaced is used at the next mint, with or without a change of size and time of the file.
func TestGitHubAppAuth_KeyRotation(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, clock *clocktest.Control) {
		t.Helper()

		tests := []struct {
			name string
			// sameStamp keeps the size and modification time of the file through the rotation.
			sameStamp bool
		}{
			{name: "file with a new size and time", sameStamp: false},
			{name: "file with the same size and time", sameStamp: true},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				oldKey, oldPEM := generateTestKey(t)
				newKey, newPEM := generateTestKey(t)

				if tt.sameStamp {
					// A same-sized replacement: pad the new PEM to the size of the old one.
					newPEM = padTo(newPEM, len(oldPEM))
					oldPEM = padTo(oldPEM, len(newPEM))
				}

				mtime := clocktest.Instant()
				files := &keyFS{files: fstest.MapFS{}}
				files.replace(keyFileName, []byte(oldPEM), mtime)

				mock := &verifyingMock{pub: &oldKey.PublicKey}
				r := newAppRetriever("", &mock.inner)
				r.SetHTTPClient(mock)
				r.PrivateKeyFile = keyFileName
				r.FS = files

				_, err := r.Retrieve(t.Context())
				require.NoError(t, err)

				opensBefore, _ := files.counts()

				// No change: the parse is skipped, the file is not read again.
				clock.StepWall(time.Minute)
				clock.StepElapsed(time.Minute)

				_, err = r.Retrieve(t.Context())
				require.NoError(t, err)

				opensAfter, stats := files.counts()
				assert.Equal(t, opensBefore, opensAfter, "an unchanged key file is not read again")
				assert.Positive(t, stats)

				// Rotate the key and let the installation token expire.
				rotated := mtime
				if !tt.sameStamp {
					rotated = mtime.Add(time.Hour)
				}

				files.replace(keyFileName, []byte(newPEM), rotated)
				mock.inner.mu.Lock()
				mock.pub = &newKey.PublicKey
				mock.inner.mu.Unlock()

				clock.StepWall(2 * time.Hour)
				clock.StepElapsed(2 * time.Hour)

				_, err = r.Retrieve(t.Context())
				require.NoError(t, err, "the rotated key is used")
			})
		}
	})
}

// padTo appends blank lines after the PEM block until it has size bytes; the block stays valid.
func padTo(pemText string, size int) string {
	if len(pemText) >= size {
		return pemText
	}

	return pemText + strings.Repeat("\n", size-len(pemText))
}
