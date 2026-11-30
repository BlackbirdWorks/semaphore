package relaycore_test

import (
	"bytes"
	"crypto/ed25519"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relaycore"
	"github.com/blackbirdworks/semaphore/controlplane/manifestsig"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

// signingKey is the key pair of a fixed seed: the signer and the PEM text of the public key.
func signingKey(t *testing.T, id string, seed byte) (*manifestsig.Signer, string) {
	t.Helper()

	priv := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{seed}, ed25519.SeedSize))
	text, err := manifestsig.EncodePrivateKey(priv)
	require.NoError(t, err)

	signer, err := manifestsig.NewSigner(id, text)
	require.NoError(t, err)

	pub, ok := priv.Public().(ed25519.PublicKey)
	require.True(t, ok)

	public, err := manifestsig.EncodePublicKey(pub)
	require.NoError(t, err)

	return signer, string(public)
}

// runSigningScenario is the path of a signed publisher to the evaluator: a signed manifest is served, an unsigned
// one is rejected and the old flags keep being served, and a manifest signed with the rotated key is served again.
func runSigningScenario(
	t *testing.T, put func(string, []byte), doc string, env map[string]string, first, second *manifestsig.Signer,
) {
	t.Helper()

	hookURL, _ := hookServer(t)
	env[hookEnv] = hookURL
	opts := secretOptions(env)

	pub := twoSets(t, put)
	pub.signer = first
	pub.publish()

	rdeps, harness := newDeps(t, opts)
	harness.start(t, parse(t, doc, opts), rdeps)
	harness.settle(t)
	harness.awaitGeneration(t, 1)

	got, _ := harness.value("key-one")
	assert.EqualValues(t, 1, got)

	// the manifest of generation 2 is not signed: it is rejected, and generation 1 keeps being served
	pub.flags[objA] = flagsYAML(10)
	pub.skipSign = true
	pub.publish()
	harness.poll(t)

	manifest := harness.core.Status().Source.Reader.Manifest
	assert.Equal(t, manifestreader.OutcomeInvalid, manifest.Outcome)
	assert.Equal(t, manifestreader.ReasonSignatureMismatch, manifest.Reason)
	assert.Equal(t, uint64(1), manifest.Generation)

	got, _ = harness.value("key-one")
	assert.EqualValues(t, 1, got, "the old flags keep being served")

	// generation 3 is signed by the second key, which the relay trusts next to the first
	pub.skipSign = false
	pub.signer = second
	pub.flags[objA] = flagsYAML(30)
	pub.publish()
	harness.poll(t)
	harness.awaitGeneration(t, 3)

	got, _ = harness.value("key-one")
	assert.EqualValues(t, 30, got)
	assert.Equal(t, manifestreader.OutcomeAccepted, harness.core.Status().Source.Reader.Manifest.Outcome)
}

func TestE2E_FileStoreSigned(t *testing.T) {
	t.Parallel()

	dir := filepath.Join(t.TempDir(), "control")
	require.NoError(t, os.MkdirAll(dir, 0o750))

	first, firstPub := signingKey(t, idFirstKey, 1)
	second, secondPub := signingKey(t, "second", 2)

	runSigningScenario(
		t,
		filePut(t, dir),
		signedDocFor(fileDoc(dir, ""), firstPub, secondPub),
		map[string]string{},
		first,
		second,
	)
}

// signedDocFor is a bootstrap file with the signature section for the two public keys.
func signedDocFor(doc, firstPub, secondPub string) string {
	pem := func(text string) string {
		var out strings.Builder

		for line := range strings.SplitSeq(strings.TrimSpace(text), "\n") {
			out.WriteString("\n            " + line)
		}

		return out.String()
	}

	section := "  manifest: {key: " + manifestKey + ", channel: " + channelName + ", jitter: 0}\n"
	signed := "  manifest:\n    key: " + manifestKey + "\n    channel: " + channelName + "\n    jitter: 0\n" +
		"    signatures:\n      required: true\n      keys:\n" +
		"        - id: first\n          publicKey: |" + pem(firstPub) + "\n" +
		"        - id: second\n          publicKey: |" + pem(secondPub) + "\n"

	return strings.Replace(doc, section, signed, 1)
}

func TestNew_SignatureKeys(t *testing.T) {
	t.Parallel()

	_, public := signingKey(t, "k", 1)
	dir := t.TempDir()
	good := filepath.Join(dir, "good.pub")
	junk := filepath.Join(dir, "junk.pub")

	require.NoError(t, os.WriteFile(good, []byte(public), 0o600))
	require.NoError(t, os.WriteFile(junk, []byte("junk"), 0o600))

	section := func(entries string, required string) string {
		return "version: 2\nconnections:\n  " + connName + ": {type: file, path: " + dir + "}\n" +
			"controlPlane:\n  connection: " + connName + "\n  manifest:\n    key: " + manifestKey +
			"\n    channel: " + channelName + "\n    signatures:\n      required: " + required +
			"\n      keys:\n" + entries
	}

	tests := []struct {
		wantErr  error
		readFile func(string) ([]byte, error)
		name     string
		doc      string
		wantPath string
	}{
		{
			name: "a key file is read at start", doc: section("        - {id: k, publicKeyFile: "+good+"}\n", "true"),
			readFile: os.ReadFile,
		},
		{
			name:     "keys are not read while the verification is off",
			doc:      section("        - {id: k, publicKeyFile: "+dir+"/none}\n", "false"),
			readFile: os.ReadFile,
		},
		{
			name:     "a key file that is not there",
			doc:      section("        - {id: k, publicKeyFile: "+dir+"/none}\n", "true"),
			readFile: os.ReadFile,
			wantPath: "controlPlane.manifest.signatures.keys[0].publicKeyFile",
			wantErr:  os.ErrNotExist,
		},
		{
			name: "no reader for files", doc: section("        - {id: k, publicKeyFile: "+good+"}\n", "true"),
			wantPath: "controlPlane.manifest.signatures.keys[0].publicKeyFile", wantErr: bootstrap.ErrNoReader,
		},
		{
			name:     "a key file that is not a public key",
			doc:      section("        - {id: k, publicKeyFile: "+junk+"}\n", "true"),
			readFile: os.ReadFile,
			wantPath: "controlPlane.manifest.signatures.keys[0]",
			wantErr:  manifestsig.ErrKey,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opts := secretOptions(map[string]string{hookEnv: deadURL})
			opts.ReadFile = tt.readFile
			deps, _ := newDeps(t, opts)

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, bootstrap.LoadOptions{SkipRelayChecks: true})
			require.NoError(t, err)

			core, err := relaycore.New(t.Context(), cfg, deps)
			if tt.wantErr == nil {
				require.NoError(t, err)
				require.NoError(t, core.Shutdown(t.Context()))

				return
			}

			require.ErrorIs(t, err, tt.wantErr)

			var build *relaycore.BuildError
			require.ErrorAs(t, err, &build)
			assert.Equal(t, tt.wantPath, build.Path)
		})
	}
}

const idFirstKey = "first"

// trustedKey is a key id and the PEM text of its public key.
type trustedKey struct {
	id  string
	pub string
}

// trustingDoc is a bootstrap file that requires signatures by the keys, or none when there are no keys.
func trustingDoc(doc string, keys ...trustedKey) string {
	if len(keys) == 0 {
		return doc
	}

	section := "  manifest: {key: " + manifestKey + ", channel: " + channelName + ", jitter: 0}\n"

	var signed strings.Builder

	signed.WriteString("  manifest:\n    key: " + manifestKey + "\n    channel: " + channelName + "\n    jitter: 0\n" +
		"    signatures:\n      required: true\n      keys:\n")

	for _, key := range keys {
		signed.WriteString("        - id: " + key.id + "\n          publicKey: |")

		for line := range strings.SplitSeq(strings.TrimSpace(key.pub), "\n") {
			signed.WriteString("\n            " + line)
		}

		signed.WriteString("\n")
	}

	return strings.Replace(doc, section, signed.String(), 1)
}

func TestE2E_SignedStateRestore(t *testing.T) {
	t.Parallel()

	first, firstPub := signingKey(t, idFirstKey, 1)
	_, secondPub := signingKey(t, "second", 2)

	tests := []struct {
		signer       *manifestsig.Signer
		name         string
		wantReason   string
		firstRun     []trustedKey
		secondRun    []trustedKey
		wantRestored bool
	}{
		{
			name:     "a signed state restores offline under the keys that signed it",
			firstRun: []trustedKey{{idFirstKey, firstPub}}, secondRun: []trustedKey{{idFirstKey, firstPub}},
			signer: first, wantRestored: true,
		},
		{
			name:     "a state signed by a key that is no longer trusted is not restored",
			firstRun: []trustedKey{{idFirstKey, firstPub}}, secondRun: []trustedKey{{"second", secondPub}},
			signer: first, wantReason: manifestreader.ReasonSignatureUnknownKey,
		},
		{
			name:     "a state saved while verification was off is not restored once it is required",
			firstRun: nil, secondRun: []trustedKey{{idFirstKey, firstPub}},
			wantReason: manifestreader.ReasonSignatureMissing,
		},
		{
			name:     "verification off: the unsigned state restores as before",
			firstRun: nil, secondRun: nil, wantRestored: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir, state := t.TempDir(), filepath.Join(t.TempDir(), "state")
			opts := secretOptions(map[string]string{hookEnv: deadURL})

			pub := twoSets(t, filePut(t, dir))
			pub.signer = tt.signer
			pub.publish()

			// the first run saves what it serves
			deps, harness := newDeps(t, opts)
			harness.start(t, parse(t, trustingDoc(fileDoc(dir, state), tt.firstRun...), opts), deps)
			harness.settle(t)
			harness.awaitGeneration(t, 1)
			require.NoError(t, harness.core.Shutdown(t.Context()))
			harness.awaitRun(t)

			// the store is gone: only the cache directory is left
			require.NoError(t, os.RemoveAll(filepath.Join(dir, "manifests")))

			deps, harness = newDeps(t, opts)
			harness.start(t, parse(t, trustingDoc(fileDoc(dir, state), tt.secondRun...), opts), deps)
			harness.settle(t)

			if tt.wantRestored {
				harness.awaitGeneration(t, 1)

				got, _ := harness.value("key-one")
				assert.EqualValues(t, 1, got)

				return
			}

			status := harness.core.Status().Source
			assert.Zero(t, status.Runtime.Generation, "nothing is served from a state that no trusted key signed")
			assert.Equal(t, uint64(1), rejectionCount(status.Reader.Rejections, tt.wantReason))
		})
	}
}

func rejectionCount(counts []manifestreader.RejectionCount, reason string) uint64 {
	for _, count := range counts {
		if count.Reason == reason {
			return count.Count
		}
	}

	return 0
}

// TestE2E_SignedKeyRotationWithCacheDirectory follows the rotation procedure of the docs literally: trust the first
// key and publish with it; trust both and publish with the second; trust only the second and restart with the cache
// directory (the store is gone): the generation signed by the second key is served.
func TestE2E_SignedKeyRotationWithCacheDirectory(t *testing.T) {
	t.Parallel()

	first, firstPub := signingKey(t, idFirstKey, 1)
	second, secondPub := signingKey(t, "second", 2)
	firstTrust, secondTrust := trustedKey{idFirstKey, firstPub}, trustedKey{"second", secondPub}

	dir, state := t.TempDir(), filepath.Join(t.TempDir(), "state")
	opts := secretOptions(map[string]string{hookEnv: deadURL})

	pub := twoSets(t, filePut(t, dir))
	pub.signer = first
	pub.publish()

	run := func(generation uint64, keys ...trustedKey) {
		t.Helper()

		deps, harness := newDeps(t, opts)
		harness.start(t, parse(t, trustingDoc(fileDoc(dir, state), keys...), opts), deps)
		harness.settle(t)
		harness.awaitGeneration(t, generation)
		require.NoError(t, harness.core.Shutdown(t.Context()))
		harness.awaitRun(t)
	}

	run(1, firstTrust)

	pub.signer = second
	pub.flags[objA] = flagsYAML(20)
	pub.publish()

	run(2, firstTrust, secondTrust)

	// the first key is retired and the store is gone: only the cache directory is left
	require.NoError(t, os.RemoveAll(filepath.Join(dir, "manifests")))

	run(2, secondTrust)
}
