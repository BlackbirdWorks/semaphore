package publish_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/cmd/cli/publish"
	"github.com/blackbirdworks/semaphore/controlplane/manifestsig"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

const (
	flagSignID     = "--signing-key-id"
	flagSignFile   = "--signing-key-file"
	flagTo         = "--to"
	flagFrom       = "--from"
	flagGeneration = "--generation"
	releaseID      = "release"
)

// keyPair creates a key pair with publish keygen and returns the paths of the private and the public key.
func (r *fileRig) keyPair(t *testing.T, name string) (string, string) {
	t.Helper()

	dir := t.TempDir()
	private := filepath.Join(dir, name+".key")
	public := filepath.Join(dir, name+".pub")

	out, code := r.run(t, "keygen", "--private-key", private, "--public-key", public)
	require.Zero(t, code, out)

	return private, public
}

func TestKeygenCmd(t *testing.T) {
	t.Parallel()

	t.Run("writes a private key that is never printed and a public key", func(t *testing.T) {
		t.Parallel()

		rig := newFileRig(t)
		private := filepath.Join(t.TempDir(), "a.key")

		out, code := rig.run(t, "keygen", "--private-key", private)
		require.Zero(t, code, out)

		info, err := os.Stat(private)
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())

		text, err := os.ReadFile(private)
		require.NoError(t, err)

		_, err = manifestsig.NewSigner("a", text)
		require.NoError(t, err)

		pub, err := os.ReadFile(private + ".pub")
		require.NoError(t, err)

		_, err = manifestsig.ParsePublicKey(pub)
		require.NoError(t, err)

		assert.NotContains(t, out, "PRIVATE KEY")
		assert.NotContains(t, out, strings.TrimSpace(strings.Split(string(text), "\n")[1]))
		assert.Contains(t, out, "wrote the private key to "+private)
	})

	t.Run("json output names the files", func(t *testing.T) {
		t.Parallel()

		rig := newFileRig(t)
		dir := t.TempDir()

		out, code := rig.run(
			t,
			"-o",
			"json",
			"keygen",
			"--private-key",
			filepath.Join(dir, "k"),
			"--public-key",
			filepath.Join(dir, "p"),
		)
		require.Zero(t, code, out)

		var got map[string]string
		require.NoError(t, json.Unmarshal([]byte(out), &got))
		assert.Equal(t, map[string]string{
			"privateKeyFile": filepath.Join(dir, "k"), "publicKeyFile": filepath.Join(dir, "p"),
		}, got)
	})

	t.Run("an existing file is never overwritten", func(t *testing.T) {
		t.Parallel()

		rig := newFileRig(t)
		private := filepath.Join(t.TempDir(), "a.key")
		require.NoError(t, os.WriteFile(private, []byte("keep"), 0o600))

		out, code := rig.run(t, "keygen", "--private-key", private)
		assert.Equal(t, helper.ExitFailure, code, out)

		kept, err := os.ReadFile(private)
		require.NoError(t, err)
		assert.Equal(t, "keep", string(kept))
	})

	t.Run("a public key file that exists leaves no private key behind", func(t *testing.T) {
		t.Parallel()

		rig := newFileRig(t)
		dir := t.TempDir()
		private, public := filepath.Join(dir, "a.key"), filepath.Join(dir, "a.pub")
		require.NoError(t, os.WriteFile(public, []byte("keep"), 0o600))

		out, code := rig.run(t, "keygen", "--private-key", private, "--public-key", public)
		assert.Equal(t, helper.ExitFailure, code, out)

		_, err := os.Stat(private)
		require.ErrorIs(t, err, os.ErrNotExist, "no half of a pair is left")

		kept, err := os.ReadFile(public)
		require.NoError(t, err)
		assert.Equal(t, "keep", string(kept))
	})

	t.Run("one file for both keys is a usage error", func(t *testing.T) {
		t.Parallel()

		rig := newFileRig(t)
		path := filepath.Join(t.TempDir(), "a.key")

		out, code := rig.run(t, "keygen", "--private-key", path, "--public-key", path)
		assert.Equal(t, helper.ExitFailure, code, out)
		assert.Contains(t, out, "are the same file")
	})
}

func TestPublish_SigningFlags(t *testing.T) {
	t.Parallel()

	rig := newFileRig(t)
	private, _ := rig.keyPair(t, "a")
	notPEM := filepath.Join(t.TempDir(), "junk")
	require.NoError(t, os.WriteFile(notPEM, []byte("junk"), 0o600))

	tests := []struct {
		name     string
		wantText string
		args     []string
		wantCode int
	}{
		{
			name:     "an id alone",
			args:     []string{flagSignID, "a"},
			wantCode: helper.ExitFailure,
			wantText: "exactly one of",
		},
		{
			name:     "a file alone",
			args:     []string{flagSignFile, private},
			wantCode: helper.ExitFailure,
			wantText: flagSignID,
		},
		{
			name: "a file and a variable", wantCode: helper.ExitFailure, wantText: "exactly one of",
			args: []string{flagSignID, "a", flagSignFile, private, "--signing-key-env", "K"},
		},
		{
			name:     "a variable that is not set",
			wantCode: helper.ExitFailure,
			wantText: "environment variable K is not set",
			args:     []string{flagSignID, "a", "--signing-key-env", "K"},
		},
		{
			name: "a file that is not there", wantCode: helper.ExitFailure, wantText: "signing key",
			args: []string{flagSignID, "a", flagSignFile, filepath.Join(t.TempDir(), "none")},
		},
		{
			name:     "a key that is not PEM",
			wantCode: helper.ExitFailure,
			wantText: "signing key: manifestsig: invalid key",
			args:     []string{flagSignID, "a", flagSignFile, notPEM},
		},
		{
			name: "a bad key id", wantCode: helper.ExitFailure, wantText: "invalid key id",
			args: []string{flagSignID, "a b", flagSignFile, private},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			deps := publish.DefaultDeps()
			deps.LookupEnv = func(string) (string, bool) { return "", false }

			args := append(append([]string{}, tt.args...), "--dry-run", rig.src, optConfig, rig.config)
			out, code := rig.runWith(t.Context(), t, deps, args...)

			assert.Equal(t, tt.wantCode, code, out)
			assert.Contains(t, out, tt.wantText)
			assert.NotContains(t, out, "BEGIN PRIVATE KEY")
		})
	}

	t.Run("the key comes from a variable", func(t *testing.T) {
		t.Parallel()

		text, err := os.ReadFile(private)
		require.NoError(t, err)

		deps := publish.DefaultDeps()
		deps.LookupEnv = func(name string) (string, bool) {
			if name == "SEMAPHORE_SIGNING_KEY" {
				return string(text), true
			}

			return "", false
		}

		out, code := rig.runWith(
			t.Context(),
			t,
			deps,
			flagSignID,
			"a",
			"--signing-key-env",
			"SEMAPHORE_SIGNING_KEY",
			"--dry-run",
			rig.src,
			"--config",
			rig.config,
		)
		assert.Zero(t, code, out)
	})
}

// signingConfig is the bootstrap file of the rig with the verification of the manifest signature required, trusting
// the public keys by their ids.
func (r *fileRig) signingConfig(t *testing.T, keys map[string]string) {
	t.Helper()

	var list strings.Builder

	for id, path := range keys {
		pem, err := os.ReadFile(path)
		require.NoError(t, err)

		list.WriteString("        - id: " + id + "\n          publicKey: |\n")

		for line := range strings.SplitSeq(strings.TrimSpace(string(pem)), "\n") {
			list.WriteString("            " + line + "\n")
		}
	}

	require.NoError(t, os.WriteFile(r.config, []byte(`version: 2
connections:
  control: {type: file, path: `+r.store+`}
controlPlane:
  connection: control
  manifest:
    key: manifests/stable.yaml
    channel: stable
    pollInterval: 1s
    jitter: 0
    signatures:
      required: true
      keys:
`+list.String()), 0o600))
}

func TestFileStoreSignedPublishesAreServedAndOthersAreRejected(t *testing.T) {
	t.Parallel()

	rig := newFileRig(t)
	firstKey, firstPub := rig.keyPair(t, "first")
	secondKey, secondPub := rig.keyPair(t, "second")
	rig.signingConfig(t, map[string]string{"first": firstPub, "second": secondPub})

	signWith := func(id, key string) []string { return []string{flagSignID, id, flagSignFile, key} }
	publishArgs := func(extra ...string) []string { return append(extra, rig.src, optConfig, rig.config) }

	// an unsigned publication is not served by a relay that requires signatures
	out, code := rig.run(t, publishArgs()...)
	require.Zero(t, code, out)

	base, core := rig.relayOn(t)
	rig.awaitRejection(t, core, manifestreader.ReasonSignatureMissing)

	_, err := evaluate(t.Context(), base, e2eFlagNew)
	require.ErrorIs(t, err, errNotServed)

	// the publisher never signs a manifest it did not write: the same content under a higher generation is signed
	out, code = rig.run(t, publishArgs(signWith("first", firstKey)...)...)
	require.Zero(t, code, out)
	assert.Contains(t, out, "no signature by this publisher")

	out, code = rig.run(t, publishArgs(append(signWith("first", firstKey), "--generation", "2")...)...)
	require.Zero(t, code, out)
	awaitValue(t, base, false)

	// the key is rotated: the next generation is signed by the second key, which the relay also trusts
	rig.writeFlags(t, flagsOn())

	out, code = rig.run(t, publishArgs(signWith("second", secondKey)...)...)
	require.Zero(t, code, out)
	awaitValue(t, base, true)

	// an unsigned generation is rejected: the relay keeps serving the signed one
	rig.writeFlags(t, fileFlagsDoc)

	out, code = rig.run(t, publishArgs()...)
	require.Zero(t, code, out)
	rig.awaitRejection(t, core, manifestreader.ReasonSignatureMismatch)

	got, err := evaluate(t.Context(), base, e2eFlagNew)
	require.NoError(t, err)
	assert.True(t, got, "the old flags keep being served")
	assert.Equal(t, uint64(3), core.Status().Source.Runtime.Generation)

	// the same content under a higher generation, signed, is accepted
	out, code = rig.run(t, publishArgs(append(signWith("first", firstKey), "--generation", "5")...)...)
	require.Zero(t, code, out)
	awaitValue(t, base, false)

	// a manifest that is changed after it was signed is rejected
	path := filepath.Join(rig.store, "manifests", "stable.yaml")
	raw, err := os.ReadFile(path)
	require.NoError(t, err)

	tampered := strings.Replace(string(raw), "generation: 5", "generation: 9", 1)
	require.NotEqual(t, string(raw), tampered)
	require.NoError(t, os.WriteFile(path+".tmp", []byte(tampered), 0o600))
	require.NoError(t, os.Rename(path+".tmp", path))
	rig.awaitRejection(t, core, manifestreader.ReasonSignatureMismatch)
	assert.Equal(t, uint64(5), core.Status().Source.Runtime.Generation)
}

func TestFileStoreSignedRollbackPromoteAndHistoryAreServed(t *testing.T) {
	t.Parallel()

	rig := newFileRig(t)
	key, pub := rig.keyPair(t, releaseID)
	rig.signingConfig(t, map[string]string{releaseID: pub})

	sign := []string{flagSignID, releaseID, flagSignFile, key}
	withSigning := func(args ...string) []string { return slices.Concat(args, sign) }
	onConfig := func(args ...string) []string { return append(args, optConfig, rig.config) }

	// generation 1 (off), generation 2 (on)
	out, code := rig.run(t, onConfig(append(withSigning(), rig.src)...)...)
	require.Zero(t, code, out)

	base, core := rig.relayOn(t)
	awaitValue(t, base, false)

	rig.writeFlags(t, flagsOn())

	out, code = rig.run(t, onConfig(append(withSigning(), rig.src)...)...)
	require.Zero(t, code, out)
	awaitValue(t, base, true)

	// a rollback writes generation 3 with the objects of generation 1, signed
	out, code = rig.run(t, onConfig(withSigning(rollbackWord, flagTo, "1")...)...)
	require.Zero(t, code, out)
	awaitValue(t, base, false)

	// a canary publication is promoted: generation 4 of stable, signed
	out, code = rig.run(t, onConfig(append(withSigning("--channel", "canary"), rig.src)...)...)
	require.Zero(t, code, out)

	out, code = rig.run(t, onConfig(withSigning("promote", flagFrom, "canary", flagTo, "stable")...)...)
	require.Zero(t, code, out)
	awaitValue(t, base, true)
	assert.Equal(t, uint64(4), core.Status().Source.Runtime.Generation)

	// the history copy of generation 1 carries a signature that verifies
	public, err := os.ReadFile(pub)
	require.NoError(t, err)

	pubKey, err := manifestsig.ParsePublicKey(public)
	require.NoError(t, err)

	verifier, err := manifestsig.NewVerifier(manifestsig.PublicKey{ID: releaseID, Key: pubKey})
	require.NoError(t, err)

	historyKey := filepath.Join(rig.store, "manifests", "history", "stable", "1.yaml")
	history, err := os.ReadFile(historyKey)
	require.NoError(t, err)

	doc, err := os.ReadFile(historyKey + manifestsig.KeySuffix)
	require.NoError(t, err)
	require.NoError(t, verifier.Verify(history, doc))

	// an unsigned rollback is rejected and the relay keeps serving generation 4
	out, code = rig.run(t, onConfig(rollbackWord, flagTo, "1")...)
	require.Zero(t, code, out)
	rig.awaitRejection(t, core, manifestreader.ReasonSignatureMismatch)
	assert.Equal(t, uint64(4), core.Status().Source.Runtime.Generation)

	got, err := evaluate(t.Context(), base, e2eFlagNew)
	require.NoError(t, err)
	assert.True(t, got)
}

func TestPublish_RollbackAndPromoteVerifyWhatTheySign(t *testing.T) {
	t.Parallel()

	const (
		flagSignUnverified = "--sign-unverified-content"
		flagTrusted        = "--trusted-key"
		oldID, newID       = "old", "new"
	)

	t.Run("a history copy nobody signed is refused, and signed on request with a warning", func(t *testing.T) {
		t.Parallel()

		rig := newFileRig(t)
		key, _ := rig.keyPair(t, releaseID)
		sign := []string{flagSignID, releaseID, flagSignFile, key}

		// generation 1 is published without signing, generation 2 with it
		out, code := rig.run(t, optConfig, rig.config, rig.src)
		require.Zero(t, code, out)

		rig.writeFlags(t, flagsOn())

		out, code = rig.run(t, slices.Concat(sign, []string{optConfig, rig.config, rig.src})...)
		require.Zero(t, code, out)
		assert.Contains(t, out, "warning:")
		assert.Contains(t, out, "stored unsigned")

		out, code = rig.run(t, slices.Concat(sign, []string{optConfig, rig.config, rollbackWord, flagTo, "1"})...)
		assert.Equal(t, helper.ExitVerify, code, out)
		assert.Contains(t, out, "no valid signature by a trusted key")
		assert.Contains(t, out, flagSignUnverified)

		out, code = rig.run(t, slices.Concat(sign, []string{
			optConfig, rig.config, rollbackWord, flagTo, "1", flagSignUnverified,
		})...)
		require.Zero(t, code, out)
		assert.Contains(t, out, "warning: signing content that was not verified")
	})

	t.Run("a promotion of a manifest nobody signed is refused", func(t *testing.T) {
		t.Parallel()

		rig := newFileRig(t)
		key, _ := rig.keyPair(t, releaseID)
		sign := []string{flagSignID, releaseID, flagSignFile, key}

		out, code := rig.run(t, "--channel", "canary", optConfig, rig.config, rig.src)
		require.Zero(t, code, out)

		args := slices.Concat(sign, []string{
			optConfig, rig.config, "promote", flagFrom, "canary", flagTo, "stable", "--create-target",
		})

		out, code = rig.run(t, args...)
		assert.Equal(t, helper.ExitVerify, code, out)
		assert.Contains(t, out, "no valid signature by a trusted key")

		out, code = rig.run(t, append(args, flagSignUnverified)...)
		require.Zero(t, code, out)
		assert.Contains(t, out, "warning: signing content that was not verified")
	})

	t.Run("after a rotation the old key is trusted with --trusted-key", func(t *testing.T) {
		t.Parallel()

		rig := newFileRig(t)
		oldKey, oldPub := rig.keyPair(t, oldID)
		newKey, _ := rig.keyPair(t, newID)
		signOld := []string{flagSignID, oldID, flagSignFile, oldKey}
		signNew := []string{flagSignID, newID, flagSignFile, newKey}

		out, code := rig.run(t, slices.Concat(signOld, []string{optConfig, rig.config, rig.src})...)
		require.Zero(t, code, out)

		rig.writeFlags(t, flagsOn())

		out, code = rig.run(t, slices.Concat(signOld, []string{optConfig, rig.config, rig.src})...)
		require.Zero(t, code, out)

		// generation 3 is signed by the new key; the history copy of generation 2 keeps the old signature
		out, code = rig.run(t, slices.Concat(signNew, []string{optConfig, rig.config, flagGeneration, "3", rig.src})...)
		require.Zero(t, code, out)

		rollback := []string{optConfig, rig.config, rollbackWord, flagTo, "1"}

		out, code = rig.run(t, slices.Concat(signNew, rollback)...)
		assert.Equal(t, helper.ExitVerify, code, out)
		assert.Contains(t, out, flagTrusted)

		out, code = rig.run(t, slices.Concat(signNew, []string{flagTrusted, oldID + "=" + oldPub}, rollback)...)
		require.Zero(t, code, out)
		assert.NotContains(t, out, "warning:")
	})

	t.Run("a trusted key needs a signing key and the form id=file", func(t *testing.T) {
		t.Parallel()

		rig := newFileRig(t)
		key, pub := rig.keyPair(t, releaseID)

		out, code := rig.run(t, "--dry-run", optConfig, rig.config, flagTrusted, "a="+pub, rig.src)
		assert.Equal(t, helper.ExitFailure, code, out)
		assert.Contains(t, out, "applies only with a signing key")

		out, code = rig.run(t, "--dry-run", optConfig, rig.config, flagSignID, releaseID, flagSignFile, key,
			flagTrusted, "nofile", rig.src)
		assert.Equal(t, helper.ExitFailure, code, out)
		assert.Contains(t, out, "wants ID=FILE")
	})
}
