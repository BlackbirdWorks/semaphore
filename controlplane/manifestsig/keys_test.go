package manifestsig_test

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/controlplane/manifestsig"
)

// seeded returns the key pair of a fixed seed: no key is committed, and every run uses the same ones.
func seeded(seed byte) (ed25519.PublicKey, ed25519.PrivateKey) {
	priv := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{seed}, ed25519.SeedSize))

	pub, ok := priv.Public().(ed25519.PublicKey)
	if !ok {
		panic("not an ed25519 key")
	}

	return pub, priv
}

func signerOf(t *testing.T, id string, seed byte) *manifestsig.Signer {
	t.Helper()

	_, priv := seeded(seed)
	text, err := manifestsig.EncodePrivateKey(priv)
	require.NoError(t, err)

	signer, err := manifestsig.NewSigner(id, text)
	require.NoError(t, err)

	return signer
}

func TestGenerateKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		random  func() *bytes.Reader
		name    string
		wantErr bool
	}{
		{name: "random source", random: func() *bytes.Reader { return bytes.NewReader(bytes.Repeat([]byte{7}, 64)) }},
		{name: "exhausted source", random: func() *bytes.Reader { return bytes.NewReader(nil) }, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			pub, priv, err := manifestsig.GenerateKey(tt.random())
			if tt.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
			assert.Len(t, pub, ed25519.PublicKeySize)
			assert.Len(t, priv, ed25519.PrivateKeySize)
		})
	}

	_, _, err := manifestsig.GenerateKey(rand.Reader)
	require.NoError(t, err)
}

func TestParsePublicKey(t *testing.T) {
	t.Parallel()

	pub, _ := seeded(1)
	good, err := manifestsig.EncodePublicKey(pub)
	require.NoError(t, err)

	_, priv := seeded(1)
	private, err := manifestsig.EncodePrivateKey(priv)
	require.NoError(t, err)

	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	ecDER, err := x509.MarshalPKIXPublicKey(&ecKey.PublicKey)
	require.NoError(t, err)

	tests := []struct {
		name    string
		input   []byte
		wantKey ed25519.PublicKey
		wantErr bool
	}{
		{name: "round trip", input: good, wantKey: pub},
		{
			name:    "a PKIX key that is not ed25519",
			input:   pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: ecDER}),
			wantErr: true,
		},
		{name: "not PEM", input: []byte("hello"), wantErr: true},
		{name: "a private key block", input: private, wantErr: true},
		{
			name:    "garbage in a public block",
			input:   []byte("-----BEGIN PUBLIC KEY-----\nAAAA\n-----END PUBLIC KEY-----\n"),
			wantErr: true,
		},
		{name: "empty", input: nil, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			key, perr := manifestsig.ParsePublicKey(tt.input)
			if tt.wantErr {
				require.ErrorIs(t, perr, manifestsig.ErrKey)

				return
			}

			require.NoError(t, perr)
			assert.Equal(t, tt.wantKey, key)
		})
	}
}

func TestNewSigner(t *testing.T) {
	t.Parallel()

	pub, priv := seeded(2)
	private, err := manifestsig.EncodePrivateKey(priv)
	require.NoError(t, err)

	public, err := manifestsig.EncodePublicKey(pub)
	require.NoError(t, err)

	tests := []struct {
		wantErr error
		name    string
		id      string
		input   []byte
	}{
		{name: "valid", id: "k-1.a_b", input: private},
		{name: "empty id", id: "", input: private, wantErr: manifestsig.ErrInvalidKeyID},
		{name: "id with a space", id: "a b", input: private, wantErr: manifestsig.ErrInvalidKeyID},
		{
			name:    "id too long",
			id:      strings.Repeat("a", manifestsig.MaxKeyIDBytes+1),
			input:   private,
			wantErr: manifestsig.ErrInvalidKeyID,
		},
		{name: "a public key block", id: "k", input: public, wantErr: manifestsig.ErrKey},
		{name: "not PEM", id: "k", input: []byte("x"), wantErr: manifestsig.ErrKey},
		{
			name: "garbage in a private block", id: "k", wantErr: manifestsig.ErrKey,
			input: []byte("-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			signer, serr := manifestsig.NewSigner(tt.id, tt.input)
			if tt.wantErr != nil {
				require.ErrorIs(t, serr, tt.wantErr)
				assert.NotContains(t, serr.Error(), "AAAA", "the error never quotes the key")

				return
			}

			require.NoError(t, serr)
			assert.Equal(t, tt.id, signer.ID())
		})
	}
}

// holder is a struct that contains a Signer by value, in an exported and in an unexported field, and one by pointer.
type holder struct {
	Pointer    *manifestsig.Signer
	Name       string
	Exported   manifestsig.Signer
	unexported manifestsig.Signer
}

// embedded embeds a Signer by value.
type embedded struct {
	manifestsig.Signer
}

func TestSigner_NeverPrintsTheKey(t *testing.T) {
	t.Parallel()

	signer := signerOf(t, "k", 3)
	_, priv := seeded(3)
	seed := priv.Seed()

	leaks := []string{
		hex.EncodeToString(priv), hex.EncodeToString(seed), fmt.Sprintf("%v", priv), fmt.Sprintf("%v", seed),
	}

	values := map[string]any{
		"pointer":          signer,
		"value":            *signer,
		"value in a slice": []manifestsig.Signer{*signer},
		"contained":        holder{Exported: *signer, unexported: *signer, Pointer: signer, Name: "n"},
		"contained by ptr": &holder{Exported: *signer, unexported: *signer, Pointer: signer, Name: "n"},
		"embedded":         embedded{Signer: *signer},
		"in a map":         map[string]manifestsig.Signer{"k": *signer},
	}

	for name, value := range values {
		for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%x", "%d", "%q"} {
			t.Run(name+" "+verb, func(t *testing.T) {
				t.Parallel()

				out := fmt.Sprintf(verb, value)
				for _, leak := range leaks {
					assert.NotContains(t, out, leak)
				}
			})
		}
	}

	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%x", "%d", "%q"} {
		assert.Equal(t, "[REDACTED]", fmt.Sprintf(verb, signer), verb)
		assert.Equal(t, "[REDACTED]", fmt.Sprintf(verb, *signer), verb)
	}

	assert.Equal(t, "[REDACTED]", signer.String())
	assert.Equal(t, "[REDACTED]", signer.GoString())
}

func TestSigner_EncodersAndLogsNeverPrintTheKey(t *testing.T) {
	t.Parallel()

	signer := signerOf(t, "k", 3)
	_, priv := seeded(3)
	leaks := []string{hex.EncodeToString(priv), hex.EncodeToString(priv.Seed()), fmt.Sprintf("%v", priv)}

	encoders := map[string]func(v any) (string, error){
		"json": func(v any) (string, error) {
			out, err := json.Marshal(v)

			return string(out), err
		},
		"yaml": func(v any) (string, error) {
			out, err := yaml.Marshal(v)

			return string(out), err
		},
		"slog text": func(v any) (string, error) {
			var out bytes.Buffer

			slog.New(slog.NewTextHandler(&out, nil)).Info("signer", slog.Any("signer", v))

			return out.String(), nil
		},
		"slog json": func(v any) (string, error) {
			var out bytes.Buffer

			slog.New(slog.NewJSONHandler(&out, nil)).Info("signer", slog.Any("signer", v))

			return out.String(), nil
		},
	}

	values := map[string]any{
		"pointer":   signer,
		"value":     *signer,
		"contained": holder{Exported: *signer, unexported: *signer, Pointer: signer, Name: "n"},
		"embedded":  embedded{Signer: *signer},
	}

	for encoder, encode := range encoders {
		for name, value := range values {
			t.Run(encoder+" "+name, func(t *testing.T) {
				t.Parallel()

				out, err := encode(value)
				require.NoError(t, err)

				for _, leak := range leaks {
					assert.NotContains(t, out, leak)
				}
			})
		}
	}
}

func TestSigner_Public(t *testing.T) {
	t.Parallel()

	pub, _ := seeded(3)
	got := signerOf(t, "k", 3).Public()

	assert.Equal(t, "k", got.ID)
	assert.Equal(t, pub, got.Key)
}

func TestNewVerifier(t *testing.T) {
	t.Parallel()

	one, _ := seeded(4)
	two, _ := seeded(5)

	tests := []struct {
		wantErr error
		name    string
		keys    []manifestsig.PublicKey
	}{
		{name: "two keys", keys: []manifestsig.PublicKey{{ID: "a", Key: one}, {ID: "b", Key: two}}},
		{name: "no key", wantErr: manifestsig.ErrKey},
		{
			name:    "duplicate id",
			keys:    []manifestsig.PublicKey{{ID: "a", Key: one}, {ID: "a", Key: two}},
			wantErr: manifestsig.ErrDuplicateKey,
		},
		{name: "bad id", keys: []manifestsig.PublicKey{{ID: "a/b", Key: one}}, wantErr: manifestsig.ErrInvalidKeyID},
		{name: "short key", keys: []manifestsig.PublicKey{{ID: "a", Key: one[:5]}}, wantErr: manifestsig.ErrKey},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			verifier, err := manifestsig.NewVerifier(tt.keys...)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.NotNil(t, verifier)
		})
	}
}

func TestSigner_JSONIsAnEmptyObject(t *testing.T) {
	t.Parallel()

	signer := signerOf(t, "k", 3)

	for name, value := range map[string]any{"by pointer": signer, "by value": *signer} {
		out, err := json.Marshal(value)
		require.NoError(t, err, name)
		assert.JSONEq(t, `{}`, string(out), name)
	}
}
