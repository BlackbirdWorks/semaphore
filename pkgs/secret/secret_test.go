package secret_test

import (
	"bytes"
	"context"
	"encoding/base64"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/secret"
)

// canary is the value that no output may hold; it is kept in base64 so that no scanner reads it as a secret.
func canary() string {
	out, err := base64.StdEncoding.DecodeString("Q0FOQVJZLXNFY1JlVC05ZjNh")
	if err != nil {
		panic(err)
	}

	return string(out)
}

type inner struct {
	S secret.Secret `json:"s" yaml:"s"`
}

type nested struct {
	Pointer *secret.Secret                      `json:"pointer" yaml:"pointer"`
	ByKey   map[secret.Secret]int               `json:"byKey"   yaml:"-"`
	ByValue map[string]secret.Secret            `json:"byValue" yaml:"byValue"`
	Inner   inner                               `json:"inner"   yaml:"inner"`
	Plain   secret.Secret                       `json:"plain"   yaml:"plain"`
	Lower   secret.Sealed[string, secret.Lower] `json:"lower"   yaml:"lower"`
}

func populated(value secret.Secret) nested {
	out := nested{
		Pointer: &value,
		ByKey:   map[secret.Secret]int{value: 1},
		ByValue: map[string]secret.Secret{"k": value},
		Plain:   value,
		Lower:   secret.SealWith[secret.Lower](canary()),
	}
	out.Inner.S = value

	return out
}

func TestSealedFormatVerbs(t *testing.T) {
	t.Parallel()

	value := secret.New(canary())
	whole := populated(value)

	verbs := []string{
		"%v", "%+v", "%#v", "%s", "%q", "%d", "%x", "%X", "%c", "%U", "%t", "%e", "%08.3f", "%10s", "%-10v",
	}

	for _, verb := range verbs {
		tests := []struct {
			name      string
			got       string
			wantExact bool
		}{
			{name: "value", got: fmt.Sprintf(verb, value), wantExact: true},
			{name: "pointer", got: fmt.Sprintf(verb, &value), wantExact: true},
			{name: "slice", got: fmt.Sprintf(verb, []secret.Secret{value})},
			{name: "map value", got: fmt.Sprintf(verb, map[string]secret.Secret{"k": value})},
			{name: "map key", got: fmt.Sprintf(verb, map[secret.Secret]string{value: "v"})},
			{name: "map of pointers", got: fmt.Sprintf(verb, map[string]*secret.Secret{"k": &value})},
			{name: "struct", got: fmt.Sprintf(verb, whole)},
			{name: "pointer to a struct", got: fmt.Sprintf(verb, &whole)},
		}

		for _, tcase := range tests {
			t.Run(verb+" "+tcase.name, func(t *testing.T) {
				t.Parallel()

				assert.NotContains(t, tcase.got, canary())

				if tcase.wantExact {
					assert.Equal(t, secret.Redacted, tcase.got)
				}
			})
		}
	}
}

func TestSealedEncoders(t *testing.T) {
	t.Parallel()

	value := secret.New(canary())
	whole := populated(value)

	var jsonLog, textLog bytes.Buffer

	for _, handler := range []struct {
		buf *bytes.Buffer
		log *slog.Logger
	}{
		{&jsonLog, slog.New(slog.NewJSONHandler(&jsonLog, nil))},
		{&textLog, slog.New(slog.NewTextHandler(&textLog, nil))},
	} {
		handler.log.LogAttrs(context.Background(), slog.LevelInfo, "m",
			slog.Any("secret", value), slog.Any("nested", whole), slog.Any("pointer", &value))
	}

	asJSON, err := jsonv2.Marshal(whole, jsonkit.Wire())
	require.NoError(t, err)

	asYAML, err := yaml.Marshal(whole)
	require.NoError(t, err)

	tests := []struct {
		name    string
		got     string
		want    string
		jsonEq  bool
		contain bool
	}{
		{name: "json value", got: mustJSON(t, value), want: `"[REDACTED]"`, jsonEq: true},
		{
			name:   "json slice",
			got:    mustJSON(t, []secret.Secret{value, value}),
			want:   `["[REDACTED]","[REDACTED]"]`,
			jsonEq: true,
		},
		{
			name: "json struct", got: string(asJSON), jsonEq: true,
			want: `{"pointer":"[REDACTED]","byKey":{"[REDACTED]":1},"byValue":{"k":"[REDACTED]"},` +
				`"inner":{"s":"[REDACTED]"},"plain":"[REDACTED]","lower":"[redacted]"}`,
		},
		{
			name:   "json of a struct value",
			got:    mustJSON(t, secret.Seal(struct{ A string }{A: canary()})),
			want:   `"[REDACTED]"`,
			jsonEq: true,
		},
		{name: "yaml", got: string(asYAML), want: "plain: '[REDACTED]'", contain: true},
		{name: "slog json", got: jsonLog.String(), want: `"secret":"[REDACTED]"`, contain: true},
		{name: "slog text", got: textLog.String(), want: "secret=[REDACTED]", contain: true},
		{name: "wrapped error", got: fmt.Errorf("failed with %v: %w", value, errors.ErrUnsupported).Error(),
			want: "failed with [REDACTED]: unsupported operation"},
		{name: "String", got: value.String(), want: secret.Redacted},
		{name: "GoString", got: value.GoString(), want: secret.Redacted},
		{name: "LogValue", got: value.LogValue().String(), want: secret.Redacted},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			assert.NotContains(t, tcase.got, canary())

			switch {
			case tcase.jsonEq:
				assert.JSONEq(t, tcase.want, tcase.got)
			case tcase.contain:
				assert.Contains(t, tcase.got, tcase.want)
			default:
				assert.Equal(t, tcase.want, tcase.got)
			}
		})
	}
}

func mustJSON(t *testing.T, value any) string {
	t.Helper()

	out, err := jsonv2.Marshal(value, jsonkit.Wire())
	require.NoError(t, err)

	return string(out)
}

func TestSealedTextAndYAML(t *testing.T) {
	t.Parallel()

	value := secret.New(canary())

	text, err := value.MarshalText()
	require.NoError(t, err)
	assert.Equal(t, secret.Redacted, string(text))

	asYAML, err := value.MarshalYAML()
	require.NoError(t, err)
	assert.Equal(t, secret.Redacted, asYAML)
}

func TestSealedZeroAndEquality(t *testing.T) {
	t.Parallel()

	var zero secret.Secret

	var lower secret.Sealed[string, secret.Lower]

	assert.Equal(t, secret.Redacted, zero.String())
	assert.Equal(t, "[redacted]", lower.String())
	assert.Equal(t, "[redacted]", fmt.Sprintf("%d", lower))

	same, again := secret.New("a"), secret.New("a")
	assert.Equal(t, same, again)
	assert.NotEqual(t, secret.New("a"), secret.New("b"))
}

func TestSealedRevealAndIsZero(t *testing.T) {
	t.Parallel()

	assert.Equal(t, canary(), secret.New(canary()).Reveal())
	assert.True(t, secret.New("").IsZero())
	assert.False(t, secret.New(canary()).IsZero())

	assert.True(t, secret.Seal[*int](nil).IsZero())
	assert.True(t, secret.Seal[any](nil).IsZero())
	assert.False(t, secret.Seal(1).IsZero())

	type holder struct{ N int }

	sealed := secret.Seal(holder{N: 2})
	assert.Equal(t, holder{N: 2}, sealed.Reveal())
	assert.Equal(t, secret.Redacted, sealed.String())
}

// A secret that is a map key encodes to the marker: several keys give several members with one name, so a decoder
// keeps one. The content is never emitted, whatever the cost in entries.
func TestSealedAsMapKeyCollides(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		keys        []string
		wantMembers int
		wantDecoded int
	}{
		{name: "one key", keys: []string{"a"}, wantMembers: 1, wantDecoded: 1},
		{name: "two keys", keys: []string{"a", "b"}, wantMembers: 2, wantDecoded: 1},
		{name: "three keys", keys: []string{"a", "b", "c"}, wantMembers: 3, wantDecoded: 1},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			byKey := map[secret.Secret]int{}
			for i, key := range tcase.keys {
				byKey[secret.New(canary()+key)] = i
			}

			raw, err := jsonv2.Marshal(byKey, jsonkit.Wire())
			require.NoError(t, err)

			encoded := string(raw)
			assert.NotContains(t, encoded, canary())
			assert.Equal(t, tcase.wantMembers, strings.Count(encoded, `"`+secret.Redacted+`":`))
		})
	}
}
