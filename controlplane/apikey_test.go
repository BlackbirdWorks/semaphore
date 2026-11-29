package controlplane_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/controlplane"
)

const (
	plainKey   = "3f2b8c1e-9a4d-4e7b-b1c6-0d5a2e8f7c93" // a plain key with the shape of a UUID: one shape among all
	tokenKey   = "k-7c1d9e52a0b84f3d8e6a21b5c4d3f9a8"
	tokenKey2  = "k-0a1b2c3d4e5f60718293a4b5c6d7e8f9"
	idWeb1     = "web-1"
	idWeb2     = "web-2"
	sourceName = "flags"
	setHeader  = "apiVersion: semaphore/v1\nkind: FlagSet\nflagSets:\n  - name: web\n    sources: [flags]\n"
)

func entryOf(id, key string) controlplane.APIKey {
	return controlplane.APIKey{ID: id, SHA256: controlplane.HashKeyHex(key)}
}

func TestUnmarshalFlagSet_APIKeys(t *testing.T) {
	t.Parallel()

	expires := time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)
	digest := controlplane.HashKeyHex(tokenKey)

	tests := []struct {
		name        string
		data        string
		wantKeys    []controlplane.APIKey
		wantUnknown []string
		wantErr     bool
	}{
		{
			name:     "plain keys only",
			data:     setHeader + "    apiKeys: [" + plainKey + ", other]\n",
			wantKeys: controlplane.PlainKeys(plainKey, "other"),
		},
		{
			name: "a plain key and an entry in one list",
			data: setHeader + "    apiKeys:\n      - " + plainKey + "\n      - {id: web-1, sha256: " + digest + "}\n",
			wantKeys: []controlplane.APIKey{
				{Plain: plainKey}, {ID: idWeb1, SHA256: digest},
			},
		},
		{
			name: "an entry with an expiry",
			data: setHeader + "    apiKeys:\n      - id: web-1\n        sha256: " + digest +
				"\n        expires: 2027-01-02T03:04:05Z\n",
			wantKeys: []controlplane.APIKey{{ID: idWeb1, SHA256: digest, Expires: &expires}},
		},
		{
			name: "an expiry written as a quoted string",
			data: setHeader + "    apiKeys:\n      - {id: web-1, sha256: " + digest +
				", expires: \"2027-01-02T03:04:05Z\"}\n",
			wantKeys: []controlplane.APIKey{{ID: idWeb1, SHA256: digest, Expires: &expires}},
		},
		{
			name: "JSON with both forms",
			data: `{"apiVersion":"semaphore/v1","kind":"FlagSet","flagSets":[{"name":"web","sources":["flags"],` +
				`"apiKeys":["` + plainKey + `",{"id":"web-1","sha256":"` + digest + `","expires":"2027-01-02T03:04:05Z"}]}]}`,
			wantKeys: []controlplane.APIKey{{Plain: plainKey}, {ID: idWeb1, SHA256: digest, Expires: &expires}},
		},
		{
			name:        "an unknown field of an entry is reported",
			data:        setHeader + "    apiKeys:\n      - {id: web-1, sha256: " + digest + ", extra: 1}\n",
			wantKeys:    []controlplane.APIKey{{ID: idWeb1, SHA256: digest}},
			wantUnknown: []string{"flagSets[0].apiKeys[0].extra"},
		},
		{name: "an entry that is a list", data: setHeader + "    apiKeys: [[a, b]]\n", wantErr: true},
		{
			name:    "an expiry that is not a timestamp",
			data:    setHeader + "    apiKeys: [{id: web-1, sha256: " + digest + ", expires: soon}]\n",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc, info, err := controlplane.UnmarshalFlagSet([]byte(tt.data))
			if tt.wantErr {
				require.ErrorIs(t, err, controlplane.ErrDecode)
				assert.NotContains(t, err.Error(), plainKey)

				return
			}

			require.NoError(t, err)
			require.Len(t, doc.FlagSets, 1)
			assert.Equal(t, tt.wantKeys, doc.FlagSets[0].APIKeys)
			assert.Equal(t, tt.wantUnknown, info.UnknownFields)
		})
	}
}

func TestMarshalFlagSet_APIKeys(t *testing.T) {
	t.Parallel()

	expires := time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)
	keys := []controlplane.APIKey{
		{Plain: plainKey},
		{ID: idWeb1, SHA256: controlplane.HashKeyHex(tokenKey), Expires: &expires},
		entryOf(idWeb2, tokenKey2),
	}
	doc := &controlplane.FlagSetDocument{
		FlagSets: []controlplane.FlagSet{{Name: "web", Sources: []string{sourceName}, APIKeys: keys}},
	}

	tests := []struct {
		name         string
		marshal      func(*controlplane.FlagSetDocument) ([]byte, error)
		wantContains []string
	}{
		{
			name:    "yaml",
			marshal: controlplane.MarshalFlagSet,
			wantContains: []string{
				"- \"" + plainKey + "\"\n",
				"- id: web-1\n        sha256: \"" + controlplane.HashKeyHex(
					tokenKey,
				) + "\"\n        expires: 2027-01-02T03:04:05Z\n",
				"- id: web-2\n",
			},
		},
		{
			name:    "json",
			marshal: controlplane.MarshalFlagSetJSON,
			wantContains: []string{
				`"` + plainKey + `"`,
				`"id": "web-1"`,
				`"expires": "2027-01-02T03:04:05Z"`,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			data, err := tt.marshal(doc)
			require.NoError(t, err)

			for _, want := range tt.wantContains {
				assert.Contains(t, string(data), want)
			}

			back, _, err := controlplane.UnmarshalFlagSet(data)
			require.NoError(t, err)
			assert.Equal(t, keys, back.FlagSets[0].APIKeys, "the document reads back as written")
		})
	}
}

func TestValidateFlagSet_APIKeys(t *testing.T) {
	t.Parallel()

	good := controlplane.HashKeyHex(tokenKey)
	long := strings.Repeat("a", controlplane.MaxKeyIDLength)

	tests := []struct {
		name         string
		sets         [][]controlplane.APIKey
		wantProblems []problem
	}{
		{name: "a UUID-shaped plain key", sets: [][]controlplane.APIKey{controlplane.PlainKeys(plainKey)}},
		{name: "a short plain key", sets: [][]controlplane.APIKey{controlplane.PlainKeys("x")}},
		{
			name: "plain keys and entries together",
			sets: [][]controlplane.APIKey{{{Plain: plainKey}, entryOf(idWeb1, tokenKey), entryOf(idWeb2, tokenKey2)}},
		},
		{
			name: "an id of the longest size",
			sets: [][]controlplane.APIKey{{{ID: long, SHA256: good}}},
		},
		{
			name: "an upper case digest",
			sets: [][]controlplane.APIKey{{{ID: idWeb1, SHA256: strings.ToUpper(good)}}},
		},
		{
			name:         "an empty plain key",
			sets:         [][]controlplane.APIKey{controlplane.PlainKeys("")},
			wantProblems: []problem{set(controlplane.CodeInvalidValue, "web", 0, "flagSets[0].apiKeys[0]")},
		},
		{
			name:         "an entry without an id",
			sets:         [][]controlplane.APIKey{{{SHA256: good}}},
			wantProblems: []problem{set(controlplane.CodeMissingValue, "web", 0, "flagSets[0].apiKeys[0].id")},
		},
		{
			name:         "an entry without a digest",
			sets:         [][]controlplane.APIKey{{{ID: idWeb1}}},
			wantProblems: []problem{set(controlplane.CodeMissingValue, "web", 0, "flagSets[0].apiKeys[0].sha256")},
		},
		{
			name:         "an id that is too long",
			sets:         [][]controlplane.APIKey{{{ID: long + "a", SHA256: good}}},
			wantProblems: []problem{set(controlplane.CodeInvalidValue, "web", 0, "flagSets[0].apiKeys[0].id")},
		},
		{
			name:         "an id with a space",
			sets:         [][]controlplane.APIKey{{{ID: "web 1", SHA256: good}}},
			wantProblems: []problem{set(controlplane.CodeInvalidValue, "web", 0, "flagSets[0].apiKeys[0].id")},
		},
		{
			name:         "an id that starts with a dash",
			sets:         [][]controlplane.APIKey{{{ID: "-web", SHA256: good}}},
			wantProblems: []problem{set(controlplane.CodeInvalidValue, "web", 0, "flagSets[0].apiKeys[0].id")},
		},
		{
			name:         "a digest that is too short",
			sets:         [][]controlplane.APIKey{{{ID: idWeb1, SHA256: good[:63]}}},
			wantProblems: []problem{set(controlplane.CodeInvalidValue, "web", 0, "flagSets[0].apiKeys[0].sha256")},
		},
		{
			name:         "a digest that is not hexadecimal",
			sets:         [][]controlplane.APIKey{{{ID: idWeb1, SHA256: "g" + good[1:]}}},
			wantProblems: []problem{set(controlplane.CodeInvalidValue, "web", 0, "flagSets[0].apiKeys[0].sha256")},
		},
		{
			name:         "an id used twice in a flag set",
			sets:         [][]controlplane.APIKey{{entryOf(idWeb1, tokenKey), entryOf(idWeb1, tokenKey2)}},
			wantProblems: []problem{set(controlplane.CodeDuplicateName, "web", 0, "flagSets[0].apiKeys[1].id")},
		},
		{
			name:         "a digest used twice in a flag set",
			sets:         [][]controlplane.APIKey{{entryOf(idWeb1, tokenKey), entryOf(idWeb2, tokenKey)}},
			wantProblems: []problem{set(controlplane.CodeDuplicateKey, "web", 0, "flagSets[0].apiKeys[1].sha256")},
		},
		{
			name: "an entry that stands for a plain key of the flag set",
			sets: [][]controlplane.APIKey{{{Plain: tokenKey}, entryOf(idWeb1, tokenKey)}},
			wantProblems: []problem{
				set(controlplane.CodeDuplicateKey, "web", 0, "flagSets[0].apiKeys[1].sha256"),
			},
		},
		{
			name: "an entry that stands for a plain key of an earlier flag set",
			sets: [][]controlplane.APIKey{controlplane.PlainKeys(tokenKey), {entryOf(idWeb1, tokenKey)}},
			wantProblems: []problem{
				set(controlplane.CodeDuplicateKey, "other", 1, "flagSets[1].apiKeys[0].sha256"),
			},
		},
		{
			name: "a plain key that an earlier entry stands for",
			sets: [][]controlplane.APIKey{{entryOf(idWeb1, tokenKey)}, controlplane.PlainKeys(tokenKey)},
			wantProblems: []problem{
				set(controlplane.CodeDuplicateKey, "other", 1, "flagSets[1].apiKeys[0]"),
			},
		},
		{
			name: "an id may be used by two flag sets",
			sets: [][]controlplane.APIKey{{entryOf(idWeb1, tokenKey)}, {entryOf(idWeb1, tokenKey2)}},
		},
		{
			name:         "a key that is both forms",
			sets:         [][]controlplane.APIKey{{{Plain: plainKey, ID: idWeb1, SHA256: good}}},
			wantProblems: []problem{set(controlplane.CodeInvalidValue, "web", 0, "flagSets[0].apiKeys[0]")},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := &controlplane.FlagSetDocument{}

			for i, keys := range tt.sets {
				name := "web"
				if i > 0 {
					name = "other"
				}

				doc.FlagSets = append(doc.FlagSets, controlplane.FlagSet{
					Name: name, Sources: []string{sourceName}, APIKeys: keys,
				})
			}

			err := controlplane.ValidateFlagSet(doc, nil)
			if tt.wantProblems == nil {
				require.NoError(t, err)

				return
			}

			assert.Equal(t, tt.wantProblems, problemsOf(t, err))

			text := err.Error()
			for _, secret := range []string{plainKey, tokenKey, tokenKey2, good, controlplane.HashKeyHex(tokenKey2)} {
				assert.NotContains(t, text, secret, "a problem never prints a key or a digest")
			}
		})
	}
}

func TestValidateFlagSetDocuments_APIKeys(t *testing.T) {
	t.Parallel()

	docs := []*controlplane.FlagSetDocument{
		{
			FlagSets: []controlplane.FlagSet{
				{Name: "a", Sources: []string{sourceName}, APIKeys: controlplane.PlainKeys(tokenKey)},
			},
		},
		{
			FlagSets: []controlplane.FlagSet{
				{Name: "b", Sources: []string{sourceName}, APIKeys: []controlplane.APIKey{entryOf(idWeb1, tokenKey)}},
			},
		},
	}

	err := controlplane.ValidateFlagSetDocuments(docs, nil)

	assert.Equal(t, []problem{
		set(controlplane.CodeDuplicateKey, "b", 0, "documents[1].flagSets[0].apiKeys[0].sha256"),
	}, problemsOf(t, err))
}

func TestHashKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		key     string
		wantHex string
	}{
		{"no text", "", "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"},
		{"abc", textABC, "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.wantHex, controlplane.HashKeyHex(tt.key))

			digest := controlplane.HashKey(tt.key)
			parsed, ok := controlplane.ParseDigest(tt.wantHex)

			require.True(t, ok)
			assert.Equal(t, digest, parsed)
		})
	}
}

func TestParseDigest(t *testing.T) {
	t.Parallel()

	good := controlplane.HashKeyHex(textABC)

	tests := []struct {
		name   string
		text   string
		wantOK bool
	}{
		{"lower case", good, true},
		{"upper case", strings.ToUpper(good), true},
		{"blank", "", false},
		{"short", good[:62], false},
		{"long", good + "0", false},
		{"not hexadecimal", "z" + good[1:], false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, ok := controlplane.ParseDigest(tt.text)

			assert.Equal(t, tt.wantOK, ok)
		})
	}
}

func TestPlainKeys(t *testing.T) {
	t.Parallel()

	assert.Nil(t, controlplane.PlainKeys())
	assert.Equal(t, []controlplane.APIKey{{Plain: "a"}, {Plain: "b"}}, controlplane.PlainKeys("a", "b"))
}

func TestAPIKey_Hashed(t *testing.T) {
	t.Parallel()

	when := time.Time{}

	tests := []struct {
		key        controlplane.APIKey
		name       string
		wantHashed bool
	}{
		{name: "plain", key: controlplane.APIKey{Plain: plainKey}, wantHashed: false},
		{name: "zero value", key: controlplane.APIKey{}, wantHashed: false},
		{name: "id only", key: controlplane.APIKey{ID: "x"}, wantHashed: true},
		{name: "digest only", key: controlplane.APIKey{SHA256: "x"}, wantHashed: true},
		{name: "expiry only", key: controlplane.APIKey{Expires: &when}, wantHashed: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.wantHashed, tt.key.Hashed())
		})
	}
}

func TestValidKeyID(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		id   string
		want bool
	}{
		{"letters and digits", "web2", true},
		{"with dot dash underscore", "web-1.a_b", true},
		{"longest", strings.Repeat("a", controlplane.MaxKeyIDLength), true},
		{"too long", strings.Repeat("a", controlplane.MaxKeyIDLength+1), false},
		{"blank", "", false},
		{"leading dash", "-a", false},
		{"space", "a b", false},
		{"newline", "a\nb", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, controlplane.ValidKeyID(tt.id))
		})
	}
}

// An APIKey written with encoding/json or yaml.v3 and read back is the same key: a plain key stays a plain string.
func TestAPIKey_RoundTrip(t *testing.T) {
	t.Parallel()

	expires := time.Date(2027, time.January, 2, 3, 4, 5, 0, time.UTC)
	digest := controlplane.HashKeyHex(tokenKey)

	tests := []struct {
		name     string
		key      controlplane.APIKey
		wantJSON string
		wantYAML string
	}{
		{
			name: "a plain key", key: controlplane.APIKey{Plain: plainKey},
			wantJSON: `"` + plainKey + `"`, wantYAML: plainKey + "\n",
		},
		{
			name: "a plain key that looks like a number", key: controlplane.APIKey{Plain: "12345"},
			wantJSON: `"12345"`, wantYAML: "\"12345\"\n",
		},
		{
			name: "an entry", key: controlplane.APIKey{ID: idWeb1, SHA256: digest},
			wantJSON: `{"id":"` + idWeb1 + `","sha256":"` + digest + `"}`,
			wantYAML: "id: " + idWeb1 + "\nsha256: " + digest + "\n",
		},
		{
			name: "an entry with an expiry", key: controlplane.APIKey{ID: idWeb1, SHA256: digest, Expires: &expires},
			wantJSON: `{"expires":"2027-01-02T03:04:05Z","id":"` + idWeb1 + `","sha256":"` + digest + `"}`,
			wantYAML: "expires: 2027-01-02T03:04:05Z\nid: " + idWeb1 + "\nsha256: " + digest + "\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			asJSON, err := json.Marshal(tt.key)
			require.NoError(t, err)
			assert.JSONEq(t, tt.wantJSON, string(asJSON))

			var fromJSON controlplane.APIKey

			require.NoError(t, json.Unmarshal(asJSON, &fromJSON))
			assert.Equal(t, tt.key, fromJSON)

			asYAML, err := yaml.Marshal(tt.key)
			require.NoError(t, err)
			assert.YAMLEq(t, tt.wantYAML, string(asYAML))

			var fromYAML controlplane.APIKey

			require.NoError(t, yaml.Unmarshal(asYAML, &fromYAML))
			assert.Equal(t, tt.key, fromYAML)
		})
	}
}

func TestAPIKey_UnmarshalJSON(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		data    string
		want    controlplane.APIKey
		wantErr bool
	}{
		{name: "a string", data: `"` + textABC + `"`, want: controlplane.APIKey{Plain: textABC}},
		{name: "an object", data: `{"id":"a","sha256":"b"}`, want: controlplane.APIKey{ID: "a", SHA256: "b"}},
		{name: "an unknown field", data: `{"id":"a","plain":"x"}`, wantErr: true},
		{name: "a number", data: `5`, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var got controlplane.APIKey

			err := json.Unmarshal([]byte(tt.data), &got)
			if tt.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

// A key formatted by mistake (%v, %+v, %#v, %s) never shows the plain key.
func TestAPIKey_String(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		key  controlplane.APIKey
		want string
	}{
		{name: "a plain key", key: controlplane.APIKey{Plain: plainKey}, want: "APIKey(plain)"},
		{name: "entry", key: controlplane.APIKey{ID: idWeb1, SHA256: "ab"}, want: "APIKey(" + idWeb1 + ")"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.key.String())
			assert.Equal(t, "<"+tt.want+">", fmt.Sprintf("<%v>", tt.key))
			assert.Equal(t, "<"+tt.want+">", fmt.Sprintf("<%+v>", &tt.key))
			assert.Equal(t, "<"+tt.want+">", fmt.Sprintf("<%#v>", tt.key))
			assert.NotContains(t, fmt.Sprintf("%v", []controlplane.APIKey{tt.key}), plainKey)
		})
	}
}

func TestAPIKey_MarshalAmbiguous(t *testing.T) {
	t.Parallel()

	key := controlplane.APIKey{Plain: plainKey, ID: idWeb1}

	_, err := json.Marshal(key)
	require.ErrorIs(t, err, controlplane.ErrAmbiguousKey)
	assert.NotContains(t, err.Error(), plainKey)

	_, err = yaml.Marshal(key)
	require.ErrorIs(t, err, controlplane.ErrAmbiguousKey)
}
