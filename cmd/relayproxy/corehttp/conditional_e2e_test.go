package corehttp_test

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/api/middleware"
	"github.com/blackbirdworks/semaphore/controlplane"
)

const (
	unknownKey   = "unknown"
	configAll    = `{}`
	configList   = `{"flags":["bool-flag","string-flag"]}`
	configOther  = `{"flags":["number-flag"]}`
	configBroken = `{`
	// stringFlagEdited is the string-flag of flagsYAML with another variation value.
	stringFlagEdited = "a: gamma"
	// oddFlagYAML is a flag whose key the JSON encoding escapes: the tag of the flag change body is the one of the
	// bytes that are sent.
	oddFlagYAML = "\"odd<&>flag\":\n  variations: {on: true}\n  defaultRule: {variation: on}\n"
)

type conditional struct {
	tag    string
	body   string
	status int
}

// conditionalGet sends the request with the tag (none when empty) and returns what the relay answered.
func conditionalGet(tb testing.TB, rig *v2, method, path, body, key, ifNoneMatch string) (conditional, http.Header) {
	tb.Helper()

	headers := keyHeader(key)
	if ifNoneMatch != "" {
		headers.Set("If-None-Match", ifNoneMatch)
	}

	status, header, out := do(tb, method, rig.url+path, body, headers)

	return conditional{status: status, tag: header.Get("ETag"), body: string(out)}, header
}

// The flag change endpoint tags the body it sends (a length and a SHA-1, as before), answers 304 to the tag of the
// current body with nothing built, and gives a new tag to a request that holds the tag of a body that changed. Whatever
// the answer, the tag names the bytes that come with it.
func TestE2E_FlagChangeConditional(t *testing.T) {
	t.Parallel()

	tests := []struct {
		reload     func(rig *v2)
		name       string
		key        string
		wantStatus int
		wantSame   bool
	}{
		{name: "the same flags", wantStatus: http.StatusNotModified, wantSame: true, reload: func(*v2) {}},
		{
			name: "the same flags republished", wantStatus: http.StatusNotModified, wantSame: true,
			reload: func(rig *v2) { rig.flags[flagsObject] = []byte(flagsYAML) },
		},
		{
			name: "a flag edited", wantStatus: http.StatusOK,
			reload: func(rig *v2) {
				rig.flags[flagsObject] = []byte(strings.Replace(flagsYAML, "a: alpha", stringFlagEdited, 1))
			},
		},
		{
			name: "a flag added", wantStatus: http.StatusOK,
			reload: func(rig *v2) { rig.flags[flagsObject] = []byte(flagsYAML + addedFlagYAML) },
		},
		{
			name: "a key that escapes in JSON", wantStatus: http.StatusOK,
			reload: func(rig *v2) { rig.flags[flagsObject] = []byte(flagsYAML + oddFlagYAML) },
		},
		{
			name: "another flag set with other flags", key: otherKey, wantStatus: http.StatusOK,
			reload: func(rig *v2) {
				rig.flags[otherSetName] = []byte(addedFlagYAML)
				rig.sets = append(rig.sets, controlplane.FlagSet{
					Name: otherSetName, Sources: []string{otherSetName}, APIKeys: []string{otherKey},
				})
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2(t)

			first, _ := conditionalGet(t, rig, http.MethodGet, pathChange, "", tenantKey, "")
			require.Equal(t, http.StatusOK, first.status)
			assert.Equal(t, middleware.BodyTag([]byte(first.body)), first.tag, "the tag of the bytes that are sent")

			again, _ := conditionalGet(t, rig, http.MethodGet, pathChange, "", tenantKey, first.tag)
			assert.Equal(t, http.StatusNotModified, again.status)
			assert.Equal(t, first.tag, again.tag)
			assert.Empty(t, again.body)

			tt.reload(rig)
			rig.publish(t)
			rig.poll(t)

			key := tt.key
			if key == "" {
				key = tenantKey
			}

			after, _ := conditionalGet(t, rig, http.MethodGet, pathChange, "", key, first.tag)
			assert.Equal(t, tt.wantStatus, after.status)

			if tt.wantStatus == http.StatusNotModified {
				assert.Equal(t, first.tag, after.tag)
				assert.Empty(t, after.body)

				return
			}

			assert.NotEqual(t, first.tag, after.tag, "a body that changed has another tag")
			assert.Equal(t, middleware.BodyTag([]byte(after.body)), after.tag, "the tag of the bytes that are sent")

			// the new tag is the one of the new body
			revalidated, _ := conditionalGet(t, rig, http.MethodGet, pathChange, "", key, after.tag)
			assert.Equal(t, http.StatusNotModified, revalidated.status)
			assert.Empty(t, revalidated.body)
		})
	}
}

// An answer that is not a success carries no tag, and a request that holds a tag does not turn it into a 304.
func TestE2E_ConditionalErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		method     string
		path       string
		body       string
		key        string
		wantStatus int
	}{
		{
			name:       "flag change unknown key",
			method:     http.MethodGet,
			path:       pathChange,
			key:        unknownKey,
			wantStatus: http.StatusUnauthorized,
		},
		{
			name: "flag change admin key", method: http.MethodGet, path: pathChange, key: adminKey,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "configuration unknown key",
			method:     http.MethodPost,
			path:       pathConfig,
			body:       configAll,
			key:        unknownKey,
			wantStatus: http.StatusUnauthorized,
		},
		{
			name: "configuration a body that is not JSON", method: http.MethodPost, path: pathConfig,
			body: configBroken, key: tenantKey, wantStatus: http.StatusBadRequest,
		},
		{
			name: "bulk a body that is not JSON", method: http.MethodPost, path: pathOFREPBulk, body: configBroken,
			key: tenantKey, wantStatus: http.StatusBadRequest,
		},
		{
			name: "bulk unknown key", method: http.MethodPost, path: pathOFREPBulk, body: plainBody, key: unknownKey,
			wantStatus: http.StatusUnauthorized,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2(t)

			for _, match := range []string{"*", `"0-da39a3ee5e6b4b0d3255bfef95601890afd80709"`} {
				got, _ := conditionalGet(t, rig, tt.method, tt.path, tt.body, tt.key, match)

				assert.Equal(t, tt.wantStatus, got.status, match)
				assert.Empty(t, got.tag, match)
				assert.NotEmpty(t, got.body, match)
			}
		})
	}
}

// The configuration endpoint tags what its answer is made of, before it builds it: a request that holds the tag is
// answered 304 with Last-Modified and no body; a tag never validates another list, another flag set with other flags,
// or a flag that was edited; whenever two answers share a tag they are the same bytes.
func TestE2E_FlagConfigurationConditional(t *testing.T) {
	t.Parallel()

	tests := []struct {
		reload     func(rig *v2)
		name       string
		body       string
		key        string
		wantStatus int
	}{
		{name: "every flag nothing changed", body: configAll, wantStatus: http.StatusNotModified, reload: func(*v2) {}},
		{name: "a list nothing changed", body: configList, wantStatus: http.StatusNotModified, reload: func(*v2) {}},
		{
			name: "every flag republished", body: configAll, wantStatus: http.StatusNotModified,
			reload: func(rig *v2) { rig.flags[flagsObject] = []byte(flagsYAML) },
		},
		{
			name: "every flag a flag edited", body: configAll, wantStatus: http.StatusOK,
			reload: func(rig *v2) {
				rig.flags[flagsObject] = []byte(strings.Replace(flagsYAML, "a: alpha", stringFlagEdited, 1))
			},
		},
		{
			name: "every flag a flag added", body: configAll, wantStatus: http.StatusOK,
			reload: func(rig *v2) { rig.flags[flagsObject] = []byte(flagsYAML + addedFlagYAML) },
		},
		{
			name: "a list a listed flag edited", body: configList, wantStatus: http.StatusOK,
			reload: func(rig *v2) {
				rig.flags[flagsObject] = []byte(strings.Replace(flagsYAML, "a: alpha", stringFlagEdited, 1))
			},
		},
		{
			name: "a list a flag that is not listed edited", body: configList, wantStatus: http.StatusNotModified,
			reload: func(rig *v2) {
				rig.flags[flagsObject] = []byte(
					strings.Replace(flagsYAML, "{low: 1, high: 42}", "{low: 2, high: 42}", 1),
				)
			},
		},
		{
			name: "a list a flag added", body: configList, wantStatus: http.StatusNotModified,
			reload: func(rig *v2) { rig.flags[flagsObject] = []byte(flagsYAML + addedFlagYAML) },
		},
		{
			name: "another flag set with other flags", body: configAll, key: otherKey, wantStatus: http.StatusOK,
			reload: func(rig *v2) {
				rig.flags[otherSetName] = []byte(addedFlagYAML)
				rig.sets = append(rig.sets, controlplane.FlagSet{
					Name: otherSetName, Sources: []string{otherSetName}, APIKeys: []string{otherKey},
				})
			},
		},
		{
			name: "another flag set with the same flags", body: configAll, key: otherKey,
			wantStatus: http.StatusNotModified,
			reload: func(rig *v2) {
				rig.sets = append(rig.sets, controlplane.FlagSet{
					Name: otherSetName, Sources: []string{flagsObject}, APIKeys: []string{otherKey},
				})
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2(t)

			first, firstHeader := conditionalGet(t, rig, http.MethodPost, pathConfig, tt.body, tenantKey, "")
			require.Equal(t, http.StatusOK, first.status)
			require.NotEmpty(t, first.tag)

			again, againHeader := conditionalGet(t, rig, http.MethodPost, pathConfig, tt.body, tenantKey, first.tag)
			assert.Equal(t, http.StatusNotModified, again.status)
			assert.Equal(t, first.tag, again.tag)
			assert.Empty(t, again.body)
			assert.Equal(
				t,
				firstHeader.Get("Last-Modified"),
				againHeader.Get("Last-Modified"),
				"the 304 carries Last-Modified",
			)
			assert.NotEmpty(t, againHeader.Get("Last-Modified"))

			tt.reload(rig)
			rig.publish(t)
			rig.poll(t)

			key := tt.key
			if key == "" {
				key = tenantKey
			}

			after, _ := conditionalGet(t, rig, http.MethodPost, pathConfig, tt.body, key, first.tag)
			assert.Equal(t, tt.wantStatus, after.status)

			fresh, _ := conditionalGet(t, rig, http.MethodPost, pathConfig, tt.body, key, "")
			require.Equal(t, http.StatusOK, fresh.status)

			if tt.wantStatus == http.StatusNotModified {
				assert.Empty(t, after.body)
				assert.Equal(t, first.tag, fresh.tag)
				// a tag that is the same names the same bytes
				assert.JSONEq(t, first.body, fresh.body)

				return
			}

			assert.NotEqual(t, first.tag, after.tag)
			assert.NotEqual(t, first.tag, fresh.tag, "a body that changed has another tag")
			assert.Equal(t, fresh.tag, after.tag)
			assert.Equal(t, fresh.body, after.body)
		})
	}
}

// Two lists of one flag set have two tags, and a tag is never accepted for the other list.
func TestE2E_FlagConfigurationTagsOfLists(t *testing.T) {
	t.Parallel()

	rig := newV2(t)

	all, _ := conditionalGet(t, rig, http.MethodPost, pathConfig, configAll, tenantKey, "")
	list, _ := conditionalGet(t, rig, http.MethodPost, pathConfig, configList, tenantKey, "")
	other, _ := conditionalGet(t, rig, http.MethodPost, pathConfig, configOther, tenantKey, "")

	assert.NotEqual(t, all.tag, list.tag)
	assert.NotEqual(t, all.tag, other.tag)
	assert.NotEqual(t, list.tag, other.tag)

	for _, tag := range []string{all.tag, other.tag} {
		got, _ := conditionalGet(t, rig, http.MethodPost, pathConfig, configList, tenantKey, tag)
		assert.Equal(t, http.StatusOK, got.status, "the tag of another list")
		assert.Equal(t, list.body, got.body)
	}

	weak, _ := conditionalGet(t, rig, http.MethodPost, pathConfig, configList, tenantKey, "W/"+list.tag)
	assert.Equal(t, http.StatusNotModified, weak.status, "a weak tag matches")

	several, _ := conditionalGet(t, rig, http.MethodPost, pathConfig, configList, tenantKey, all.tag+", "+list.tag)
	assert.Equal(t, http.StatusNotModified, several.status, "a list of tags that holds it")
}
