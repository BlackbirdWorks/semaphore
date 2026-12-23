package corehttp_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

func TestInfo_APIKeyRotationKeepsFlagSetChecksumsUnchanged(t *testing.T) {
	t.Parallel()

	rotatedKey := testsecret.Decode("dGVuYW50LWtleS1yb3RhdGVkLTI=")

	rig := newV2With(t, &v2Options{cold: true})
	rig.flags[flagsObject] = []byte("bool-flag:\n  variations: {enabled: true, disabled: false}\n" +
		"  defaultRule: {variation: enabled}\n")
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{flagsObject}, APIKeys: []string{tenantKey},
	}}
	rig.publish(t)
	rig.poll(t)

	code, _, _ := do(t, http.MethodPost, rig.url+pathOFREPOne+"bool-flag", userCtx, keyHeader(tenantKey))
	require.Equal(t, http.StatusOK, code)

	first := configInfoOf(t, rig.opsURL).Config.FlagSources
	firstObj := findFlagSetSourceObj(t, first)
	firstRuntimeObj := findFlagSetRuntimeObj(t, configInfoOf(t, rig.opsURL).Config.Objects)

	rawDoc, err := flagspec.MarshalFlagSet(&flagspec.FlagSetFile{FlagSets: rig.sets})
	require.NoError(t, err)

	assert.NotEqual(t, flagspec.ChecksumOf(rawDoc).Value, firstObj.Checksum)
	assert.NotEqual(t, int64(len(rawDoc)), firstObj.Size)
	assert.Equal(t, firstObj.Checksum, firstRuntimeObj.ChecksumHeld)
	assert.Equal(t, firstObj.Checksum, firstRuntimeObj.ChecksumListed)

	// Rotate API keys only.
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{flagsObject}, APIKeys: []string{rotatedKey},
	}}
	rig.publish(t)
	rig.poll(t)

	oldCode, _, _ := do(t, http.MethodPost, rig.url+pathOFREPOne+"bool-flag", userCtx, keyHeader(tenantKey))
	newCode, _, _ := do(t, http.MethodPost, rig.url+pathOFREPOne+"bool-flag", userCtx, keyHeader(rotatedKey))
	assert.Equal(t, http.StatusUnauthorized, oldCode)
	assert.Equal(t, http.StatusOK, newCode)

	afterInfo := configInfoOf(t, rig.opsURL).Config
	after := afterInfo.FlagSources
	afterObj := findFlagSetSourceObj(t, after)
	afterRuntimeObj := findFlagSetRuntimeObj(t, afterInfo.Objects)

	assert.Equal(t, first.ContentChecksum, after.ContentChecksum)
	assert.Equal(t, firstObj.Checksum, afterObj.Checksum)
	assert.Equal(t, firstObj.Size, afterObj.Size)
	assert.Equal(t, afterObj.Checksum, afterRuntimeObj.ChecksumHeld)
	assert.Equal(t, afterObj.Checksum, afterRuntimeObj.ChecksumListed)
}

func findFlagSetSourceObj(t *testing.T, info *model.FlagSourceInfo) model.FlagSourceObjectInfo {
	t.Helper()
	require.NotNil(t, info)

	for _, obj := range info.Objects {
		if obj.Kind == flagspec.KindFlagSets {
			return obj
		}
	}

	require.FailNow(t, "no flagSets object in flagSources info")

	return model.FlagSourceObjectInfo{}
}

func findFlagSetRuntimeObj(t *testing.T, objs []model.ObjectInfo) model.ObjectInfo {
	t.Helper()

	for i := range objs {
		if objs[i].Kind == flagspec.KindFlagSets {
			return objs[i]
		}
	}

	require.FailNow(t, "no flagSets object in runtime info")

	return model.ObjectInfo{}
}
