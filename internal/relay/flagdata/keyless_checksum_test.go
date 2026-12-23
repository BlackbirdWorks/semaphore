package flagdata_test

import (
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

func newChainWithOnGeneration(
	t *testing.T, store *chainStore, onGen func(*flagdata.Generation),
) *chain {
	t.Helper()

	builtChain := newChain(t, store, nil)
	builtChain.cons = flagdata.New(&flagdata.Config{
		Applier:      builtChain.rec,
		Now:          builtChain.clk.Now,
		Logger:       slog.New(slog.NewJSONHandler(builtChain.logs, nil)),
		OnGeneration: onGen,
	})

	return builtChain
}

func flagSetObject(t *testing.T, status *flagdata.Status) flagspec.Object {
	t.Helper()

	for i := range status.Objects {
		if status.Objects[i].Kind == flagspec.KindFlagSets {
			return status.Objects[i]
		}
	}

	require.FailNow(t, "no flagSets object in status")

	return flagspec.Object{}
}

func rawFlagSetDigest(t *testing.T, cons *flagdata.Generation) (flagspec.Checksum, int64) {
	t.Helper()

	for _, obj := range cons.Objects {
		if obj.Kind == flagspec.KindFlagSets {
			return flagspec.ChecksumOf(obj.Bytes), int64(len(obj.Bytes))
		}
	}

	require.FailNow(t, "no flagSets object in generation")

	return flagspec.Checksum{}, 0
}

func TestConsumer_KeylessFlagSetChecksums(t *testing.T) {
	t.Parallel()

	const (
		setPath  = dirSets + "app.yaml"
		flagPath = "flags/a.yaml"
		flagTwo  = "flags/b.yaml"
	)

	keyOne := testsecret.Decode("a2V5LXJvdGF0aW9uLW9uZQ==")
	keyTwo := testsecret.Decode("a2V5LXJvdGF0aW9uLXR3bw==")

	store := newChainStore(nil)
	store.putAt(setPath, "apiKeys: ["+keyOne+"]\nflags:\n  - {key: "+flagPath+"}\n", at(1))
	store.putAt(flagPath, flagFile(1), at(1))

	var lastGen *flagdata.Generation

	chain := newChainWithOnGeneration(t, store, func(gen *flagdata.Generation) { lastGen = gen })

	require.NoError(t, chain.pass(t))
	require.NotNil(t, lastGen)

	firstStatus := chain.cons.Status()
	firstSetObj := flagSetObject(t, &firstStatus)
	rawFirstSum, rawFirstSize := rawFlagSetDigest(t, lastGen)

	assert.Equal(t, uint64(1), firstStatus.Generation)
	assert.NotEmpty(t, firstSetObj.Checksum.Value)
	assert.NotEqual(t, rawFirstSum, firstSetObj.Checksum)
	assert.NotEqual(t, rawFirstSize, firstSetObj.Size)

	// Rotate API keys only: generation bumps and persisted ETag changes, but served checksums stay identical.
	firstETag := lastGen.ETag

	store.putAt(setPath, "apiKeys: ["+keyTwo+"]\nflags:\n  - {key: "+flagPath+"}\n", at(2))
	chain.clk.Advance(time.Minute)
	require.NoError(t, chain.pass(t))

	rotatedStatus := chain.cons.Status()
	rotatedSetObj := flagSetObject(t, &rotatedStatus)
	rawRotatedSum, rawRotatedSize := rawFlagSetDigest(t, lastGen)

	assert.Equal(t, uint64(2), rotatedStatus.Generation)
	assert.NotEqual(t, firstETag, lastGen.ETag)
	assert.Equal(t, firstStatus.ContentChecksum, rotatedStatus.ContentChecksum)
	assert.Equal(t, firstSetObj.Checksum, rotatedSetObj.Checksum)
	assert.Equal(t, firstSetObj.Size, rotatedSetObj.Size)
	assert.NotEqual(t, rawRotatedSum, rotatedSetObj.Checksum)
	assert.NotEqual(t, rawRotatedSize, rotatedSetObj.Size)

	// Seed exposes the same keyless ContentChecksum while preserving raw ETag so key rotation bumps generation.
	var seededGen *flagdata.Generation

	seededStore := newChainStore(nil)
	seededStore.putAt(setPath, "apiKeys: ["+keyTwo+"]\nflags:\n  - {key: "+flagPath+"}\n", at(2))
	seededStore.putAt(flagPath, flagFile(1), at(2))

	seededChain := newChainWithOnGeneration(t, seededStore, func(gen *flagdata.Generation) { seededGen = gen })
	seededChain.cons.Seed(restoredOf(lastGen))

	assert.Equal(t, rotatedStatus.ContentChecksum, seededChain.cons.Status().ContentChecksum)
	assert.Equal(t, uint64(2), seededChain.cons.Status().Generation)

	seededStore.putAt(setPath, "apiKeys: ["+keyOne+"]\nflags:\n  - {key: "+flagPath+"}\n", at(3))
	seededChain.clk.Advance(time.Minute)
	require.NoError(t, seededChain.pass(t))

	require.NotNil(t, seededGen)
	assert.Equal(t, uint64(3), seededChain.cons.Status().Generation)
	assert.Equal(t, rotatedStatus.ContentChecksum, seededChain.cons.Status().ContentChecksum)

	// Changing a flag updates ContentChecksum.
	store.putAt(flagPath, flagFile(2), at(4))
	chain.clk.Advance(time.Minute)
	require.NoError(t, chain.pass(t))

	flagChangedStatus := chain.cons.Status()
	assert.Equal(t, uint64(3), flagChangedStatus.Generation)
	assert.NotEqual(t, rotatedStatus.ContentChecksum, flagChangedStatus.ContentChecksum)

	// Changing Sources updates both ContentChecksum and flagSets checksum.
	store.putAt(flagTwo, flagFile(3), at(5))
	store.putAt(setPath, "apiKeys: ["+keyTwo+"]\nflags:\n  - {key: "+flagPath+"}\n  - {key: "+flagTwo+"}\n", at(5))
	chain.clk.Advance(time.Minute)
	require.NoError(t, chain.pass(t))

	sourceChangedStatus := chain.cons.Status()
	sourceChangedObj := flagSetObject(t, &sourceChangedStatus)
	assert.Equal(t, uint64(4), sourceChangedStatus.Generation)
	assert.NotEqual(t, flagChangedStatus.ContentChecksum, sourceChangedStatus.ContentChecksum)
	assert.NotEqual(t, rotatedSetObj.Checksum, sourceChangedObj.Checksum)
}

func TestConsumer_MaxTotalBytesErrorRedactsAPIKeySize(t *testing.T) {
	t.Parallel()

	const (
		setPath      = dirSets + "app.yaml"
		flagPath     = "flags/a.yaml"
		shortSetID   = "set-entry-a"
		longSetIDLen = 80
	)

	longSetID := strings.Repeat("b", longSetIDLen)

	measureTotals := func(t *testing.T, entry string) (int64, int64) {
		t.Helper()

		store := newChainStore(nil)
		store.putAt(setPath, "apiKeys: ["+entry+"]\nflags:\n  - {key: "+flagPath+"}\n", at(1))
		store.putAt(flagPath, flagFile(1), at(1))

		var built *flagdata.Generation

		chain := newChainWithOnGeneration(t, store, func(gen *flagdata.Generation) { built = gen })
		require.NoError(t, chain.pass(t))
		require.NotNil(t, built)

		status := chain.cons.Status()
		pubSeen := map[string]int64{}

		for i := range status.Objects {
			pubSeen[status.Objects[i].Checksum.Value] = status.Objects[i].Size
		}

		var publicTotal int64
		for _, size := range pubSeen {
			publicTotal += size
		}

		rawSeen := map[string]int64{}
		for _, obj := range built.Objects {
			rawSeen[flagspec.ChecksumOf(obj.Bytes).Value] = int64(len(obj.Bytes))
		}

		var rawTotal int64
		for _, size := range rawSeen {
			rawTotal += size
		}

		return publicTotal, rawTotal
	}

	publicTotal, rawTotal := measureTotals(t, shortSetID)
	require.Less(t, publicTotal, rawTotal)

	rawOnlyLimit := publicTotal + 1

	runWithLimit := func(t *testing.T, entry string, limit int64) string {
		t.Helper()

		store := newChainStore(nil)
		store.putAt(setPath, "apiKeys: ["+entry+"]\nflags:\n  - {key: "+flagPath+"}\n", at(1))
		store.putAt(flagPath, flagFile(1), at(1))

		chain := newChain(t, store, nil)
		chain.cons = flagdata.New(&flagdata.Config{
			Applier:       chain.rec,
			Now:           chain.clk.Now,
			Logger:        slog.New(slog.NewJSONHandler(chain.logs, nil)),
			MaxTotalBytes: limit,
		})

		require.NoError(t, chain.pass(t))

		return chain.cons.Status().LastError
	}

	tests := []struct {
		name     string
		wantErr  string
		limit    int64
		wantSame bool
	}{
		{
			name:  "public total over limit reports keyless byte count for both key lengths",
			limit: 1,
			wantErr: "flagdata: the generation cannot be built: the distinct objects total " +
				strconv.FormatInt(publicTotal, 10) + " bytes, the limit is 1",
			wantSame: true,
		},
		{
			name:  "raw-only overflow returns generic limit error without raw byte count",
			limit: rawOnlyLimit,
			wantErr: "flagdata: the generation cannot be built: the distinct objects exceed the " +
				strconv.FormatInt(rawOnlyLimit, 10) + " byte limit",
			wantSame: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			shortErr := runWithLimit(t, shortSetID, tt.limit)
			longErr := runWithLimit(t, longSetID, tt.limit)

			assert.Equal(t, tt.wantErr, shortErr)
			assert.Equal(t, tt.wantErr, longErr)

			if tt.wantSame {
				assert.Equal(t, shortErr, longErr)
			}
		})
	}
}

func TestConsumer_Seed_RestoredEdgeCases(t *testing.T) {
	t.Parallel()

	const (
		setObjName = "s-app"
		setObjKey  = "flagsets/app.yaml"
		setAppName = "app"
		missingSrc = "f-missing"
	)

	sampleKey := testsecret.Decode("a2V5LXJvdGF0aW9uLW9uZQ==")
	altKey := testsecret.Decode("a2V5LXJvdGF0aW9uLXR3bw==")

	buildManifest := func(t *testing.T, body []byte, includeBody bool) *flagdata.Restored {
		t.Helper()

		obj := flagspec.Object{
			Name:       setObjName,
			Kind:       flagspec.KindFlagSets,
			Connection: connSrc,
			Key:        setObjKey,
			Format:     flagspec.FormatYAML,
			Checksum:   flagspec.ChecksumOf(body),
			Size:       int64(len(body)),
		}
		doc := flagspec.Document{
			APIVersion: flagspec.APIVersion,
			Kind:       flagspec.DocumentKindManifest,
			Channel:    flagdata.Channel,
			Generation: 1,
			Objects:    []flagspec.Object{obj},
		}

		encoded, err := flagspec.Marshal(&doc)
		require.NoError(t, err)

		var bodies [][]byte
		if includeBody {
			bodies = [][]byte{body}
		}

		return &flagdata.Restored{ETag: "etag-1", Document: encoded, Objects: bodies}
	}

	keylessManifestSum := func(t *testing.T, apiKey string) (string, string) {
		t.Helper()

		setDoc := &flagspec.FlagSetFile{
			FlagSets: []flagspec.FlagSet{{Name: setAppName, Sources: []string{missingSrc}, APIKeys: []string{apiKey}}},
		}
		rawBytes, err := flagspec.MarshalFlagSet(setDoc)
		require.NoError(t, err)

		redacted := &flagspec.FlagSetFile{
			FlagSets: []flagspec.FlagSet{{Name: setAppName, Sources: []string{missingSrc}}},
		}
		redactedBytes, err := flagspec.MarshalFlagSet(redacted)
		require.NoError(t, err)

		pubManifest := flagspec.Document{
			APIVersion: flagspec.APIVersion,
			Kind:       flagspec.DocumentKindManifest,
			Channel:    flagdata.Channel,
			Generation: 1,
			Objects: []flagspec.Object{{
				Name:       setObjName,
				Kind:       flagspec.KindFlagSets,
				Connection: connSrc,
				Key:        setObjKey,
				Format:     flagspec.FormatYAML,
				Checksum:   flagspec.ChecksumOf(redactedBytes),
				Size:       int64(len(redactedBytes)),
			}},
		}
		rawManifest := pubManifest
		rawManifest.Objects = []flagspec.Object{{
			Name:       setObjName,
			Kind:       flagspec.KindFlagSets,
			Connection: connSrc,
			Key:        setObjKey,
			Format:     flagspec.FormatYAML,
			Checksum:   flagspec.ChecksumOf(rawBytes),
			Size:       int64(len(rawBytes)),
		}}

		pubCanon, err := flagspec.Marshal(&pubManifest)
		require.NoError(t, err)

		rawCanon, err := flagspec.Marshal(&rawManifest)
		require.NoError(t, err)

		pubHash := sha256.Sum256(pubCanon)
		rawHash := sha256.Sum256(rawCanon)

		return hex.EncodeToString(pubHash[:]), hex.EncodeToString(rawHash[:])
	}

	makeSetBody := func(t *testing.T, apiKey string) []byte {
		t.Helper()

		raw, err := flagspec.MarshalFlagSet(&flagspec.FlagSetFile{
			FlagSets: []flagspec.FlagSet{{Name: setAppName, Sources: []string{missingSrc}, APIKeys: []string{apiKey}}},
		})
		require.NoError(t, err)

		return raw
	}

	wantPubSum, rawSum := keylessManifestSum(t, sampleKey)
	wantAltPubSum, _ := keylessManifestSum(t, altKey)
	require.Equal(t, wantPubSum, wantAltPubSum)
	require.NotEqual(t, wantPubSum, rawSum)

	tests := []struct {
		name        string
		wantSum     string
		body        []byte
		wantGen     uint64
		includeBody bool
	}{
		{
			name:        "flagSets without rebuilt variant falls back to keyless digest",
			body:        makeSetBody(t, sampleKey),
			includeBody: true,
			wantGen:     1,
			wantSum:     wantPubSum,
		},
		{
			name:        "flagSets with alternate key yields identical keyless digest",
			body:        makeSetBody(t, altKey),
			includeBody: true,
			wantGen:     1,
			wantSum:     wantPubSum,
		},
		{
			name:        "corrupt flagSets YAML resets restored state",
			body:        []byte(":\t[bad"),
			includeBody: true,
			wantGen:     0,
			wantSum:     "",
		},
		{
			name:        "manifest object missing from restored bodies resets state",
			body:        makeSetBody(t, sampleKey),
			includeBody: false,
			wantGen:     0,
			wantSum:     "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			chain := newChain(t, newChainStore(nil), nil)
			chain.cons.Seed(buildManifest(t, tt.body, tt.includeBody))

			status := chain.cons.Status()
			assert.Equal(t, tt.wantGen, status.Generation)
			assert.Equal(t, tt.wantSum, status.ContentChecksum)
		})
	}
}
