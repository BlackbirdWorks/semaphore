package segments_test

import (
	"embed"
	"encoding/hex"
	"encoding/json/v2"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/usagekit/layout"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
)

const (
	contractV1Msg = "segment data contract v1 violation: " +
		"changing an existing v1 row requires a new format (v2); adding new rows is free"
	wantUnsupportedFormat = "unsupportedFormat"
)

//go:embed testdata/contract/v1/*.jsonl
var contractV1FS embed.FS

type gotMetaOutcome struct {
	updatedAt     time.Time
	err           error
	badMetaErr    error
	formatLabel   string
	segLayout     string
	mode          string
	normalize     string
	writer        string
	version       int64
	members       int64
	format        int
	maxIDBytes    int
	found         bool
	pending       bool
	hasMembers    bool
	hasMaxIDBytes bool
}

type contractIDRow struct {
	Name       string `json:"name"`
	Normalize  string `json:"normalize"`
	Raw        string `json:"raw"`
	RawHex     string `json:"rawHex"`
	Want       string `json:"want"`
	WantKey    string `json:"wantKey"`
	WantKeyHex string `json:"wantKeyHex"`
	MaxIDBytes int    `json:"maxIdBytes"`
}

type contractKeyRow struct {
	Name               string   `json:"name"`
	Prefix             string   `json:"prefix"`
	Segment            string   `json:"segment"`
	Key                string   `json:"key"`
	Layout             string   `json:"layout"`
	Mode               string   `json:"mode"`
	VersionKey         string   `json:"versionKey"`
	ID                 string   `json:"id"`
	WantMemberKey      string   `json:"wantMemberKey"`
	WantFullMemberKey  string   `json:"wantFullMemberKey"`
	WantMetaKey        string   `json:"wantMetaKey"`
	WantLockKey        string   `json:"wantLockKey"`
	WantLastKey        string   `json:"wantLastKey"`
	WantCommittedKey   string   `json:"wantCommittedKey"`
	WantSourceKey      string   `json:"wantSourceKey"`
	WantDynamoMetaPk   string   `json:"wantDynamoMetaPk"`
	WantDynamoMetaSk   string   `json:"wantDynamoMetaSk"`
	WantDynamoSetSk    string   `json:"wantDynamoSetSk"`
	WantDynamoMemberPk string   `json:"wantDynamoMemberPk"`
	WantDynamoMemberSk string   `json:"wantDynamoMemberSk"`
	WantCommands       []string `json:"wantCommands"`
	WantMetaFields     []string `json:"wantMetaFields"`
}

type contractMetaRow struct {
	Hash                map[string]string `json:"hash"`
	DynamoS             map[string]string `json:"dynamoS"`
	DynamoN             map[string]string `json:"dynamoN"`
	Name                string            `json:"name"`
	Store               string            `json:"store"`
	Want                string            `json:"want"`
	WantFormatLabel     string            `json:"wantFormatLabel"`
	WantUpdatedAt       string            `json:"wantUpdatedAt"`
	WantLayout          string            `json:"wantLayout"`
	WantMode            string            `json:"wantMode"`
	WantNormalize       string            `json:"wantNormalize"`
	WantWriter          string            `json:"wantWriter"`
	WantIgnored         []string          `json:"wantIgnored"`
	WantVersion         int64             `json:"wantVersion"`
	WantMembers         int64             `json:"wantMembers"`
	WantFormat          int               `json:"wantFormat"`
	WantMaxIDBytes      int               `json:"wantMaxIdBytes"`
	DynamoFormatBadType bool              `json:"dynamoFormatBadType"`
	WantHasMembers      bool              `json:"wantHasMembers"`
	WantHasMaxIDBytes   bool              `json:"wantHasMaxIdBytes"`
	WantPending         bool              `json:"wantPending"`
}

type contractUsageRow struct {
	Name              string `json:"name"`
	Prefix            string `json:"prefix"`
	FlagSet           string `json:"flagSet"`
	At                string `json:"at"`
	Instance          string `json:"instance"`
	WantHourKey       string `json:"wantHourKey"`
	WantHourStart     string `json:"wantHourStart"`
	WantHourEnd       string `json:"wantHourEnd"`
	WantDayKey        string `json:"wantDayKey"`
	WantDayStart      string `json:"wantDayStart"`
	WantDayEnd        string `json:"wantDayEnd"`
	WantLastKey       string `json:"wantLastKey"`
	WantMarkerKey     string `json:"wantMarkerKey"`
	WantRetentionKey  string `json:"wantRetentionKey"`
	WantInvalidPrefix bool   `json:"wantInvalidPrefix"`
}

func loadContractJSONL[T any](t *testing.T, filename string) []T {
	t.Helper()

	data, err := contractV1FS.ReadFile("testdata/contract/v1/" + filename)
	require.NoError(t, err, contractV1Msg)

	var rows []T

	for line := range strings.SplitSeq(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}

		var row T
		require.NoError(t, json.Unmarshal([]byte(line), &row, jsonkit.Strict()), "%s: %s", contractV1Msg, line)

		rows = append(rows, row)
	}

	require.NotEmpty(t, rows, contractV1Msg)

	return rows
}

func decodeContractBytes(t *testing.T, raw, rawHex string) string {
	t.Helper()

	if rawHex == "" {
		return raw
	}

	decoded, err := hex.DecodeString(rawHex)
	require.NoError(t, err, contractV1Msg)

	return string(decoded)
}

func TestContractV1_IDs(t *testing.T) {
	t.Parallel()

	rows := loadContractJSONL[contractIDRow](t, "ids.jsonl")

	for _, row := range rows {
		t.Run(row.Name, func(t *testing.T) {
			t.Parallel()

			norm := resolver.Normalization(row.Normalize)
			raw := decodeContractBytes(t, row.Raw, row.RawHex)
			wantKey := decodeContractBytes(t, row.WantKey, row.WantKeyHex)

			gotKey, gotOK, gotTooLong := resolver.KeyWithin(norm, raw, row.MaxIDBytes)
			normKey, normOK := resolver.NormalizeID(norm, raw)
			assert.Equal(t, gotOK, normOK, contractV1Msg)

			switch row.Want {
			case "ok":
				assert.True(t, gotOK, contractV1Msg)
				assert.False(t, gotTooLong, contractV1Msg)
				assert.Equal(t, wantKey, gotKey, contractV1Msg)
				assert.Equal(t, wantKey, normKey, contractV1Msg)
				assertWriterAcceptsID(t, &row, raw, wantKey)
			case "tooLong":
				assert.True(t, gotOK, contractV1Msg)
				assert.True(t, gotTooLong, contractV1Msg)
				assertWriterRejectsID(t, &row, raw, segments.Rejections{TooLong: 1})
			case "invalid":
				assert.False(t, gotOK, contractV1Msg)
				assert.False(t, gotTooLong, contractV1Msg)
				assertWriterRejectsID(t, &row, raw, segments.Rejections{Invalid: 1})
			case "empty":
				assert.True(t, gotOK, contractV1Msg)
				assert.False(t, gotTooLong, contractV1Msg)
				assert.Empty(t, gotKey, contractV1Msg)
				assertWriterRejectsID(t, &row, raw, segments.Rejections{Empty: 1})
			default:
				require.FailNowf(t, "unknown want", "%s: unknown want %q", contractV1Msg, row.Want)
			}
		})
	}
}

func assertWriterAcceptsID(t *testing.T, row *contractIDRow, raw, wantKey string) {
	t.Helper()

	if row.MaxIDBytes == 0 {
		return
	}

	mem := segmentstest.NewMemory()
	writer, err := segments.New(
		mem,
		[]segments.Definition{{Name: segPlain, Mode: segments.ModeLookup, Layout: segments.LayoutSet}},
		segments.WithNormalize(segments.Normalization(row.Normalize)),
		segments.WithMaxIDBytes(row.MaxIDBytes),
	)
	require.NoError(t, err, contractV1Msg)

	rep, err := writer.Set(instantCtx(t), segPlain, []string{raw})
	require.NoError(t, err, contractV1Msg)
	assert.Equal(t, int64(1), rep.Added, contractV1Msg)
	assert.Equal(t, []string{wantKey}, mem.Members(refOf(segPlain)), contractV1Msg)
}

func assertWriterRejectsID(t *testing.T, row *contractIDRow, raw string, want segments.Rejections) {
	t.Helper()

	if row.MaxIDBytes == 0 {
		return
	}

	mem := segmentstest.NewMemory()
	writer, err := segments.New(
		mem,
		[]segments.Definition{{Name: segPlain, Mode: segments.ModeLookup, Layout: segments.LayoutSet}},
		segments.WithNormalize(segments.Normalization(row.Normalize)),
		segments.WithMaxIDBytes(row.MaxIDBytes),
	)
	require.NoError(t, err, contractV1Msg)

	rep, err := writer.Set(instantCtx(t), segPlain, []string{raw}, segments.WithAllowEmpty())
	require.NoError(t, err, contractV1Msg)
	assert.Equal(t, want, rep.Rejected, contractV1Msg)
	assert.Empty(t, mem.Members(refOf(segPlain)), contractV1Msg)
}

func TestContractV1_Keys(t *testing.T) {
	t.Parallel()

	rows := loadContractJSONL[contractKeyRow](t, "keys.jsonl")

	for _, row := range rows {
		t.Run(row.Name, func(t *testing.T) {
			t.Parallel()

			memberKey := row.Key
			if memberKey == "" {
				memberKey = redisproto.DefaultKey(row.Prefix, row.Segment, row.Layout)
			}

			assert.Equal(t, row.WantMemberKey, memberKey, contractV1Msg)

			fullKey := memberKey
			if row.Layout == string(segment.LayoutKeys) {
				fullKey = memberKey + row.ID
			}

			assert.Equal(t, row.WantFullMemberKey, fullKey, contractV1Msg)
			assert.Equal(t, row.WantMetaKey, redisproto.MetaKey(row.Prefix, row.Segment), contractV1Msg)

			runKeys, err := segmentadmin.ImportKeys(memberKey, "tok")
			require.NoError(t, err, contractV1Msg)
			assert.Equal(t, row.WantLockKey, runKeys.Lock, contractV1Msg)
			assert.Equal(t, row.WantLastKey, runKeys.Last, contractV1Msg)
			assert.Equal(t, row.WantCommittedKey, runKeys.Committed, contractV1Msg)
			assert.Equal(t, row.WantSourceKey, runKeys.Source, contractV1Msg)

			assert.Equal(t, row.WantMetaFields, redisproto.MetaReadFields(), contractV1Msg)
			assertContractCommands(t, &row, memberKey)
			assertContractDynamoKeys(t, &row)
			assertContractWriterKeys(t, &row)
		})
	}
}

func assertContractCommands(t *testing.T, row *contractKeyRow, memberKey string) {
	t.Helper()

	segs := map[string]redisproto.SegmentOptions{
		row.Segment: {
			Layout: segment.Layout(row.Layout), Key: memberKey,
			VersionKey: row.VersionKey, Snapshot: row.Mode == string(segment.ModeSnapshot),
		},
	}

	sets, keys := redisproto.ProbeKeys(segs)
	_, _, snaps := redisproto.PlanProbes(sets, keys, segs)

	var got []string

	if len(sets) > 0 {
		got = append(got, "SMISMEMBER")
	}

	if len(keys) > 0 {
		got = append(got, "EXISTS")
	}

	for _, snap := range snaps {
		if snap.Name == redisproto.CommandSScan {
			got = append(got, "SCARD", redisproto.CommandSScan)
		}
	}

	got = append(got, redisproto.CommandHMGet)
	assert.Equal(t, row.WantCommands, got, contractV1Msg)
}

func assertContractDynamoKeys(t *testing.T, row *contractKeyRow) {
	t.Helper()

	gotMetaSk, gotSetSk, gotMemberSk := dynamoproto.SKMeta, dynamoproto.SKSet, dynamoproto.SKMember

	assert.Equal(t, row.WantDynamoMetaPk, dynamoproto.MetaPK(row.Segment), contractV1Msg)
	assert.Equal(t, row.WantDynamoMetaSk, gotMetaSk, contractV1Msg)
	assert.Equal(t, row.WantDynamoSetSk, gotSetSk, contractV1Msg)
	assert.Equal(t, row.WantDynamoMemberSk, gotMemberSk, contractV1Msg)

	memberPK, err := dynamoproto.MemberPK(row.Segment, row.ID)
	require.NoError(t, err, contractV1Msg)
	assert.Equal(t, row.WantDynamoMemberPk, memberPK, contractV1Msg)

	id, ok := dynamoproto.IDOf(row.Segment, memberPK)
	assert.True(t, ok, contractV1Msg)
	assert.Equal(t, row.ID, id, contractV1Msg)
}

func assertContractWriterKeys(t *testing.T, row *contractKeyRow) {
	t.Helper()

	mem := segmentstest.NewMemory()
	writer, err := segments.New(
		mem,
		[]segments.Definition{{
			Name: row.Segment, Key: row.Key,
			Layout: segments.Layout(row.Layout), Mode: segments.Mode(row.Mode),
			VersionKey: row.VersionKey,
		}},
		segments.WithKeyPrefix(row.Prefix),
	)
	require.NoError(t, err, contractV1Msg)

	rep, err := writer.Set(instantCtx(t), row.Segment, []string{row.ID})
	require.NoError(t, err, contractV1Msg)
	assert.Equal(t, int64(1), rep.Added, contractV1Msg)

	gotMeta, found, err := mem.Meta(instantCtx(t), row.WantMetaKey)
	require.NoError(t, err, contractV1Msg)
	assert.True(t, found, contractV1Msg)
	assert.Equal(t, 1, gotMeta.Format, contractV1Msg)
	assert.Equal(t, "none", gotMeta.Normalize, contractV1Msg)
	assert.Equal(t, segments.DefaultMaxIDBytes, gotMeta.MaxIDBytes, contractV1Msg)
	assert.True(t, gotMeta.HasMaxIDBytes, contractV1Msg)
	assert.NotEmpty(t, gotMeta.Writer, contractV1Msg)
}

func TestContractV1_Meta(t *testing.T) {
	t.Parallel()

	rows := loadContractJSONL[contractMetaRow](t, "meta.jsonl")

	for _, row := range rows {
		t.Run(row.Name, func(t *testing.T) {
			t.Parallel()

			switch row.Store {
			case "valkey":
				replayValkeyMetaRow(t, &row)
			case "dynamodb":
				replayDynamoMetaRow(t, &row)
			default:
				require.FailNowf(t, "unknown store", "%s: unknown store %q", contractV1Msg, row.Store)
			}
		})
	}
}

func replayValkeyMetaRow(t *testing.T, row *contractMetaRow) {
	t.Helper()

	fields := redisproto.MetaReadFields()
	values := make([]string, len(fields))
	present := make([]bool, len(fields))

	for i, field := range fields {
		if val, ok := row.Hash[field]; ok {
			values[i], present[i] = val, true
		}
	}

	reply, found, err := redisproto.DecodeMetaReply(values, present)
	assertMetaOutcome(t, row, &gotMetaOutcome{
		badMetaErr: redisproto.ErrBadMeta, found: found, err: err, pending: reply.Pending,
		format: reply.Meta.Format, formatLabel: reply.Meta.FormatLabel(),
		version: reply.Meta.Version, updatedAt: reply.Meta.UpdatedAt,
		members: reply.Meta.Members, hasMembers: reply.Meta.HasMembers,
		segLayout: reply.Meta.Layout, mode: reply.Meta.Mode, normalize: reply.Meta.Normalize,
		maxIDBytes: reply.Meta.MaxIDBytes, hasMaxIDBytes: reply.Meta.HasMaxIDBytes, writer: reply.Meta.Writer,
	})

	if row.Want == "ok" || row.Want == "badMeta" || row.Want == wantUnsupportedFormat {
		pairs := make([]string, 0, 2*len(row.Hash))
		for key, val := range row.Hash {
			pairs = append(pairs, key, val)
		}

		decoded, decErr := redisproto.DecodeMeta(pairs)
		_, pending := row.Hash[redisproto.MetaFieldPending]
		decFound := decErr == nil || row.Want == wantUnsupportedFormat

		assertMetaOutcome(t, row, &gotMetaOutcome{
			badMetaErr: redisproto.ErrBadMeta, found: decFound, err: decErr, pending: pending,
			format: decoded.Format, formatLabel: decoded.FormatLabel(),
			version: decoded.Version, updatedAt: decoded.UpdatedAt,
			members: decoded.Members, hasMembers: decoded.HasMembers,
			segLayout: decoded.Layout, mode: decoded.Mode, normalize: decoded.Normalize,
			maxIDBytes: decoded.MaxIDBytes, hasMaxIDBytes: decoded.HasMaxIDBytes, writer: decoded.Writer,
		})
	}
}

func replayDynamoMetaRow(t *testing.T, row *contractMetaRow) {
	t.Helper()

	meta, err := dynamoproto.DecodeMeta(dynamoproto.Raw{
		S: row.DynamoS, N: row.DynamoN, FormatBadType: row.DynamoFormatBadType,
	})
	found := err == nil || row.Want == wantUnsupportedFormat

	assertMetaOutcome(t, row, &gotMetaOutcome{
		badMetaErr: dynamoproto.ErrBadMeta, found: found, err: err, pending: meta.Pending != "",
		format: meta.Format, formatLabel: meta.FormatLabel(),
		version: meta.Version, updatedAt: meta.UpdatedAt,
		members: meta.Members, hasMembers: meta.HasMembers,
		segLayout: meta.Layout, mode: meta.Mode, normalize: meta.Normalize,
		maxIDBytes: meta.MaxIDBytes, hasMaxIDBytes: meta.HasMaxIDBytes, writer: meta.Writer,
	})

	if len(row.WantIgnored) > 0 {
		assert.Equal(t, row.WantIgnored, meta.Ignored, contractV1Msg)
	}
}

func assertMetaOutcome(t *testing.T, row *contractMetaRow, got *gotMetaOutcome) {
	t.Helper()

	switch row.Want {
	case "absent":
		require.NoError(t, got.err, contractV1Msg)
		assert.False(t, got.found, contractV1Msg)
	case "pendingOnly":
		require.NoError(t, got.err, contractV1Msg)
		assert.True(t, got.found, contractV1Msg)
		assert.True(t, got.pending, contractV1Msg)
	case "badMeta":
		require.ErrorIs(t, got.err, got.badMetaErr, contractV1Msg)
	case wantUnsupportedFormat:
		require.ErrorIs(t, got.err, segment.ErrUnsupportedFormat, contractV1Msg)
		assert.True(t, got.found, contractV1Msg)
		assert.Equal(t, row.WantFormat, got.format, contractV1Msg)
		assert.Equal(t, row.WantFormatLabel, got.formatLabel, contractV1Msg)
		assert.Equal(t, row.WantPending, got.pending, contractV1Msg)
	case "ok":
		require.NoError(t, got.err, contractV1Msg)
		assert.True(t, got.found, contractV1Msg)
		assert.Equal(t, row.WantFormat, got.format, contractV1Msg)
		assert.Equal(t, row.WantFormatLabel, got.formatLabel, contractV1Msg)
		assert.Equal(t, row.WantVersion, got.version, contractV1Msg)
		assert.Equal(t, row.WantUpdatedAt, got.updatedAt.UTC().Format(time.RFC3339), contractV1Msg)
		assert.Equal(t, row.WantMembers, got.members, contractV1Msg)
		assert.Equal(t, row.WantHasMembers, got.hasMembers, contractV1Msg)
		assert.Equal(t, row.WantLayout, got.segLayout, contractV1Msg)
		assert.Equal(t, row.WantMode, got.mode, contractV1Msg)
		assert.Equal(t, row.WantPending, got.pending, contractV1Msg)
		assert.Equal(t, row.WantNormalize, got.normalize, contractV1Msg)
		assert.Equal(t, row.WantMaxIDBytes, got.maxIDBytes, contractV1Msg)
		assert.Equal(t, row.WantHasMaxIDBytes, got.hasMaxIDBytes, contractV1Msg)
		assert.Equal(t, row.WantWriter, got.writer, contractV1Msg)
	default:
		require.FailNowf(t, "unknown want", "%s: unknown want %q", contractV1Msg, row.Want)
	}
}

func TestContractV1_Usage(t *testing.T) {
	t.Parallel()

	rows := loadContractJSONL[contractUsageRow](t, "usage.jsonl")

	for _, row := range rows {
		t.Run(row.Name, func(t *testing.T) {
			t.Parallel()

			lay, err := layout.New(row.Prefix)
			if row.WantInvalidPrefix {
				require.ErrorIs(t, err, layout.ErrInvalidKeyPrefix, contractV1Msg)

				return
			}

			require.NoError(t, err, contractV1Msg)

			when, err := time.Parse(time.RFC3339, row.At)
			require.NoError(t, err, contractV1Msg)

			hour := lay.HourBucket(row.FlagSet, when)
			assert.Equal(t, row.WantHourKey, hour.Key, contractV1Msg)
			assert.Equal(t, row.WantHourStart, hour.Start.UTC().Format(time.RFC3339), contractV1Msg)
			assert.Equal(t, row.WantHourEnd, hour.End.UTC().Format(time.RFC3339), contractV1Msg)

			day := lay.DayBucket(row.FlagSet, when)
			assert.Equal(t, row.WantDayKey, day.Key, contractV1Msg)
			assert.Equal(t, row.WantDayStart, day.Start.UTC().Format(time.RFC3339), contractV1Msg)
			assert.Equal(t, row.WantDayEnd, day.End.UTC().Format(time.RFC3339), contractV1Msg)

			assert.Equal(t, row.WantLastKey, lay.LastKey(row.FlagSet), contractV1Msg)
			assert.Equal(t, row.WantMarkerKey, lay.MarkerKey(row.FlagSet, row.Instance), contractV1Msg)
			assert.Equal(t, row.WantRetentionKey, lay.RetentionKey(), contractV1Msg)
		})
	}
}
