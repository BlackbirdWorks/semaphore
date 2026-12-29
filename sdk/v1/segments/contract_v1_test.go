package segments_test

import (
	"context"
	"embed"
	"encoding/hex"
	"encoding/json/v2"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/usagekit/layout"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
)

const (
	contractV1Msg = "segment data contract v1 violation: " +
		"changing an existing v1 row requires a new format (v2); adding new rows is free"
	wantUnsupportedFormat = "unsupportedFormat"
	contractTable         = "flags"
	contractEpochHexLen   = 32

	minIDRows     = 19
	minKeyRows    = 5
	minMetaRows   = 19
	minUsageRows  = 4
	minWriterRows = 6
)

var (
	//go:embed testdata/contract/v1/*.jsonl
	contractV1FS embed.FS

	clauseSectionRE = regexp.MustCompile(`\b(SET|ADD|REMOVE)\b`)
	ifNotExistsRE   = regexp.MustCompile(`^if_not_exists\(([^,]+),\s*([^)]+)\)$`)
)

type gotMetaOutcome struct {
	updatedAt         time.Time
	err               error
	badMetaErr        error
	formatLabel       string
	segLayout         string
	mode              string
	normalize         string
	writer            string
	version           int64
	members           int64
	format            int
	maxIDBytes        int
	found             bool
	hasFound          bool
	pending           bool
	hasMembers        bool
	hasMaxIDBytes     bool
	formatUnsupported bool
}

type recordingDedicated struct {
	valkey.DedicatedClient

	rec *recordingValkeyClient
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
	WantFound           bool              `json:"wantFound"`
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

type contractDynamoAttr struct {
	Type  string `json:"type"`
	Value string `json:"value"`
}

type contractWriterRow struct {
	WantHash          map[string]string             `json:"wantHash"`
	WantDynamoAttrs   map[string]contractDynamoAttr `json:"wantDynamoAttrs"`
	WantDynamoDynamic map[string]string             `json:"wantDynamoDynamic"`
	Name              string                        `json:"name"`
	Store             string                        `json:"store"`
	Op                string                        `json:"op"`
	Segment           string                        `json:"segment"`
	Layout            string                        `json:"layout"`
	Mode              string                        `json:"mode"`
	VersionKey        string                        `json:"versionKey"`
	Normalize         string                        `json:"normalize"`
	WantMetaKey       string                        `json:"wantMetaKey"`
	Members           []string                      `json:"members"`
	WantDynamicFields []string                      `json:"wantDynamicFields"`
	MaxIDBytes        int                           `json:"maxIdBytes"`
}

type recordingValkeyClient struct {
	client    valkey.Client
	hmgetKey  string
	cmds      []string
	hmgetArgs []string
	mu        sync.Mutex
}

type contractDynamoAPI struct {
	items map[string]map[string]types.AttributeValue
	mu    sync.Mutex
}

func (r *recordingValkeyClient) B() valkey.Builder { return r.client.B() }

func (r *recordingValkeyClient) Mode() valkey.ClientMode { return r.client.Mode() }

// Dedicate records the commands of the dedicated connection with those of the client.
//
//nolint:ireturn // implements valkeysegment.Client
func (r *recordingValkeyClient) Dedicate() (valkey.DedicatedClient, func()) {
	conn, release := r.client.Dedicate()

	return &recordingDedicated{DedicatedClient: conn, rec: r}, release
}

func (r *recordingValkeyClient) Nodes() map[string]valkey.Client { return r.client.Nodes() }

func (r *recordingValkeyClient) DoMulti(ctx context.Context, multi ...valkey.Completed) []valkey.ValkeyResult {
	r.record(multi)

	return r.client.DoMulti(ctx, multi...)
}

func (r *recordingValkeyClient) record(multi []valkey.Completed) {
	r.mu.Lock()

	for _, cmd := range multi {
		parts := cmd.Commands()
		if len(parts) == 0 {
			continue
		}

		name := strings.ToUpper(parts[0])
		if !slices.Contains(r.cmds, name) {
			r.cmds = append(r.cmds, name)
		}

		if name == redisproto.CommandHMGet && len(parts) >= 2 {
			r.hmgetKey = parts[1]
			r.hmgetArgs = slices.Clone(parts[2:])
		}
	}

	r.mu.Unlock()
}

func (d *recordingDedicated) DoMulti(ctx context.Context, multi ...valkey.Completed) []valkey.ValkeyResult {
	d.rec.record(multi)

	return d.DedicatedClient.DoMulti(ctx, multi...)
}

func (r *recordingValkeyClient) snapshot() ([]string, string, []string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	return slices.Clone(r.cmds), r.hmgetKey, slices.Clone(r.hmgetArgs)
}

func newContractDynamoAPI() *contractDynamoAPI {
	return &contractDynamoAPI{items: map[string]map[string]types.AttributeValue{}}
}

func dynamoMapKey(key map[string]types.AttributeValue) string {
	var pkVal, skVal string
	if pkAttr, ok := key[dynamoproto.AttrPK].(*types.AttributeValueMemberS); ok {
		pkVal = pkAttr.Value
	}

	if skAttr, ok := key[dynamoproto.AttrSK].(*types.AttributeValueMemberS); ok {
		skVal = skAttr.Value
	}

	return pkVal + "\x00" + skVal
}

func (d *contractDynamoAPI) GetItem(
	_ context.Context, input *dynamodb.GetItemInput, _ ...func(*dynamodb.Options),
) (*dynamodb.GetItemOutput, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	return &dynamodb.GetItemOutput{Item: maps.Clone(d.items[dynamoMapKey(input.Key)])}, nil
}

func (*contractDynamoAPI) BatchGetItem(
	context.Context, *dynamodb.BatchGetItemInput, ...func(*dynamodb.Options),
) (*dynamodb.BatchGetItemOutput, error) {
	return &dynamodb.BatchGetItemOutput{}, nil
}

func (*contractDynamoAPI) Query(
	context.Context, *dynamodb.QueryInput, ...func(*dynamodb.Options),
) (*dynamodb.QueryOutput, error) {
	return &dynamodb.QueryOutput{}, nil
}

func (*contractDynamoAPI) BatchWriteItem(
	context.Context, *dynamodb.BatchWriteItemInput, ...func(*dynamodb.Options),
) (*dynamodb.BatchWriteItemOutput, error) {
	return &dynamodb.BatchWriteItemOutput{}, nil
}

func (d *contractDynamoAPI) DeleteItem(
	_ context.Context, input *dynamodb.DeleteItemInput, _ ...func(*dynamodb.Options),
) (*dynamodb.DeleteItemOutput, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	delete(d.items, dynamoMapKey(input.Key))

	return &dynamodb.DeleteItemOutput{}, nil
}

func (d *contractDynamoAPI) UpdateItem(
	_ context.Context, input *dynamodb.UpdateItemInput, _ ...func(*dynamodb.Options),
) (*dynamodb.UpdateItemOutput, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	item := d.applyUpdateLocked(
		input.Key, aws.ToString(input.UpdateExpression),
		input.ExpressionAttributeNames, input.ExpressionAttributeValues,
	)

	return &dynamodb.UpdateItemOutput{Attributes: maps.Clone(item)}, nil
}

func (d *contractDynamoAPI) TransactWriteItems(
	_ context.Context, input *dynamodb.TransactWriteItemsInput, _ ...func(*dynamodb.Options),
) (*dynamodb.TransactWriteItemsOutput, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	for _, action := range input.TransactItems {
		switch {
		case action.Update != nil:
			upd := action.Update
			d.applyUpdateLocked(
				upd.Key, aws.ToString(upd.UpdateExpression),
				upd.ExpressionAttributeNames, upd.ExpressionAttributeValues,
			)
		case action.Put != nil:
			d.items[dynamoMapKey(action.Put.Item)] = maps.Clone(action.Put.Item)
		case action.Delete != nil:
			delete(d.items, dynamoMapKey(action.Delete.Key))
		}
	}

	return &dynamodb.TransactWriteItemsOutput{}, nil
}

func (d *contractDynamoAPI) applyUpdateLocked(
	key map[string]types.AttributeValue,
	expr string,
	names map[string]string,
	values map[string]types.AttributeValue,
) map[string]types.AttributeValue {
	mapKey := dynamoMapKey(key)

	item := d.items[mapKey]
	if item == nil {
		item = maps.Clone(key)
		d.items[mapKey] = item
	}

	matches := clauseSectionRE.FindAllStringSubmatchIndex(expr, -1)
	for i, match := range matches {
		kind := expr[match[2]:match[3]]
		end := len(expr)

		if i+1 < len(matches) {
			end = matches[i+1][0]
		}

		body := strings.TrimSpace(expr[match[1]:end])
		applyUpdateSection(item, kind, body, names, values)
	}

	return item
}

func applyUpdateSection(
	item map[string]types.AttributeValue,
	kind, body string,
	names map[string]string,
	values map[string]types.AttributeValue,
) {
	switch kind {
	case "SET":
		applySetSection(item, body, names, values)
	case "ADD":
		applyAddSection(item, body, names, values)
	case "REMOVE":
		for raw := range strings.SplitSeq(body, ",") {
			delete(item, resolveName(names, strings.TrimSpace(raw)))
		}
	}
}

func applySetSection(
	item map[string]types.AttributeValue,
	body string,
	names map[string]string,
	values map[string]types.AttributeValue,
) {
	for _, assign := range splitTopLevelComma(body) {
		lhs, rhs, ok := strings.Cut(assign, "=")
		if !ok {
			continue
		}

		attr := resolveName(names, strings.TrimSpace(lhs))
		rhs = strings.TrimSpace(rhs)

		if sub := ifNotExistsRE.FindStringSubmatch(rhs); len(sub) == 3 {
			if _, exists := item[resolveName(names, strings.TrimSpace(sub[1]))]; !exists {
				item[attr] = values[strings.TrimSpace(sub[2])]
			}

			continue
		}

		item[attr] = values[rhs]
	}
}

func applyAddSection(
	item map[string]types.AttributeValue,
	body string,
	names map[string]string,
	values map[string]types.AttributeValue,
) {
	for _, clause := range splitTopLevelComma(body) {
		parts := strings.Fields(clause)
		if len(parts) != 2 {
			continue
		}

		attr := resolveName(names, parts[0])
		val := values[parts[1]]

		if delta, ok := val.(*types.AttributeValueMemberN); ok {
			addNumberAttr(item, attr, delta.Value)
		}
	}
}

func addNumberAttr(item map[string]types.AttributeValue, attr, deltaRaw string) {
	var cur int64

	if existing, ok := item[attr].(*types.AttributeValueMemberN); ok {
		parsed, err := strconv.ParseInt(existing.Value, 10, 64)
		if err == nil {
			cur = parsed
		}
	}

	delta, err := strconv.ParseInt(deltaRaw, 10, 64)
	if err != nil {
		return
	}

	item[attr] = &types.AttributeValueMemberN{Value: strconv.FormatInt(cur+delta, 10)}
}

func splitTopLevelComma(text string) []string {
	var out []string

	depth := 0
	start := 0

	for i := range len(text) {
		switch text[i] {
		case '(':
			depth++
		case ')':
			depth--
		case ',':
			if depth == 0 {
				out = append(out, strings.TrimSpace(text[start:i]))
				start = i + 1
			}
		}
	}

	if tail := strings.TrimSpace(text[start:]); tail != "" {
		out = append(out, tail)
	}

	return out
}

func resolveName(names map[string]string, token string) string {
	if resolved, ok := names[token]; ok {
		return resolved
	}

	return token
}

func loadContractJSONL[T any](t *testing.T, filename string, minRows int) []T {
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

	require.GreaterOrEqual(t, len(rows), minRows, "%s: %s row count dropped", contractV1Msg, filename)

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

	rows := loadContractJSONL[contractIDRow](t, "ids.jsonl", minIDRows)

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

	rows := loadContractJSONL[contractKeyRow](t, "keys.jsonl", minKeyRows)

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

	srv := admintest.StartStub(t, false)
	client, err := valkey.NewClient(valkey.ClientOption{
		InitAddress: []string{srv.Addr()}, ForceSingleClient: true, DisableCache: true,
	})
	require.NoError(t, err, contractV1Msg)
	t.Cleanup(client.Close)

	recorder := &recordingValkeyClient{client: client}
	prov, err := valkeysegment.New(recorder, &valkeysegment.Options{
		KeyPrefix: row.Prefix,
		Timeout:   time.Second,
		Atomic:    new(false),
		Segments: map[string]valkeysegment.SegmentOptions{
			row.Segment: {
				Key: memberKey, Layout: valkeysegment.Layout(row.Layout),
				VersionKey: row.VersionKey, Snapshot: row.Mode == string(segment.ModeSnapshot),
			},
		},
	})
	require.NoError(t, err, contractV1Msg)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		assert.NoError(t, prov.Shutdown(ctx))
	})

	if row.Layout == string(segment.LayoutSet) {
		_, err = srv.Seed(t.Context(), memberKey, []string{row.ID}, 0)
		require.NoError(t, err, contractV1Msg)
	}

	ctx := instantCtx(t)
	require.NoError(t, prov.Contains(ctx, []segment.Lookup{{Segment: row.Segment, ID: row.ID}}), contractV1Msg)

	if row.Mode == string(segment.ModeSnapshot) {
		_, err = prov.Size(ctx, row.Segment)
		require.NoError(t, err, contractV1Msg)

		for _, memErr := range prov.Members(ctx, row.Segment) {
			require.NoError(t, memErr, contractV1Msg)
		}
	}

	require.NoError(t, prov.RefreshMeta(ctx), contractV1Msg)

	gotCmds, hmgetKey, hmgetArgs := recorder.snapshot()
	assert.Equal(t, row.WantCommands, gotCmds, contractV1Msg)
	assert.Equal(t, row.WantMetaKey, hmgetKey, contractV1Msg)
	assert.Equal(t, row.WantMetaFields, hmgetArgs, contractV1Msg)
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

	rows := loadContractJSONL[contractMetaRow](t, "meta.jsonl", minMetaRows)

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
		badMetaErr: redisproto.ErrBadMeta, found: found, hasFound: true, err: err, pending: reply.Pending,
		format: reply.Meta.Format, formatLabel: reply.Meta.FormatLabel(),
		formatUnsupported: reply.Meta.FormatUnsupported,
		version:           reply.Meta.Version, updatedAt: reply.Meta.UpdatedAt,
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

		assertMetaOutcome(t, row, &gotMetaOutcome{
			badMetaErr: redisproto.ErrBadMeta, err: decErr, pending: pending,
			format: decoded.Format, formatLabel: decoded.FormatLabel(),
			formatUnsupported: decoded.FormatUnsupported,
			version:           decoded.Version, updatedAt: decoded.UpdatedAt,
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

	assertMetaOutcome(t, row, &gotMetaOutcome{
		badMetaErr: dynamoproto.ErrBadMeta, err: err, pending: meta.Pending != "",
		format: meta.Format, formatLabel: meta.FormatLabel(),
		formatUnsupported: meta.FormatUnsupported,
		version:           meta.Version, updatedAt: meta.UpdatedAt,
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

	if got.hasFound {
		assert.Equal(t, row.WantFound, got.found, contractV1Msg)
	}

	switch row.Want {
	case "absent":
		require.NoError(t, got.err, contractV1Msg)
		assert.False(t, got.formatUnsupported, contractV1Msg)
	case "pendingOnly":
		require.NoError(t, got.err, contractV1Msg)
		assert.True(t, got.pending, contractV1Msg)
		assert.False(t, got.formatUnsupported, contractV1Msg)
	case "badMeta":
		require.ErrorIs(t, got.err, got.badMetaErr, contractV1Msg)
	case wantUnsupportedFormat:
		require.ErrorIs(t, got.err, segment.ErrUnsupportedFormat, contractV1Msg)
		assert.True(t, got.formatUnsupported, contractV1Msg)
		assert.Equal(t, row.WantFormat, got.format, contractV1Msg)
		assert.Equal(t, row.WantFormatLabel, got.formatLabel, contractV1Msg)
		assert.Equal(t, row.WantPending, got.pending, contractV1Msg)
	case "ok":
		require.NoError(t, got.err, contractV1Msg)
		assert.False(t, got.formatUnsupported, contractV1Msg)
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

func TestContractV1_Writer(t *testing.T) {
	t.Parallel()

	rows := loadContractJSONL[contractWriterRow](t, "writer.jsonl", minWriterRows)

	for _, row := range rows {
		t.Run(row.Name, func(t *testing.T) {
			t.Parallel()

			switch row.Store {
			case "valkey":
				replayValkeyWriterRow(t, &row)
			case "dynamodb":
				replayDynamoWriterRow(t, &row)
			default:
				require.FailNowf(t, "unknown store", "%s: unknown store %q", contractV1Msg, row.Store)
			}
		})
	}
}

func runWriterContractOp(t *testing.T, backend segments.Store, row *contractWriterRow) {
	t.Helper()

	def := segments.Definition{
		Name: row.Segment, Layout: segments.Layout(row.Layout),
		Mode: segments.Mode(row.Mode), VersionKey: row.VersionKey,
	}

	var opts []segments.Option
	if row.Normalize != "" {
		opts = append(opts, segments.WithNormalize(segments.Normalization(row.Normalize)))
	}

	if row.MaxIDBytes > 0 {
		opts = append(opts, segments.WithMaxIDBytes(row.MaxIDBytes))
	}

	ctx := instantCtx(t)

	switch row.Op {
	case "set":
		writer, err := segments.New(backend, []segments.Definition{def}, opts...)
		require.NoError(t, err, contractV1Msg)

		_, err = writer.Set(ctx, row.Segment, row.Members)
		require.NoError(t, err, contractV1Msg)
	case "setAndBump":
		writer, err := segments.New(backend, []segments.Definition{def}, opts...)
		require.NoError(t, err, contractV1Msg)

		_, err = writer.Set(ctx, row.Segment, row.Members)
		require.NoError(t, err, contractV1Msg)

		defaults, err := segments.New(backend, []segments.Definition{def})
		require.NoError(t, err, contractV1Msg)

		_, err = defaults.Bump(ctx, row.Segment)
		require.NoError(t, err, contractV1Msg)
	case opBump:
		writer, err := segments.New(backend, []segments.Definition{def}, opts...)
		require.NoError(t, err, contractV1Msg)

		_, err = writer.Bump(ctx, row.Segment)
		require.NoError(t, err, contractV1Msg)
	default:
		require.FailNowf(t, "unknown op", "%s: unknown op %q", contractV1Msg, row.Op)
	}
}

func replayValkeyWriterRow(t *testing.T, row *contractWriterRow) {
	t.Helper()

	srv := admintest.StartStub(t, false)
	client, err := valkey.NewClient(valkey.ClientOption{
		InitAddress: []string{srv.Addr()}, ForceSingleClient: true, DisableCache: true,
	})
	require.NoError(t, err, contractV1Msg)
	t.Cleanup(client.Close)

	backend, err := valkeystore.New(client)
	require.NoError(t, err, contractV1Msg)

	runWriterContractOp(t, backend, row)

	got, err := client.Do(instantCtx(t), client.B().Hgetall().Key(row.WantMetaKey).Build()).AsStrMap()
	require.NoError(t, err, contractV1Msg)
	assert.Len(t, got, len(row.WantHash)+len(row.WantDynamicFields), contractV1Msg)

	for field, wantVal := range row.WantHash {
		assert.Equal(t, wantVal, got[field], "%s: field %s", contractV1Msg, field)
	}

	for _, field := range row.WantDynamicFields {
		val, ok := got[field]
		assert.True(t, ok, "%s: missing dynamic field %s", contractV1Msg, field)
		assert.Len(t, val, contractEpochHexLen, "%s: field %s length", contractV1Msg, field)
		_, decErr := hex.DecodeString(val)
		require.NoError(t, decErr, "%s: field %s not hex", contractV1Msg, field)
	}
}

func replayDynamoWriterRow(t *testing.T, row *contractWriterRow) {
	t.Helper()

	api := newContractDynamoAPI()
	backend, err := dynamodbstore.New(api, contractTable)
	require.NoError(t, err, contractV1Msg)

	runWriterContractOp(t, backend, row)

	api.mu.Lock()
	item := maps.Clone(api.items[dynamoproto.MetaPK(row.Segment)+"\x00"+dynamoproto.SKMeta])
	api.mu.Unlock()

	require.NotNil(t, item, contractV1Msg)
	assert.Len(t, item, len(row.WantDynamoAttrs)+len(row.WantDynamoDynamic), contractV1Msg)

	for name, wantAttr := range row.WantDynamoAttrs {
		gotType, gotVal := dynamoAttrTypeVal(item[name])
		assert.Equal(t, wantAttr.Type, gotType, "%s: attr %s type", contractV1Msg, name)
		assert.Equal(t, wantAttr.Value, gotVal, "%s: attr %s value", contractV1Msg, name)
	}

	for name, wantType := range row.WantDynamoDynamic {
		gotType, gotVal := dynamoAttrTypeVal(item[name])
		assert.Equal(t, wantType, gotType, "%s: dynamic attr %s type", contractV1Msg, name)
		assert.Len(t, gotVal, contractEpochHexLen, "%s: dynamic attr %s length", contractV1Msg, name)
		_, decErr := hex.DecodeString(gotVal)
		require.NoError(t, decErr, "%s: dynamic attr %s not hex", contractV1Msg, name)
	}
}

func dynamoAttrTypeVal(attr types.AttributeValue) (string, string) {
	switch typed := attr.(type) {
	case *types.AttributeValueMemberS:
		return "S", typed.Value
	case *types.AttributeValueMemberN:
		return "N", typed.Value
	default:
		return "", ""
	}
}

func TestContractV1_Usage(t *testing.T) {
	t.Parallel()

	rows := loadContractJSONL[contractUsageRow](t, "usage.jsonl", minUsageRows)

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
