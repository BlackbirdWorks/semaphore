package kinesisexporter_test

import (
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/kinesisexporter"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	testStream            = "test-stream"
	testStreamArn         = "arn:aws:kinesis:eu-west-1:123456789012:stream/test-stream"
	testStreamName        = "stream-name"
	testExplicitHashKey   = "123456789"
	maxAttempts           = 3
	internalFailure       = "InternalFailure"
	provisionedThroughput = "ProvisionedThroughputExceededException"
	keyID                 = "AKIDTEST"
	region                = "eu-west-1"
	megabyte              = 1024 * 1024
	envProfile            = "profile-that-does-not-exist"
	profileVar            = "AWS_PROFILE"
)

const (
	okEntry  = `{"SequenceNumber":"1"}`
	badEntry = `{"ErrorCode":"InternalFailure"}`
)

var credentialScope = regexp.MustCompile(`Credential=([^/]+)/[^/]+/([^/]+)/`)

// call is one PutRecords request the fake endpoint received.
type call struct {
	streamName   string
	streamARN    string
	partitionKey string
	hashKey      string
	keyID        string
	region       string
	// data is the data of each record.
	data []string
}

// fakeKinesis is a Kinesis endpoint: it answers each PutRecords request with respond(callIndex, call), a status and
// a JSON document, and keeps the requests.
type fakeKinesis struct {
	respond func(index int, got *call) (int, string)
	url     string
	calls   []call
	mu      sync.Mutex
}

// unencodableEvent is an event whose JSON encoding fails.
type unencodableEvent struct{ exporter.FeatureEvent }

type exportCase struct {
	name     string
	events   []exporter.ExportableEvent
	settings *kinesisexporter.Settings
	respond  func(int, *call) (int, string)
	// wantData is the data of the records of each call, as the indexes of the events.
	wantData [][]int
	// wantCounts is the number of records of each call, when only the sizes matter.
	wantCounts []int
	wantStream string
	wantArn    string
	// wantPartitionKey and wantHashKey are what every record carries, when the case sets them.
	wantPartitionKey string
	wantHashKey      string
	wantErr          []string
	// backoff is the pause between two attempts; the default is a millisecond.
	backoff time.Duration
	// cancelOnFirstAnswer cancels the context of the export when the endpoint has sent its first answer.
	cancelOnFirstAnswer bool
}

// environment is a row of TestExporter_Export_Environment: the environment before the call and the one before the
// second call. "{url}" stands for the address of the fake endpoint.
type environment struct {
	env        map[string]string
	thenEnv    map[string]string
	name       string
	wantErr    string
	wantKeyIDs []string
	noConfig   bool
}

// accepted is the answer of a Kinesis that stores every record of the request.
func accepted(count int) string {
	records := make([]string, count)
	for i := range records {
		records[i] = `{"SequenceNumber":"1","ShardId":"shard-0"}`
	}

	return fmt.Sprintf(`{"FailedRecordCount":0,"Records":[%s]}`, strings.Join(records, ","))
}

func newFakeKinesis(tb testing.TB, respond func(index int, got *call) (int, string)) *fakeKinesis {
	tb.Helper()

	fake := &fakeKinesis{respond: respond}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		assert.NoError(tb, err)

		var body map[string]any

		assert.NoError(tb, json.Unmarshal(raw, &body, jsonkit.Lenient()))

		got := call{}
		//nolint:errcheck // optional type assertion in test fake or helper
		got.streamName, _ = body["StreamName"].(string)
		//nolint:errcheck // optional type assertion in test fake or helper
		got.streamARN, _ = body["StreamARN"].(string)

		//nolint:errcheck // optional type assertion in test fake or helper
		records, _ := body["Records"].([]any)
		for _, rec := range records {
			//nolint:errcheck // optional type assertion in test fake or helper
			entry, _ := rec.(map[string]any)

			//nolint:errcheck // optional type assertion in test fake or helper
			encoded, _ := entry["Data"].(string)
			decoded, decodeErr := base64.StdEncoding.DecodeString(encoded)
			assert.NoError(tb, decodeErr)

			got.data = append(got.data, string(decoded))
			//nolint:errcheck // optional type assertion in test fake or helper
			got.partitionKey, _ = entry["PartitionKey"].(string)
			//nolint:errcheck // optional type assertion in test fake or helper
			got.hashKey, _ = entry["ExplicitHashKey"].(string)
		}

		if match := credentialScope.FindStringSubmatch(r.Header.Get("Authorization")); match != nil {
			got.keyID, got.region = match[1], match[2]
		}

		fake.mu.Lock()
		index := len(fake.calls)
		fake.calls = append(fake.calls, got)
		fake.mu.Unlock()

		status, answer := fake.respond(index, &got)

		w.Header().Set("Content-Type", "application/x-amz-json-1.1")
		w.WriteHeader(status)
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write([]byte(answer))
	}))
	tb.Cleanup(srv.Close)

	fake.url = srv.URL

	return fake
}

func (f *fakeKinesis) all() []call {
	f.mu.Lock()
	defer f.mu.Unlock()

	return append([]call(nil), f.calls...)
}

// dataOf is the data of the records of each call.
func (f *fakeKinesis) dataOf() [][]string {
	all := f.all()
	out := make([][]string, 0, len(all))

	for _, c := range all {
		out = append(out, c.data)
	}

	return out
}

func acceptAll(_ int, got *call) (int, string) { return http.StatusOK, accepted(len(got.data)) }

func connection(fake *fakeKinesis) *aws.Config {
	return &aws.Config{
		Region:       region,
		BaseEndpoint: aws.String(fake.url),
		Credentials:  credentials.NewStaticCredentialsProvider(keyID, "secret", ""),
		// the retries of the SDK would hide the retries of the exporter
		RetryMaxAttempts: 1,
	}
}

func newEvents(count int) []exporter.ExportableEvent {
	evs := make([]exporter.ExportableEvent, count)
	for i := range evs {
		evs[i] = &exporter.FeatureEvent{
			Kind:         fixtures.KindFeature,
			Key:          fmt.Sprintf("flag-%d", i),
			ContextKind:  "",
			UserKey:      "",
			CreationDate: 0,
			Variation:    "",
			Value:        nil,
			Default:      false,
			Version:      "",
			Source:       "",
			Metadata:     nil,
		}
	}

	return evs
}

// encoded is the data the exporter sends for the events of the given indexes of newEvents.
func encoded(t *testing.T, idx ...int) []string {
	t.Helper()

	out := make([]string, 0, len(idx))
	for _, i := range idx {
		raw, err := json.Marshal(newEvents(i + 1)[i], jsonkit.Wire())
		require.NoError(t, err)

		out = append(out, string(raw))
	}

	return out
}

func (unencodableEvent) MarshalJSON() ([]byte, error) { return nil, assert.AnError }

func TestExporter_IsBulk(t *testing.T) {
	t.Parallel()

	exp := kinesisexporter.Exporter{}
	assert.False(t, exp.IsBulk(), "the exporter is not a bulk exporter")
}

func TestNewSettings(t *testing.T) {
	t.Parallel()

	nonDefault := func(context.Context, exporter.ExportableEvent) string { return "non-default" }

	tests := []struct {
		wantName    *string
		wantArn     *string
		wantHashKey *string
		name        string
		wantKey     string
		options     []kinesisexporter.Option
	}{
		{name: "no option", wantKey: fixtures.FlagsetDefault},
		{
			name: "a stream ARN", options: []kinesisexporter.Option{kinesisexporter.WithStreamArn(testStreamArn)},
			wantArn: aws.String(testStreamArn), wantKey: fixtures.FlagsetDefault,
		},
		{
			name: "a stream name", options: []kinesisexporter.Option{kinesisexporter.WithStreamName(testStreamName)},
			wantName: aws.String(testStreamName), wantKey: fixtures.FlagsetDefault,
		},
		{
			name:        "an explicit hash key",
			options:     []kinesisexporter.Option{kinesisexporter.WithExplicitHashKey(testExplicitHashKey)},
			wantHashKey: aws.String(testExplicitHashKey), wantKey: fixtures.FlagsetDefault,
		},
		{
			name: "every option, the last stream wins", wantArn: aws.String(testStreamArn),
			wantHashKey: aws.String(testExplicitHashKey), wantKey: "non-default",
			options: []kinesisexporter.Option{
				kinesisexporter.WithStreamName(testStreamName), kinesisexporter.WithStreamArn(testStreamArn),
				kinesisexporter.WithExplicitHashKey(testExplicitHashKey), kinesisexporter.WithPartitionKey(nonDefault),
			},
		},
		{
			name: "the name after the ARN", wantName: aws.String(testStreamName), wantKey: fixtures.FlagsetDefault,
			options: []kinesisexporter.Option{
				kinesisexporter.WithStreamArn(testStreamArn), kinesisexporter.WithStreamName(testStreamName),
			},
		},
		{
			name: "an empty name or ARN changes nothing", wantKey: fixtures.FlagsetDefault,
			options: []kinesisexporter.Option{kinesisexporter.WithStreamName(""), kinesisexporter.WithStreamArn("")},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			settings := kinesisexporter.NewSettings(tt.options...)
			assert.Equal(t, tt.wantName, settings.StreamName)
			assert.Equal(t, tt.wantArn, settings.StreamArn)
			assert.Equal(t, tt.wantHashKey, settings.ExplicitHashKey)
			assert.Equal(t, tt.wantKey, settings.PartitionKey(t.Context(), newEvents(1)[0]))
		})
	}
}

// reject answers every record where failing says so with the error code, and accepts the others.
func reject(code string, failing func(call, rec int) bool) func(int, *call) (int, string) {
	return func(index int, got *call) (int, string) {
		records := make([]string, len(got.data))
		failed := 0

		for i := range records {
			records[i] = `{"SequenceNumber":"1","ShardId":"shard-0"}`

			if failing(index, i) {
				records[i] = fmt.Sprintf(`{"ErrorCode":%q,"ErrorMessage":"rejected"}`, code)
				failed++
			}
		}

		return http.StatusOK, fmt.Sprintf(
			`{"FailedRecordCount":%d,"Records":[%s]}`,
			failed,
			strings.Join(records, ","),
		)
	}
}

// answer is a fixed answer to the first call; the next calls accept everything.
func answer(first string) func(int, *call) (int, string) {
	return func(index int, got *call) (int, string) {
		if index == 0 {
			return http.StatusOK, first
		}

		return acceptAll(index, got)
	}
}

func exportCases() []exportCase {
	return []exportCase{
		{
			name: "the settings say the partition key and the explicit hash key of every record", events: newEvents(1),
			respond: acceptAll, wantData: [][]int{{0}}, wantStream: testStream,
			settings: kinesisexporter.NewSettings(
				kinesisexporter.WithStreamName(testStream),
				kinesisexporter.WithExplicitHashKey(testExplicitHashKey),
				kinesisexporter.WithPartitionKey(
					func(context.Context, exporter.ExportableEvent) string { return "test-key" },
				),
			),
			wantPartitionKey: "test-key", wantHashKey: testExplicitHashKey,
		},
		{
			name: "a cancellation during the wait between two attempts ends the export", events: newEvents(1),
			settings: kinesisexporter.NewSettings(kinesisexporter.WithStreamName(testStream)),
			// every record is rejected, the context is cancelled once the first answer is sent, and the pause is an
			// hour: only the cancellation can end it
			respond:  reject(internalFailure, func(_, _ int) bool { return true }),
			backoff:  time.Hour,
			wantData: [][]int{{0}}, wantErr: []string{context.Canceled.Error()}, cancelOnFirstAnswer: true,
		},
		{
			name: "records of a stream name", events: newEvents(3), respond: acceptAll,
			settings: kinesisexporter.NewSettings(kinesisexporter.WithStreamName(testStream)),
			wantData: [][]int{{0, 1, 2}}, wantStream: testStream,
		},
		{
			name: "records of a stream ARN", events: newEvents(2), respond: acceptAll,
			settings: kinesisexporter.NewSettings(kinesisexporter.WithStreamArn(testStreamArn)),
			wantData: [][]int{{0, 1}}, wantArn: testStreamArn,
		},
		{
			name: "no stream", events: newEvents(1), respond: acceptAll, settings: kinesisexporter.NewSettings(),
			wantErr: []string{"no StreamName or StreamArn provided"},
		},
		{
			name: "no events", events: nil, respond: acceptAll,
			settings: kinesisexporter.NewSettings(kinesisexporter.WithStreamName(testStream)),
		},
		{
			name: "an event over the limit of a record is skipped", respond: acceptAll,
			settings: kinesisexporter.NewSettings(kinesisexporter.WithStreamName(testStream)),
			events: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					Value:        strings.Repeat("x", megabyte),
					ContextKind:  "",
					UserKey:      "",
					CreationDate: 0,
					Key:          "",
					Variation:    "",
					Default:      false,
					Version:      "",
					Source:       "",
					Metadata:     nil,
				},
			},
		},
		{
			name: "the endpoint fails", events: newEvents(1), settings: kinesisexporter.NewSettings(
				kinesisexporter.WithStreamName(testStream)),
			respond: func(int, *call) (int, string) {
				return http.StatusBadRequest, `{"__type":"ResourceNotFoundException","message":"no such stream"}`
			},
			wantData: [][]int{{0}}, wantErr: []string{"send: "},
		},
		{
			name: "a partial failure resends only the rejected records once", events: newEvents(4),
			settings: kinesisexporter.NewSettings(kinesisexporter.WithStreamName(testStream)),
			respond: reject(provisionedThroughput, func(call, rec int) bool {
				return call == 0 && (rec == 1 || rec == 3)
			}),
			wantData: [][]int{{0, 1, 2, 3}, {1, 3}},
		},
		{
			name: "a failure that stays is reported with its counts and codes", events: newEvents(3),
			settings: kinesisexporter.NewSettings(kinesisexporter.WithStreamName(testStream)),
			respond: func(index int, got *call) (int, string) {
				return reject(internalFailure, func(_, rec int) bool { return rec == 0 })(index, got)
			},
			wantData: [][]int{{0, 1, 2}, {0}, {0}},
			wantErr:  []string{"1 of 3 records failed", internalFailure},
		},
		{
			name: "the count of failures is omitted but an entry is rejected", events: newEvents(2),
			settings: kinesisexporter.NewSettings(kinesisexporter.WithStreamName(testStream)),
			respond:  answer(fmt.Sprintf(`{"Records":[%s,%s]}`, okEntry, badEntry)),
			wantData: [][]int{{0, 1}, {1}},
		},
		{
			name: "the count of failures is zero but an entry is rejected", events: newEvents(2),
			settings: kinesisexporter.NewSettings(kinesisexporter.WithStreamName(testStream)),
			respond:  answer(fmt.Sprintf(`{"FailedRecordCount":0,"Records":[%s,%s]}`, badEntry, okEntry)),
			wantData: [][]int{{0, 1}, {0}},
		},
		{
			name: "an entry with neither a sequence number nor an error code", events: newEvents(2),
			settings: kinesisexporter.NewSettings(kinesisexporter.WithStreamName(testStream)),
			respond:  answer(fmt.Sprintf(`{"FailedRecordCount":0,"Records":[%s,{}]}`, okEntry)),
			wantData: [][]int{{0, 1}, {1}},
		},
		{
			name: "a positive count of failures but every entry accepted", events: newEvents(2),
			settings: kinesisexporter.NewSettings(kinesisexporter.WithStreamName(testStream)),
			respond:  answer(fmt.Sprintf(`{"FailedRecordCount":1,"Records":[%s,%s]}`, okEntry, okEntry)),
			wantData: [][]int{{0, 1}},
		},
		{
			name: "fewer results than records resends everything", events: newEvents(2),
			settings: kinesisexporter.NewSettings(kinesisexporter.WithStreamName(testStream)),
			respond:  answer(fmt.Sprintf(`{"FailedRecordCount":0,"Records":[%s]}`, okEntry)),
			wantData: [][]int{{0, 1}, {0, 1}},
		},
		{
			name: "more results than records resends everything", events: newEvents(2),
			settings: kinesisexporter.NewSettings(kinesisexporter.WithStreamName(testStream)),
			respond:  answer(fmt.Sprintf(`{"FailedRecordCount":0,"Records":[%s,%s,%s]}`, okEntry, okEntry, okEntry)),
			wantData: [][]int{{0, 1}, {0, 1}},
		},
		{
			name: "no results at all resends everything", events: newEvents(2),
			settings: kinesisexporter.NewSettings(kinesisexporter.WithStreamName(testStream)),
			respond:  answer(`{}`), wantData: [][]int{{0, 1}, {0, 1}},
		},
		{
			name:     "answers that cannot be verified are never acknowledged",
			events:   newEvents(2),
			settings: kinesisexporter.NewSettings(kinesisexporter.WithStreamName(testStream)),
			respond:  func(int, *call) (int, string) { return http.StatusOK, `{}` },
			wantData: [][]int{
				{0, 1},
				{0, 1},
				{0, 1},
			},
			wantErr: []string{"2 of 2 records failed", "UnverifiableResponse"},
		},
		{
			name: "a rejected record is resent", events: newEvents(2),
			settings: kinesisexporter.NewSettings(kinesisexporter.WithStreamName(testStream)),
			respond:  reject(provisionedThroughput, func(call, rec int) bool { return call == 0 && rec == 0 }),
			wantData: [][]int{{0, 1}, {0}},
		},
		{
			name: "a rejection without an error code is reported as unknown", events: newEvents(1),
			settings: kinesisexporter.NewSettings(kinesisexporter.WithStreamName(testStream)),
			respond: func(int, *call) (int, string) {
				return http.StatusOK, `{"FailedRecordCount":1,"Records":[{"ErrorMessage":"rejected"}]}`
			},
			wantData: [][]int{{0}, {0}, {0}}, wantErr: []string{"1 of 1 records failed", "Unknown"},
		},
		{
			name: "an event that cannot be encoded", events: []exporter.ExportableEvent{&unencodableEvent{}},
			settings: kinesisexporter.NewSettings(kinesisexporter.WithStreamName(testStream)), respond: acceptAll,
			wantErr: []string{"format: "},
		},
		{
			name: "no settings means no stream", events: newEvents(1), respond: acceptAll,
			wantErr: []string{"no StreamName or StreamArn provided"},
		},
		{
			name: "500 events are one call", events: newEvents(500), respond: acceptAll,
			settings:   kinesisexporter.NewSettings(kinesisexporter.WithStreamName(testStream)),
			wantCounts: []int{500},
		},
		{
			name: "501 events are two calls", events: newEvents(501), respond: acceptAll,
			settings:   kinesisexporter.NewSettings(kinesisexporter.WithStreamName(testStream)),
			wantCounts: []int{500, 1},
		},
		{
			name: "1200 events are three calls", events: newEvents(1200), respond: acceptAll,
			settings:   kinesisexporter.NewSettings(kinesisexporter.WithStreamName(testStream)),
			wantCounts: []int{500, 500, 200},
		},
		{
			name: "records over the size of a call are split", respond: acceptAll,
			settings: kinesisexporter.NewSettings(kinesisexporter.WithStreamName(testStream)),
			events: func() []exporter.ExportableEvent {
				events := make([]exporter.ExportableEvent, 7)
				for i := range events {
					events[i] = &exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						Value:        strings.Repeat("x", 900*1024),
						ContextKind:  "",
						UserKey:      "",
						CreationDate: 0,
						Key:          "",
						Variation:    "",
						Default:      false,
						Version:      "",
						Source:       "",
						Metadata:     nil,
					}
				}

				return events
			}(),
			wantCounts: []int{5, 2},
		},
	}
}

func TestExporter_Export(t *testing.T) {
	t.Parallel()

	for _, tt := range exportCases() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			checkExport(t, &tt)
		})
	}
}

// checkExport exports the events of the case to a fake endpoint, and checks the error and the calls it received.
func checkExport(t *testing.T, tt *exportCase) {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	respond := tt.respond
	if tt.cancelOnFirstAnswer {
		respond = func(index int, got *call) (int, string) {
			cancel()

			return tt.respond(index, got)
		}
	}

	fake := newFakeKinesis(t, respond)

	backoff := tt.backoff
	if backoff == 0 {
		backoff = time.Millisecond
	}

	exp := &kinesisexporter.Exporter{
		AwsConfig: connection(fake), Settings: tt.settings, BaseBackoff: backoff, MaxBackoff: backoff,
	}

	err := exp.Export(logctx.With(ctx, slog.New(slog.DiscardHandler)), tt.events)
	if len(tt.wantErr) > 0 {
		require.Error(t, err)

		for _, part := range tt.wantErr {
			require.ErrorContains(t, err, part)
		}
	} else {
		require.NoError(t, err)
	}

	got := fake.all()

	if tt.wantCounts != nil {
		counts := make([]int, 0, len(got))
		for _, c := range got {
			counts = append(counts, len(c.data))
		}

		assert.Equal(t, tt.wantCounts, counts)
	} else {
		want := make([][]string, 0, len(tt.wantData))
		for _, idx := range tt.wantData {
			want = append(want, encoded(t, idx...))
		}

		assert.Equal(t, want, fake.dataOf())
	}

	wantStream := tt.wantStream
	if wantStream == "" && tt.wantArn == "" {
		wantStream = testStream
	}

	for _, sent := range got {
		assert.Equal(t, wantStream, sent.streamName)
		assert.Equal(t, tt.wantArn, sent.streamARN)
		assert.Equal(t, keyID, sent.keyID)
		assert.Equal(t, region, sent.region)

		if tt.wantPartitionKey != "" {
			assert.Equal(t, tt.wantPartitionKey, sent.partitionKey)
			assert.Equal(t, tt.wantHashKey, sent.hashKey)
		}
	}
}

// Export reads the AWS_* variables of the process when it has no configuration, and tries again at the next call when
// that failed. A configuration that is given never loads the chain. Not parallel: the rows set environment variables.
func TestExporter_Export_Environment(t *testing.T) {
	tests := []environment{
		{
			name: "the chain is loaded again at the next call after a failure", noConfig: true,
			env: map[string]string{
				"AWS_REGION": "from-the-chain", "AWS_ACCESS_KEY_ID": "AKIDCHAIN", "AWS_SECRET_ACCESS_KEY": "secret",
				"AWS_ENDPOINT_URL": "{url}", profileVar: envProfile,
			},
			thenEnv: map[string]string{profileVar: ""}, wantErr: "impossible to init Kinesis exporter",
			wantKeyIDs: []string{"AKIDCHAIN"},
		},
		{
			name:       "a given configuration never loads the chain",
			env:        map[string]string{profileVar: envProfile},
			wantKeyIDs: []string{keyID},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFakeKinesis(t, acceptAll)

			for key, value := range tt.env {
				t.Setenv(key, strings.ReplaceAll(value, "{url}", fake.url))
			}

			runEnvironmentCase(t, &tt, fake)
		})
	}
}

// runEnvironmentCase exports once, or twice when the row asks for it, and checks the keys that reached the fake.
func runEnvironmentCase(t *testing.T, tt *environment, fake *fakeKinesis) {
	t.Helper()

	exp := &kinesisexporter.Exporter{
		Settings: kinesisexporter.NewSettings(kinesisexporter.WithStreamName(testStream)),
	}
	if !tt.noConfig {
		exp.AwsConfig = connection(fake)
	}

	err := exp.Export(logctx.With(t.Context(), slog.Default()), newEvents(1))

	if tt.wantErr != "" {
		require.ErrorContains(t, err, tt.wantErr)
		assert.Empty(t, fake.all(), "nothing is sent when the chain cannot be loaded")
	} else {
		require.NoError(t, err)
	}

	if tt.thenEnv != nil {
		for key, value := range tt.thenEnv {
			t.Setenv(key, value)
		}

		require.NoError(t, exp.Export(logctx.With(t.Context(), slog.Default()), newEvents(1)))
	}

	keyIDs := make([]string, 0, len(tt.wantKeyIDs))
	for _, got := range fake.all() {
		keyIDs = append(keyIDs, got.keyID)
	}

	assert.Equal(t, tt.wantKeyIDs, keyIDs)
}
