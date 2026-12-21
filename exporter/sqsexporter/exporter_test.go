package sqsexporter_test

import (
	"bytes"
	"encoding/json/v2"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/sqsexporter"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	queueX      = "http://sqs.local/queue/x"
	kindFeature = "feature"
	emitter     = "GO Feature Flag"
	sendMessage = "AmazonSQS.SendMessageBatch"
	keyA        = "AKIDA"
	regionEU    = "eu-west-1"
	envProfile  = "AWS_PROFILE"
)

var credentialScope = regexp.MustCompile(`Credential=([^/]+)/[^/]+/([^/]+)/`)

// unencodableEvent is an event whose JSON encoding fails.
type unencodableEvent struct{ exporter.FeatureEvent }

// sentMessage is what the fake SQS endpoint saw of one request.
type sentMessage struct {
	Target   string
	KeyID    string
	Region   string
	QueueURL string
	Body     string
	Emitter  string
}

// fakeSQS is an SQS endpoint: it answers every SendMessage with the status, and keeps the requests.
type fakeSQS struct {
	url         string
	refuseOnce  string
	seen        []sentMessage
	calls       []int
	failOnce    []string
	accepted    []string
	sizes       []int
	maxBytes    int
	mu          sync.Mutex
	senderFault bool
}

// requestEntry is an entry of a batch request.
type requestEntry struct {
	MessageAttributes map[string]struct{ DataType, StringValue string }
	ID                string
	MessageBody       string
}

// environment is a row of TestExporter_Export_Environment: the environment before the call and the one before a
// second call. "{url}" stands for the address of the fake endpoint.
type environment struct {
	env      map[string]string
	thenEnv  map[string]string
	name     string
	wantErr  string
	wantSent []sentMessage
	noConfig bool
}

func (unencodableEvent) MarshalJSON() ([]byte, error) { return nil, assert.AnError }

// decide says which entries of a request the queue refuses, whether that is the fault of the sender, and whether it
// refuses the whole request as too long; it keeps the bodies that the queue takes in. The caller holds the lock.
func (f *fakeSQS) decide(entries []requestEntry) ([]string, bool, bool) {
	total := 0
	refuse := ""

	for _, entry := range entries {
		// SQS counts the body and the name, the type and the value of each attribute.
		total += len(entry.MessageBody)
		for name, attr := range entry.MessageAttributes {
			total += len(name) + len(attr.DataType) + len(attr.StringValue)
		}

		if f.refuseOnce != "" && strings.Contains(entry.MessageBody, f.refuseOnce) {
			f.refuseOnce, refuse = "", entry.ID
		}
	}

	f.sizes = append(f.sizes, total)
	tooBig := total > f.maxBytes
	failIDs, senderFault := f.failOnce, f.senderFault
	f.failOnce = nil

	if refuse != "" {
		failIDs, senderFault = []string{refuse}, true
	}

	if !tooBig {
		for _, entry := range entries {
			if !slices.Contains(failIDs, entry.ID) {
				f.accepted = append(f.accepted, entry.MessageBody)
			}
		}
	}

	return failIDs, senderFault, tooBig
}

func newFakeSQS(tb testing.TB, status int) *fakeSQS {
	tb.Helper()

	fake := &fakeSQS{maxBytes: 1024 * 1024}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		assert.NoError(tb, err)

		var body struct {
			QueueURL string
			Entries  []requestEntry
		}

		assert.NoError(tb, json.Unmarshal(raw, &body, jsonkit.Lenient()))

		target := r.Header.Get("X-Amz-Target")
		keyID, region := "", ""

		if match := credentialScope.FindStringSubmatch(r.Header.Get("Authorization")); match != nil {
			keyID, region = match[1], match[2]
		}

		fake.mu.Lock()
		fake.calls = append(fake.calls, len(body.Entries))

		for _, entry := range body.Entries {
			fake.seen = append(fake.seen, sentMessage{
				Target: target, KeyID: keyID, Region: region, QueueURL: body.QueueURL, Body: entry.MessageBody,
				Emitter: entry.MessageAttributes["emitter"].StringValue,
			})
		}

		failIDs, senderFault, tooBig := fake.decide(body.Entries)
		fake.mu.Unlock()

		if tooBig {
			w.Header().Set("Content-Type", "application/x-amz-json-1.0")
			w.WriteHeader(http.StatusBadRequest)
			//nolint:errcheck // best-effort write in test handler or fake
			_, _ = w.Write([]byte(`{"__type":"com.amazonaws.sqs#BatchRequestTooLong","message":"too long"}`))

			return
		}

		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		w.WriteHeader(status)

		if status != http.StatusOK {
			//nolint:errcheck // best-effort write in test handler or fake
			_, _ = w.Write(
				[]byte(
					`{"__type":"com.amazonaws.sqs#QueueDoesNotExist","message":"no such queue"}`,
				),
			)

			return
		}

		if len(failIDs) > 0 {
			failed := make([]string, 0, len(failIDs))
			for _, id := range failIDs {
				failed = append(
					failed,
					fmt.Sprintf(
						`{"Id":%q,"Code":"InternalError","SenderFault":%t,"Message":"no"}`,
						id,
						senderFault,
					),
				)
			}

			//nolint:errcheck // best-effort write in test handler or fake
			_, _ = w.Write([]byte(`{"Failed":[` + strings.Join(failed, ",") + `]}`))

			return
		}

		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write([]byte(`{}`))
	}))
	tb.Cleanup(srv.Close)

	fake.url = srv.URL

	return fake
}

func (f *fakeSQS) messages() []sentMessage {
	f.mu.Lock()
	defer f.mu.Unlock()

	return append([]sentMessage(nil), f.seen...)
}

func config(fake *fakeSQS, region, keyID string) *aws.Config {
	return &aws.Config{
		Region:       region,
		BaseEndpoint: aws.String(fake.url),
		Credentials:  credentials.NewStaticCredentialsProvider(keyID, "secret", ""),
	}
}

func event(userKey string) *exporter.FeatureEvent {
	return &exporter.FeatureEvent{
		Kind: fixtures.KindFeature, ContextKind: fixtures.UserKeyAnonymous, UserKey: userKey,
		CreationDate: 1617970547, Key: fixtures.UserKeyRandom, Variation: fixtures.VariationDefault, Value: "YO",
		Default:  false,
		Version:  "",
		Source:   "",
		Metadata: nil,
	}
}

func body(t *testing.T, evt exporter.ExportableEvent) string {
	t.Helper()

	raw, err := json.Marshal(evt, jsonkit.Wire())
	require.NoError(t, err)

	return string(raw)
}

func TestExporter_IsBulk(t *testing.T) {
	t.Parallel()

	exp := sqsexporter.Exporter{}
	assert.False(t, exp.IsBulk(), "the exporter is not a bulk exporter")
}

func TestExporter_Export(t *testing.T) {
	t.Parallel()

	first, second := event(fixtures.UserKeyABCD), event("ABCDEF")

	tests := []struct {
		name     string
		queueURL string
		region   string
		keyID    string
		wantErr  string
		events   []exporter.ExportableEvent
		wantSent []sentMessage
		status   int
		calls    int
	}{
		{
			name: "no queue URL", region: regionEU, keyID: keyA, status: http.StatusOK,
			events: []exporter.ExportableEvent{first}, wantErr: "QueueURL is a mandatory parameter",
		},
		{
			name: "one message per event", queueURL: queueX, region: regionEU, keyID: keyA, status: http.StatusOK,
			events: []exporter.ExportableEvent{first, second},
			wantSent: []sentMessage{
				{
					Target: sendMessage, KeyID: keyA, Region: regionEU, QueueURL: queueX,
					Emitter: emitter,
				},
				{
					Target: sendMessage, KeyID: keyA, Region: regionEU, QueueURL: queueX,
					Emitter: emitter,
				},
			},
		},
		{
			name:     "the region and the credentials of the configuration sign the request",
			queueURL: "http://sqs.local/queue/b", region: "us-east-2", keyID: "AKIDB", status: http.StatusOK,
			events: []exporter.ExportableEvent{first},
			wantSent: []sentMessage{{
				Target: sendMessage, KeyID: "AKIDB", Region: "us-east-2",
				QueueURL: "http://sqs.local/queue/b", Emitter: emitter,
			}},
		},
		{
			name: "the queue refuses the message", queueURL: queueX, region: regionEU, keyID: keyA,
			status: http.StatusBadRequest, events: []exporter.ExportableEvent{first, second},
			wantErr: "send SQS message",
			wantSent: []sentMessage{
				{
					Target:   sendMessage,
					KeyID:    keyA,
					Region:   regionEU,
					QueueURL: queueX,
					Emitter:  emitter,
				},
				{
					Target:   sendMessage,
					KeyID:    keyA,
					Region:   regionEU,
					QueueURL: queueX,
					Emitter:  emitter,
				},
			},
		},
		{
			name: "twenty goroutines export at the same time", queueURL: queueX, region: regionEU, keyID: keyA,
			status: http.StatusOK, events: []exporter.ExportableEvent{first}, calls: 20,
			wantSent: slices.Repeat([]sentMessage{{
				Target: sendMessage, KeyID: keyA, Region: regionEU, QueueURL: queueX, Emitter: emitter,
			}}, 20),
		},
		{
			name: "an event that cannot be encoded", queueURL: queueX, region: regionEU, keyID: keyA,
			status: http.StatusOK, events: []exporter.ExportableEvent{&unencodableEvent{}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFakeSQS(t, tt.status)
			exp := &sqsexporter.Exporter{
				QueueURL:  tt.queueURL,
				AwsConfig: config(fake, tt.region, tt.keyID),
			}

			errs := make([]error, max(tt.calls, 1))

			var wg sync.WaitGroup

			for i := range errs {
				wg.Go(func() { errs[i] = exp.Export(t.Context(), tt.events) })
			}

			wg.Wait()

			for _, err := range errs {
				if tt.wantErr != "" {
					require.ErrorContains(t, err, tt.wantErr)
				} else {
					require.NoError(t, err)
				}
			}

			got := fake.messages()
			require.Len(t, got, len(tt.wantSent))

			for i := range tt.wantSent {
				// the body of a message is the JSON of its event
				tt.wantSent[i].Body = body(t, tt.events[i%len(tt.events)])
			}

			assert.Equal(t, tt.wantSent, got)
		})
	}
}

// Export reads the AWS_* variables of the process when it has no configuration (a library user). Not parallel: the
// rows set environment variables.
func TestExporter_Export_Environment(t *testing.T) {
	chain := sentMessage{
		Target: sendMessage, KeyID: "AKIDCHAIN", Region: "from-the-chain", QueueURL: queueX, Emitter: emitter,
	}
	given := sentMessage{
		Target:   sendMessage,
		KeyID:    keyA,
		Region:   regionEU,
		QueueURL: queueX,
		Emitter:  emitter,
	}

	tests := []environment{
		{
			name: "the chain is loaded again at the next call after a failure", noConfig: true,
			env: map[string]string{
				"AWS_REGION": "from-the-chain", "AWS_ACCESS_KEY_ID": "AKIDCHAIN", "AWS_SECRET_ACCESS_KEY": "secret",
				"AWS_ENDPOINT_URL": "{url}", envProfile: "profile-that-does-not-exist",
			},
			thenEnv: map[string]string{envProfile: ""}, wantErr: "impossible to init SQS exporter",
			wantSent: []sentMessage{chain, chain},
		},
		{
			name:     "a given configuration skips the chain, so a broken chain does not matter",
			env:      map[string]string{envProfile: "profile-that-does-not-exist"},
			wantSent: []sentMessage{given},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFakeSQS(t, http.StatusOK)

			for key, value := range tt.env {
				t.Setenv(key, strings.ReplaceAll(value, "{url}", fake.url))
			}

			exp := &sqsexporter.Exporter{QueueURL: queueX}
			if !tt.noConfig {
				exp.AwsConfig = config(fake, regionEU, keyA)
			}

			events := []exporter.ExportableEvent{event("u")}
			err := exp.Export(t.Context(), events)

			assertChainResult(t, tt.wantErr, err, fake)

			if tt.thenEnv != nil {
				for key, value := range tt.thenEnv {
					t.Setenv(key, value)
				}

				require.NoError(t, exp.Export(t.Context(), events))
				require.NoError(t, exp.Export(t.Context(), events))
			}

			assertSentMessages(t, tt.wantSent, body(t, events[0]), fake)
		})
	}
}

// assertChainResult checks the error of the first export and that nothing was sent when the chain failed.
func assertChainResult(t *testing.T, wantErr string, err error, fake *fakeSQS) {
	t.Helper()

	if wantErr != "" {
		require.ErrorContains(t, err, wantErr)
		assert.Empty(t, fake.messages(), "nothing is sent when the chain cannot be loaded")
	} else {
		require.NoError(t, err)
	}
}

// assertSentMessages checks that the fake got the wanted messages, each with the given body.
func assertSentMessages(t *testing.T, wantSent []sentMessage, bodyText string, fake *fakeSQS) {
	t.Helper()

	want := slices.Clone(wantSent)
	for i := range want {
		want[i].Body = bodyText
	}

	assert.Equal(t, want, fake.messages())
}

func manyEvents(n int) []exporter.ExportableEvent {
	events := make([]exporter.ExportableEvent, n)
	for i := range events {
		events[i] = event(fmt.Sprintf("user-%d", i))
	}

	return events
}

// The messages go ten to a call, in the order of the events, each with its body and its attribute.
func TestExporter_Export_BatchesOfTen(t *testing.T) {
	t.Parallel()

	fake := newFakeSQS(t, http.StatusOK)
	exp := &sqsexporter.Exporter{QueueURL: queueX, AwsConfig: config(fake, regionEU, keyA)}
	events := manyEvents(25)

	require.NoError(t, exp.Export(t.Context(), events))

	assert.Equal(t, []int{10, 10, 5}, fake.callSizes())

	got := fake.messages()
	require.Len(t, got, len(events))

	for i, message := range got {
		assert.Equal(t, body(t, events[i]), message.Body)
		assert.Equal(t, emitter, message.Emitter)
	}
}

// A call holds at most 1 MiB: big messages go in more calls, and none is lost or sent twice.
func TestExporter_Export_BatchesHold1MiB(t *testing.T) {
	t.Parallel()

	fake := newFakeSQS(t, http.StatusOK)
	exp := &sqsexporter.Exporter{QueueURL: queueX, AwsConfig: config(fake, regionEU, keyA)}

	big := event("big")
	big.Value = strings.Repeat("x", 400*1024)
	events := []exporter.ExportableEvent{big, big, big, big}

	require.NoError(t, exp.Export(t.Context(), events))
	assert.Equal(t, []int{2, 2}, fake.callSizes())
}

// A message that the queue refuses (here with the status of an unknown queue): the export reports it, as it did
// with one call per message.
func TestExporter_Export_MessageOverTheLimit(t *testing.T) {
	t.Parallel()

	fake := newFakeSQS(t, http.StatusBadRequest)
	exp := &sqsexporter.Exporter{QueueURL: queueX, AwsConfig: config(fake, regionEU, keyA)}

	huge := event("huge")
	huge.Value = strings.Repeat("x", 300*1024)

	require.ErrorContains(
		t,
		exp.Export(t.Context(), []exporter.ExportableEvent{event("a"), huge}),
		"send SQS message",
	)
	assert.Equal(t, []int{2}, fake.callSizes())
}

// Entries that the queue refuses without a fault of the sender are sent again alone: the ones that were accepted are
// not sent twice by this call. A fault of the sender is an error: the caller sends the batch again.
func TestExporter_Export_PartialFailure(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		wantErr     string
		wantCalls   []int
		senderFault bool
	}{
		{name: "a failure of the queue is retried alone", wantCalls: []int{3, 1}},
		{
			name:        "a fault of the sender is reported",
			senderFault: true,
			wantErr:     "refused",
			wantCalls:   []int{3},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFakeSQS(t, http.StatusOK)
			fake.failOnce, fake.senderFault = []string{"1"}, tt.senderFault
			exp := &sqsexporter.Exporter{
				QueueURL: queueX, AwsConfig: config(fake, regionEU, keyA),
				BaseBackoff: time.Nanosecond, MaxBackoff: time.Nanosecond,
			}
			events := manyEvents(3)

			err := exp.Export(t.Context(), events)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantCalls, fake.callSizes())

			if tt.wantErr == "" {
				got := fake.messages()
				require.Len(t, got, 4)
				assert.Equal(
					t,
					body(t, events[1]),
					got[3].Body,
					"only the refused entry is sent again",
				)
			}
		})
	}
}

// A queue URL that is missing is reported before the AWS configuration is loaded.
func TestExporter_Export_QueueURLIsCheckedFirst(t *testing.T) {
	t.Setenv(envProfile, "profile-that-does-not-exist")

	exp := &sqsexporter.Exporter{}
	require.ErrorContains(
		t,
		exp.Export(t.Context(), manyEvents(1)),
		"QueueURL is a mandatory parameter",
	)
}

func (f *fakeSQS) callSizes() []int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return append([]int(nil), f.calls...)
}

func (f *fakeSQS) acceptedBodies() []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	return append([]string(nil), f.accepted...)
}

func sizedEvent(user string, size int) *exporter.FeatureEvent {
	evt := event(user)
	evt.Value = strings.Repeat("x", size)

	return evt
}

// SQS takes a message of up to 1 MiB, body and attributes counted: 255 KiB, 300 KiB and 1 MiB minus 1 KiB are sent
// (each alone, since none fits another one in a call); an event just over 1 MiB is skipped and named, the others go.
func TestExporter_Export_MessageSizes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		wantSkip string
		size     int
	}{
		{name: "255 KiB", size: 255 * 1024},
		{name: "300 KiB", size: 300 * 1024},
		{name: "1 MiB minus 1 KiB", size: 1024*1024 - 1024},
		{name: "just over 1 MiB", size: 1024*1024 + 1, wantSkip: "event=1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFakeSQS(t, http.StatusOK)
			exp := &sqsexporter.Exporter{QueueURL: queueX, AwsConfig: config(fake, regionEU, keyA)}
			events := []exporter.ExportableEvent{event("a"), sizedEvent("big", tt.size), event("b")}

			var logs bytes.Buffer

			ctx := logctx.With(t.Context(), slog.New(slog.NewTextHandler(&logs, nil)))

			// the events that can be sent are sent, so the call succeeds: an error would make the caller send them
			// again at every flush
			require.NoError(t, exp.Export(ctx, events))

			if tt.wantSkip != "" {
				assert.Equal(t, []string{body(t, events[0]), body(t, events[2])}, fake.acceptedBodies())
				assert.Contains(t, logs.String(), tt.wantSkip)
				assert.NotContains(t, logs.String(), "xxxx", "the payload is not logged")

				return
			}

			assert.Len(t, fake.acceptedBodies(), 3)
			assert.Empty(t, logs.String())
		})
	}
}

// A call never goes over 1 MiB: ten events of 200 KiB go in several calls and all arrive.
func TestExporter_Export_ChunksStayUnderTheLimit(t *testing.T) {
	t.Parallel()

	fake := newFakeSQS(t, http.StatusOK)
	exp := &sqsexporter.Exporter{QueueURL: queueX, AwsConfig: config(fake, regionEU, keyA)}
	events := make([]exporter.ExportableEvent, 10)

	for i := range events {
		events[i] = sizedEvent(fmt.Sprintf("u%d", i), 200*1024)
	}

	require.NoError(t, exp.Export(t.Context(), events))
	assert.Len(t, fake.acceptedBodies(), 10)
	assert.Greater(t, len(fake.callSizes()), 1)

	for _, size := range fake.requestBytes() {
		assert.LessOrEqual(t, size, 1024*1024)
	}
}

// [good, good, bad, good]: the three good ones are sent and the call succeeds; the log names the place of the bad one,
// not its content.
func TestExporter_Export_UnencodableEventInTheMiddle(t *testing.T) {
	t.Parallel()

	fake := newFakeSQS(t, http.StatusOK)
	exp := &sqsexporter.Exporter{QueueURL: queueX, AwsConfig: config(fake, regionEU, keyA)}
	events := []exporter.ExportableEvent{event("a"), event("b"), &unencodableEvent{}, event("c")}

	var logs bytes.Buffer

	ctx := logctx.With(t.Context(), slog.New(slog.NewTextHandler(&logs, nil)))

	require.NoError(t, exp.Export(ctx, events))
	assert.Equal(t, []string{body(t, events[0]), body(t, events[1]), body(t, events[3])}, fake.acceptedBodies())
	assert.Contains(t, logs.String(), "event=2")
}

func (f *fakeSQS) requestBytes() []int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return slices.Clone(f.sizes)
}
