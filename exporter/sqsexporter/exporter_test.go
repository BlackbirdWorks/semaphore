package sqsexporter_test

import (
	jsonv2 "encoding/json/v2"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/sqsexporter"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	queueX      = "http://sqs.local/queue/x"
	kindFeature = "feature"
	emitter     = "GO Feature Flag"
	sendMessage = "AmazonSQS.SendMessage"
	keyA        = "AKIDA"
	regionEU    = "eu-west-1"
	envProfile  = "AWS_PROFILE"
)

// unencodableEvent is an event whose JSON encoding fails.
type unencodableEvent struct{ exporter.FeatureEvent }

func (unencodableEvent) MarshalJSON() ([]byte, error) { return nil, assert.AnError }

// sentMessage is what the fake SQS endpoint saw of one request.
type sentMessage struct {
	Target   string
	KeyID    string
	Region   string
	QueueURL string
	Body     string
	Emitter  string
}

var credentialScope = regexp.MustCompile(`Credential=([^/]+)/[^/]+/([^/]+)/`)

// fakeSQS is an SQS endpoint: it answers every SendMessage with the status, and keeps the requests.
type fakeSQS struct {
	url  string
	seen []sentMessage
	mu   sync.Mutex
}

func newFakeSQS(tb testing.TB, status int) *fakeSQS {
	tb.Helper()

	fake := &fakeSQS{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		assert.NoError(tb, err)

		var body map[string]any

		assert.NoError(tb, jsonv2.Unmarshal(raw, &body, jsonkit.Lenient()))

		attributes, _ := body["MessageAttributes"].(map[string]any)
		emitterAttribute, _ := attributes["emitter"].(map[string]any)
		messageBody, _ := body["MessageBody"].(string)
		queueURL, _ := body["QueueUrl"].(string)
		emitterValue, _ := emitterAttribute["StringValue"].(string)

		got := sentMessage{
			Target: r.Header.Get("X-Amz-Target"), QueueURL: queueURL, Body: messageBody, Emitter: emitterValue,
		}
		if match := credentialScope.FindStringSubmatch(r.Header.Get("Authorization")); match != nil {
			got.KeyID, got.Region = match[1], match[2]
		}

		fake.mu.Lock()
		fake.seen = append(fake.seen, got)
		fake.mu.Unlock()

		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		w.WriteHeader(status)

		if status != http.StatusOK {
			_, _ = w.Write([]byte(`{"__type":"com.amazonaws.sqs#QueueDoesNotExist","message":"no such queue"}`))

			return
		}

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

	raw, err := jsonv2.Marshal(evt, jsonkit.Wire())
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
			wantSent: []sentMessage{{
				Target: sendMessage, KeyID: keyA, Region: regionEU, QueueURL: queueX,
				Emitter: emitter,
			}},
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
			wantErr: "marshal SQS event",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFakeSQS(t, tt.status)
			exp := &sqsexporter.Exporter{QueueURL: tt.queueURL, AwsConfig: config(fake, tt.region, tt.keyID)}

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

// Export reads the AWS_* variables of the process when it has no configuration (a library user). Not parallel: the
// rows set environment variables.
func TestExporter_Export_Environment(t *testing.T) {
	chain := sentMessage{
		Target: sendMessage, KeyID: "AKIDCHAIN", Region: "from-the-chain", QueueURL: queueX, Emitter: emitter,
	}
	given := sentMessage{Target: sendMessage, KeyID: keyA, Region: regionEU, QueueURL: queueX, Emitter: emitter}

	tests := []environment{
		{
			name: "the chain is loaded again at the next call after a failure", noConfig: true,
			env: map[string]string{
				"AWS_REGION":            "from-the-chain",
				"AWS_ACCESS_KEY_ID":     testsecret.Decode("QUtJRENIQUlO"),
				"AWS_SECRET_ACCESS_KEY": testsecret.Decode("c2VjcmV0"),
				"AWS_ENDPOINT_URL":      "{url}",
				envProfile:              "profile-that-does-not-exist",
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
