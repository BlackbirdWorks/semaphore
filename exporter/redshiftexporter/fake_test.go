package redshiftexporter_test

import (
	"bytes"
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
	"text/template"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/redshiftexporter"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	targetBatch    = "RedshiftData.BatchExecuteStatement"
	targetDescribe = "RedshiftData.DescribeStatement"
	targetCancel   = "RedshiftData.CancelStatement"

	statusStarted  = "STARTED"
	statusFinished = "FINISHED"
	statusFailed   = "FAILED"
	statusAborted  = "ABORTED"

	defaultRegion = "eu-west-1"
	defaultKeyID  = "AKIDA"
	transaction   = "TRANSACTION"

	shortPoll = time.Millisecond
	// shortCancel is long enough for a local round trip, even on a loaded machine.
	shortCancel = 250 * time.Millisecond
	// shortTimeout is long enough for a local round trip, even on a loaded machine.
	shortTimeout = 300 * time.Millisecond
)

const (
	codeDenied     = "AccessDeniedException"
	codeValidation = "ValidationException"
	sourceServer   = "SERVER"
	levelWarn      = "level=WARN"
)

var credentialScope = regexp.MustCompile(`Credential=([^/]+)/[^/]+/([^/]+)/`)

// apiFault is an error answer of the Data API.
type apiFault struct {
	Code    string
	Message string
	Status  int
}

// behaviour scripts the fake Data API.
type behaviour struct {
	describeFault     *apiFault
	cancelFault       *apiFault
	onDescribe        func()
	statusError       string
	subStatementError string
	executeFaults     []*apiFault
	describeFaults    []*apiFault
	statuses          []string
	afterCancel       []string
	longPoll          bool
}

type sqlParameter struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

type batchRequest struct {
	ClusterIdentifier *string        `json:"clusterIdentifier"`
	Database          *string        `json:"database"`
	DBUser            *string        `json:"dbUser"`
	SecretArn         *string        `json:"secretArn"`
	WorkgroupName     *string        `json:"workgroupName"`
	ExecutionMode     *string        `json:"executionMode"`
	Sqls              []string       `json:"sqls"`
	Parameters        []sqlParameter `json:"parameters"`
}

type describeRequest struct {
	WaitSeconds *int   `json:"waitTimeSeconds"`
	ID          string `json:"id"`
}

// call is what the fake saw of one request.
type call struct {
	WaitSeconds *int
	Target      string
	KeyID       string
	Region      string
	ID          string
	Batch       batchRequest
}

// fakeRedshift is a Redshift Data API endpoint.
type fakeRedshift struct {
	described map[string]int
	cancelled map[string]int
	url       string
	seen      []*call
	script    behaviour
	executes  int
	describes int
	mu        sync.Mutex
}

// settings are the options of an exporter under test; the harness adds the endpoint and the timers.
type settings struct {
	Cluster       string
	Workgroup     string
	Database      string
	DBUser        string
	Secret        string
	Table         string
	Region        string
	KeyID         string
	AutoMigrate   bool
	Poll          time.Duration
	Timeout       time.Duration
	CancelTimeout time.Duration
}

// wantBatch is what one BatchExecuteStatement call must carry.
type wantBatch struct {
	Params    map[string]string
	Cluster   string
	Workgroup string
	DBUser    string
	Secret    string
	Database  string
	Sqls      []string
}

type unsupportedEvent struct{}

func throttling() *apiFault {
	return &apiFault{Code: "ThrottlingException", Message: "rate exceeded", Status: http.StatusBadRequest}
}

func denied() *apiFault {
	return &apiFault{Code: codeDenied, Message: "not authorized", Status: http.StatusBadRequest}
}

func invalid() *apiFault {
	return &apiFault{Code: codeValidation, Message: "invalid statement id", Status: http.StatusBadRequest}
}

func internal() *apiFault {
	return &apiFault{Code: "InternalServerException", Message: "internal error", Status: http.StatusInternalServerError}
}

func unavailable() *apiFault {
	return &apiFault{Code: "ServiceUnavailable", Message: "try later", Status: http.StatusServiceUnavailable}
}

func newFakeRedshift(tb testing.TB, script *behaviour) *fakeRedshift {
	tb.Helper()

	fake := &fakeRedshift{script: *script, described: map[string]int{}, cancelled: map[string]int{}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			// the client gave up (its deadline): there is nothing to answer
			return
		}

		fake.handle(tb, w, r, raw)
	}))
	tb.Cleanup(srv.Close)

	fake.url = srv.URL

	return fake
}

func statementID(n int) string {
	return fmt.Sprintf("00000000-0000-0000-0000-%012d", n)
}

func (f *fakeRedshift) handle(tb testing.TB, w http.ResponseWriter, r *http.Request, raw []byte) {
	tb.Helper()

	got := &call{Target: r.Header.Get("X-Amz-Target")}
	if match := credentialScope.FindStringSubmatch(r.Header.Get("Authorization")); match != nil {
		got.KeyID, got.Region = match[1], match[2]
	}

	var reply any

	f.mu.Lock()

	switch got.Target {
	case targetBatch:
		failOn(tb, json.Unmarshal(raw, &got.Batch, jsonkit.Lenient()))

		reply = f.batch(w)
	case targetDescribe:
		var req describeRequest

		failOn(tb, json.Unmarshal(raw, &req, jsonkit.Lenient()))

		got.ID, got.WaitSeconds = req.ID, req.WaitSeconds
		reply = f.describe(w, req.ID)
	case targetCancel:
		var req describeRequest

		failOn(tb, json.Unmarshal(raw, &req, jsonkit.Lenient()))

		got.ID = req.ID
		reply = f.cancel(w, req.ID)
	default:
		assert.Failf(tb, "unexpected target", "target %q", got.Target)
	}

	f.seen = append(f.seen, got)
	longPoll := got.Target == targetDescribe && f.script.longPoll
	onDescribe := f.script.onDescribe
	f.mu.Unlock()

	if onDescribe != nil && got.Target == targetDescribe {
		onDescribe()
	}

	if longPoll {
		<-r.Context().Done()

		return
	}

	if reply == nil {
		return
	}

	w.Header().Set("Content-Type", "application/x-amz-json-1.1")
	failOn(tb, json.MarshalWrite(w, reply, jsonkit.Wire()))
}

func writeFault(w http.ResponseWriter, fault *apiFault) {
	w.Header().Set("Content-Type", "application/x-amz-json-1.1")
	w.Header().Set("X-Amzn-Errortype", fault.Code)
	w.WriteHeader(fault.Status)

	_, err := fmt.Fprintf(w, `{"__type":%q,"message":%q}`, fault.Code, fault.Message)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)

		return
	}
}

func (f *fakeRedshift) batch(w http.ResponseWriter) any {
	index := f.executes
	f.executes++

	if index < len(f.script.executeFaults) && f.script.executeFaults[index] != nil {
		writeFault(w, f.script.executeFaults[index])

		return nil
	}

	return map[string]string{"Id": statementID(f.executes)}
}

func (f *fakeRedshift) describe(w http.ResponseWriter, statement string) any {
	index := f.describes
	f.describes++

	if f.script.longPoll {
		return nil
	}

	if index < len(f.script.describeFaults) && f.script.describeFaults[index] != nil {
		writeFault(w, f.script.describeFaults[index])

		return nil
	}

	if f.script.describeFault != nil {
		writeFault(w, f.script.describeFault)

		return nil
	}

	status := statusFinished

	switch {
	case f.cancelled[statement] > 0 && len(f.script.afterCancel) > 0:
		status = f.script.afterCancel[min(f.cancelled[statement]-1, len(f.script.afterCancel)-1)]
		f.cancelled[statement]++
	case len(f.script.statuses) > 0:
		status = f.script.statuses[min(f.described[statement], len(f.script.statuses)-1)]
	}

	f.described[statement]++

	out := map[string]any{"Id": statement, "Status": status}
	if f.script.statusError != "" {
		out["Error"] = f.script.statusError
	}

	if f.script.subStatementError != "" {
		out["SubStatements"] = []map[string]any{{}, {"Error": f.script.subStatementError}}
	}

	return out
}

func (f *fakeRedshift) cancel(w http.ResponseWriter, statement string) any {
	f.cancelled[statement]++

	if f.script.cancelFault != nil {
		writeFault(w, f.script.cancelFault)

		return nil
	}

	return map[string]bool{"Status": true}
}

func (f *fakeRedshift) calls() []*call {
	f.mu.Lock()
	defer f.mu.Unlock()

	return append([]*call(nil), f.seen...)
}

func (f *fakeRedshift) targets() []string {
	calls := f.calls()
	targets := make([]string, 0, len(calls))

	for _, c := range calls {
		targets = append(targets, c.Target)
	}

	return targets
}

func (f *fakeRedshift) batches() []*batchRequest {
	calls := f.calls()
	batches := make([]*batchRequest, 0, len(calls))

	for _, c := range calls {
		if c.Target == targetBatch {
			batches = append(batches, &c.Batch)
		}
	}

	return batches
}

// idsOf returns the statements the calls to target were about.
func (f *fakeRedshift) idsOf(target string) []string {
	var ids []string

	for _, c := range f.calls() {
		if c.Target == target {
			ids = append(ids, c.ID)
		}
	}

	return ids
}

func clusterSettings() *settings {
	return &settings{Cluster: fixtures.MyCluster, Database: fixtures.DatabaseAnalytics}
}

func (s *settings) exporter(endpoint string) *redshiftexporter.Exporter {
	region, keyID := s.Region, s.KeyID
	if region == "" {
		region = defaultRegion
	}

	if keyID == "" {
		keyID = defaultKeyID
	}

	poll, cancel := s.Poll, s.CancelTimeout
	if poll == 0 {
		poll = shortPoll
	}

	if cancel == 0 {
		cancel = shortCancel
	}

	return &redshiftexporter.Exporter{
		AwsConfig: &aws.Config{
			Region:           region,
			BaseEndpoint:     aws.String(endpoint),
			Credentials:      credentials.NewStaticCredentialsProvider(keyID, "secret", ""),
			RetryMaxAttempts: 1,
		},
		SecretArn: s.Secret, ClusterIdentifier: s.Cluster, TableName: s.Table, DBUser: s.DBUser,
		Database: s.Database, WorkgroupName: s.Workgroup, AutoMigrate: s.AutoMigrate,
		PollInterval: poll, StatementTimeout: s.Timeout, CancelTimeout: cancel,
	}
}

func (b *batchRequest) summary() wantBatch {
	params := map[string]string{}
	for _, p := range b.Parameters {
		params[p.Name] = p.Value
	}

	return wantBatch{
		Cluster: aws.ToString(b.ClusterIdentifier), Workgroup: aws.ToString(b.WorkgroupName),
		DBUser: aws.ToString(b.DBUser), Secret: aws.ToString(b.SecretArn), Database: aws.ToString(b.Database),
		Sqls: b.Sqls, Params: params,
	}
}

// assertTransactions checks that every statement ran in a transaction and was signed as the settings say.
func assertTransactions(t *testing.T, fake *fakeRedshift, region, keyID string) {
	t.Helper()

	if region == "" {
		region = defaultRegion
	}

	if keyID == "" {
		keyID = defaultKeyID
	}

	for _, c := range fake.calls() {
		assert.Equal(t, region, c.Region, "region of %s", c.Target)
		assert.Equal(t, keyID, c.KeyID, "key of %s", c.Target)
	}

	for _, b := range fake.batches() {
		assert.Equal(t, transaction, aws.ToString(b.ExecutionMode))
	}
}

func newFeatureEvent(i int) *exporter.FeatureEvent {
	return &exporter.FeatureEvent{
		Kind:         fixtures.KindFeature,
		ContextKind:  fixtures.ContextKindUser,
		UserKey:      fmt.Sprintf("user-%d", i),
		CreationDate: 1617970547,
		Key:          fixtures.FlagKeyGeneric,
		Variation:    fixtures.VariationA,
		Value:        true,
		Version:      "v1",
		Source:       sourceServer,
		Default:      false,
		Metadata:     nil,
	}
}

func bigFeatureEvents(n, metadataBytes int) []exporter.ExportableEvent {
	events := make([]exporter.ExportableEvent, 0, n)

	for i := range n {
		event := newFeatureEvent(i)
		event.Metadata = map[string]any{"big": strings.Repeat("a", metadataBytes)}
		events = append(events, event)
	}

	return events
}

func smallTrackingEvents(n int) []exporter.ExportableEvent {
	events := make([]exporter.ExportableEvent, 0, n)
	for range n {
		events = append(events, &exporter.TrackingEvent{
			Key:               "k",
			Kind:              "",
			ContextKind:       "",
			UserKey:           "",
			CreationDate:      0,
			EvaluationContext: nil,
			TrackingDetails:   nil,
		})
	}

	return events
}

func (unsupportedEvent) GetUserKey() string { return "" }

func (unsupportedEvent) GetKey() string { return "" }

func (unsupportedEvent) GetCreationDate() int64 { return 0 }

func (unsupportedEvent) FormatInCSV(_ *template.Template) ([]byte, error) {
	return nil, nil
}

func (unsupportedEvent) FormatInJSON() ([]byte, error) { return nil, nil }

// textLogger returns a logger and the text it wrote.
func textLogger() (*slog.Logger, *bytes.Buffer) {
	var logs bytes.Buffer

	return slog.New(slog.NewTextHandler(&logs, nil)), &logs
}

// failOn reports an error of the fake: it runs in a handler goroutine, where require cannot be used.
func failOn(tb testing.TB, err error) {
	tb.Helper()

	if err != nil {
		assert.Fail(tb, "fake Data API", err.Error())
	}
}

func nopLogger() *slog.Logger { return slog.New(slog.DiscardHandler) }
