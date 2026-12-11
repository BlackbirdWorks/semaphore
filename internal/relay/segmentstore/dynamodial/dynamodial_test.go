package dynamodial_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dynamodial"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamosegment"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	connName   = "ddb"
	segName    = "vip"
	memberID   = "alice"
	setSK      = "set"
	memberSK   = "m"
	flagsTable = "semaphore_flags"
	ownTable   = "own_table"
	keysPK     = "s1#vip#alice"
	setPK      = "s1#vip"
)

var errNoClient = errors.New("no client for the connection")

// recorder is an HTTP client for the DynamoDB client: it records the body of each request and answers with an empty
// result, so the test sees what the provider sent through the client that the factory gave.
type recorder struct {
	bodies [][]byte
	mu     sync.Mutex
}

func (r *recorder) Do(req *http.Request) (*http.Response, error) {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, fmt.Errorf("read the request: %w", err)
	}

	r.mu.Lock()
	r.bodies = append(r.bodies, body)
	r.mu.Unlock()

	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": {"application/x-amz-json-1.0"}},
		Body:       io.NopCloser(bytes.NewReader([]byte(`{"Responses":{},"UnprocessedKeys":{}}`))),
		Request:    req,
	}, nil
}

func (r *recorder) requests() [][]byte {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([][]byte(nil), r.bodies...)
}

// keyOf is what the one BatchGetItem request asked for: the table, the partition key, the sort key and the read mode.
type keyOf struct {
	Table      string
	PK         string
	SK         string
	Consistent bool
}

func (r *recorder) asked(t *testing.T) keyOf {
	t.Helper()

	reqs := r.requests()
	require.Len(t, reqs, 1)

	var doc struct {
		RequestItems map[string]struct {
			Keys []map[string]struct {
				S string
			}
			ConsistentRead bool
		}
	}

	require.NoError(t, json.Unmarshal(reqs[0], &doc, jsonkit.Lenient()))
	require.Len(t, doc.RequestItems, 1)

	for table, items := range doc.RequestItems {
		require.Len(t, items.Keys, 1)

		return keyOf{
			Table: table, PK: items.Keys[0]["pk"].S, SK: items.Keys[0]["sk"].S, Consistent: items.ConsistentRead,
		}
	}

	return keyOf{}
}

// clients gives the DynamoDB client of the factory.
type clients struct {
	client   *dynamodb.Client
	accel    *dynamodb.Client
	err      error
	daxErr   error
	names    []string
	daxNames []string
	mu       sync.Mutex
}

func (c *clients) DAX(_ context.Context, name string) (*dynamodb.Client, error) {
	c.mu.Lock()
	c.daxNames = append(c.daxNames, name)
	c.mu.Unlock()

	return c.accel, c.daxErr
}

func (c *clients) DynamoDB(_ context.Context, name string) (*dynamodb.Client, error) {
	c.mu.Lock()
	c.names = append(c.names, name)
	c.mu.Unlock()

	return c.client, c.err
}

func newClient(rec *recorder) *dynamodb.Client {
	return dynamodb.New(dynamodb.Options{
		Region:           "us-east-1",
		BaseEndpoint:     aws.String("http://dynamodb.test"),
		HTTPClient:       rec,
		Credentials:      aws.AnonymousCredentials{},
		RetryMaxAttempts: 1,
	})
}

func ddbConn(t *testing.T, body string) *bootstrap.Connection {
	t.Helper()

	cfg, err := bootstrap.Parse(
		[]byte("version: 2\nconnections:\n  ddb: {type: dynamodb, region: us-east-1"+body+"}\n"), nil,
		bootstrap.LoadOptions{},
	)
	require.NoError(t, err)

	conn := cfg.Connections[connName]

	return &conn
}

// planOf is the plan of the kind for the connection.
func planOf(t *testing.T, kind dynamodial.Kind[*dynamodb.Client], conn *bootstrap.Connection) segmentstore.Plan {
	t.Helper()

	plan := kind.Plan(conn, &segmentstore.Env{Connection: connName})
	require.NotNil(t, plan.Dial)

	return plan
}

// bindOne is the binding of one definition on a connection that has the client of the recorder.
func bindOne(
	t *testing.T, rec *recorder, body string, def *segmentruntime.BoundDefinition,
) *segmentruntime.Binding {
	t.Helper()

	plan := planOf(t, dynamodial.New[*dynamodb.Client](&clients{client: newClient(rec)}), ddbConn(t, body))

	handle, err := plan.Dial(t.Context())
	require.NoError(t, err)

	bind, err := handle.Bind(segment.MissingNotMember, []segmentruntime.BoundDefinition{*def})
	require.NoError(t, err)

	return bind
}

func contains(t *testing.T, bind *segmentruntime.Binding) {
	t.Helper()

	lookups := []segment.Lookup{{Segment: segName, ID: memberID}}
	require.NoError(t, bind.Provider.Contains(t.Context(), lookups))
	assert.Equal(t, segment.NotMember, lookups[0].State)
}

func TestKind_TypeAndCapabilities(t *testing.T) {
	t.Parallel()

	kind := dynamodial.New[*dynamodb.Client](&clients{})

	assert.Equal(t, bootstrap.TypeDynamoDB, kind.Type())
	assert.Equal(t, dynamosegment.Capabilities(), kind.Capabilities())
	assert.True(t, kind.Capabilities().RefusesKey)
}

func TestKind_Plan(t *testing.T) {
	t.Parallel()

	tests := []struct {
		clients  dynamodial.Provider[*dynamodb.Client]
		conn     *bootstrap.Connection
		name     string
		wantDial bool
	}{
		{name: "a dynamodb connection with clients", clients: &clients{}, conn: ddbConn(t, ""), wantDial: true},
		{name: "no provider of clients", clients: nil, conn: ddbConn(t, ""), wantDial: false},
		{name: "a connection of another kind", clients: &clients{}, conn: &bootstrap.Connection{}, wantDial: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			plan := dynamodial.New[*dynamodb.Client](tt.clients).Plan(tt.conn, &segmentstore.Env{Connection: connName})

			assert.Equal(t, tt.wantDial, plan.Dial != nil)
		})
	}
}

func TestKind_Dial(t *testing.T) {
	t.Parallel()

	t.Run("the client of the factory, asked by the name of the connection", func(t *testing.T) {
		t.Parallel()

		rec := &recorder{}
		fac := &clients{client: newClient(rec)}

		plan := planOf(t, dynamodial.New[*dynamodb.Client](fac), ddbConn(t, ""))

		handle, err := plan.Dial(t.Context())
		require.NoError(t, err)

		bind, err := handle.Bind(segment.MissingNotMember, []segmentruntime.BoundDefinition{{Name: segName}})
		require.NoError(t, err)

		contains(t, bind)
		assert.Equal(t, []string{connName}, fac.names)
		assert.Len(t, rec.requests(), 1)
		require.NoError(t, handle.Close())
	})

	t.Run("a failure of the factory", func(t *testing.T) {
		t.Parallel()

		fac := &clients{err: errNoClient}
		plan := dynamodial.New[*dynamodb.Client](fac).Plan(ddbConn(t, ""), &segmentstore.Env{Connection: connName})

		handle, err := plan.Dial(t.Context())

		require.ErrorIs(t, err, errNoClient)
		assert.Nil(t, handle)
	})
}

func TestHandle_Bind(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		body string
		def  segmentruntime.BoundDefinition
		want keyOf
	}{
		{
			name: "a lookup segment is read by its member key",
			def:  segmentruntime.BoundDefinition{Name: segName, Mode: segment.ModeLookup},
			want: keyOf{Table: flagsTable, PK: keysPK, SK: memberSK},
		},
		{
			name: "no mode is a snapshot segment",
			def:  segmentruntime.BoundDefinition{Name: segName},
			want: keyOf{Table: flagsTable, PK: setPK, SK: setSK},
		},
		{
			name: "a snapshot segment is read as a set",
			def:  segmentruntime.BoundDefinition{Name: segName, Mode: segment.ModeSnapshot},
			want: keyOf{Table: flagsTable, PK: setPK, SK: setSK},
		},
		{
			name: "a lookup segment with the set layout",
			def:  segmentruntime.BoundDefinition{Name: segName, Mode: segment.ModeLookup, Layout: segment.LayoutSet},
			want: keyOf{Table: flagsTable, PK: setPK, SK: setSK},
		},
		{
			name: "the table of the connection",
			body: ", table: " + ownTable,
			def:  segmentruntime.BoundDefinition{Name: segName, Mode: segment.ModeLookup},
			want: keyOf{Table: ownTable, PK: keysPK, SK: memberSK},
		},
		{
			name: "consistent reads",
			body: ", consistentRead: true",
			def:  segmentruntime.BoundDefinition{Name: segName, Mode: segment.ModeLookup},
			want: keyOf{Table: flagsTable, PK: keysPK, SK: memberSK, Consistent: true},
		},
		{
			name: "a request timeout",
			body: ", timeouts: {request: 3s}",
			def:  segmentruntime.BoundDefinition{Name: segName, Mode: segment.ModeLookup},
			want: keyOf{Table: flagsTable, PK: keysPK, SK: memberSK},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := &recorder{}
			bind := bindOne(t, rec, tt.body, &tt.def)

			contains(t, bind)
			assert.Equal(t, tt.want, rec.asked(t))
		})
	}
}

func TestHandle_BindBehaviours(t *testing.T) {
	t.Parallel()

	bind := bindOne(t, &recorder{}, "", &segmentruntime.BoundDefinition{Name: segName, VersionKey: "ver"})

	assert.NotNil(t, bind.Provider)
	assert.NotNil(t, bind.Source)
	assert.NotNil(t, bind.Versioner)
	assert.NotNil(t, bind.Sizer)
	assert.NotNil(t, bind.Meta)
	assert.Equal(t, segment.LayoutKeys, bind.LookupLayout)
}

func TestHandle_BindRefusesAnInvalidSegment(t *testing.T) {
	t.Parallel()

	plan := planOf(t, dynamodial.New[*dynamodb.Client](&clients{client: newClient(&recorder{})}), ddbConn(t, ""))

	handle, err := plan.Dial(t.Context())
	require.NoError(t, err)

	tests := []struct {
		name string
		def  segmentruntime.BoundDefinition
	}{
		{name: "a name with a separator", def: segmentruntime.BoundDefinition{Name: "a#b"}},
		{name: "a layout that does not exist", def: segmentruntime.BoundDefinition{Name: segName, Layout: "rows"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			bind, bindErr := handle.Bind(segment.MissingNotMember, []segmentruntime.BoundDefinition{tt.def})

			require.ErrorIs(t, bindErr, dynamosegment.ErrInvalidOptions)
			assert.Nil(t, bind)
		})
	}
}

func TestHandle_SnapshotOfAKeysSegmentIsRefused(t *testing.T) {
	t.Parallel()

	bind := bindOne(t, &recorder{}, "", &segmentruntime.BoundDefinition{
		Name: segName, Mode: segment.ModeSnapshot, Layout: segment.LayoutKeys,
	})

	var got error

	for _, err := range bind.Source.Members(t.Context(), segName) {
		got = err

		break
	}

	require.ErrorIs(t, got, dynamosegment.ErrSnapshotLayout)
}

// hangDoer is an HTTP client whose requests end only with their context.
type hangDoer struct{}

func (hangDoer) Do(req *http.Request) (*http.Response, error) {
	<-req.Context().Done()

	return nil, fmt.Errorf("request ended: %w", req.Context().Err())
}

// The lookups are bound by the lookupTimeout of the connection (100ms unset), as on Valkey, and end as a timeout.
func TestHandle_LookupTimeout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		body string
		want time.Duration
	}{
		{name: "unset", want: 100 * time.Millisecond},
		{name: "set", body: ", lookupTimeout: 40ms", want: 40 * time.Millisecond},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				client := dynamodb.New(dynamodb.Options{
					Region: "us-east-1", BaseEndpoint: aws.String("http://dynamodb.test"), HTTPClient: hangDoer{},
					Credentials: aws.AnonymousCredentials{}, RetryMaxAttempts: 1,
				})
				plan := planOf(t, dynamodial.New[*dynamodb.Client](&clients{client: client}), ddbConn(t, tt.body))

				handle, err := plan.Dial(t.Context())
				require.NoError(t, err)

				bind, err := handle.Bind(
					segment.MissingNotMember,
					[]segmentruntime.BoundDefinition{{Name: segName, Mode: segment.ModeLookup}},
				)
				require.NoError(t, err)

				started := time.Now()
				lookups := []segment.Lookup{{Segment: segName, ID: memberID}}
				err = bind.Provider.Contains(context.Background(), lookups)

				require.ErrorIs(t, err, dynamosegment.ErrTimeout)
				assert.Equal(t, tt.want, time.Since(started))
				assert.Equal(t, segment.Unknown, lookups[0].State)
			})
		})
	}
}

func TestKind_Dial_DAX(t *testing.T) {
	t.Parallel()

	const daxBody = ", daxEndpoint: \"dax://cluster.test:8111\""

	tests := []struct {
		daxErr        error
		wantDialError error
		name          string
		body          string
		def           segmentruntime.BoundDefinition
		wantDaxNames  []string
		wantPlain     int
		wantAccel     int
	}{
		{
			name: "no daxEndpoint: the cluster is never asked", body: "",
			def:       segmentruntime.BoundDefinition{Name: segName, Mode: segment.ModeLookup},
			wantPlain: 1,
		},
		{
			name: "a lookup of a segment with no version goes through the cluster", body: daxBody,
			def:       segmentruntime.BoundDefinition{Name: segName, Mode: segment.ModeLookup},
			wantAccel: 1, wantDaxNames: []string{connName},
		},
		{
			name: "a lookup of a segment that follows a version not read yet reads the table", body: daxBody,
			def: segmentruntime.BoundDefinition{
				Name: segName, Mode: segment.ModeLookup, MetaVersion: true,
			},
			wantPlain: 1, wantDaxNames: []string{connName},
		},
		{
			name: "a lookup segment that declares no version follows the metadata of its writer: the table until read",
			body: daxBody,
			def: segmentruntime.BoundDefinition{
				Name: segName, Mode: segment.ModeLookup, NoVersion: true,
			},
			wantPlain: 1, wantDaxNames: []string{connName},
		},
		{
			name: "without daxEndpoint a segment that declares no version does not follow the metadata", body: "",
			def: segmentruntime.BoundDefinition{
				Name: segName, Mode: segment.ModeLookup, NoVersion: true,
			},
			wantPlain: 1,
		},
		{
			name: "the cluster cannot be built", body: daxBody, daxErr: errNoClient,
			def:           segmentruntime.BoundDefinition{Name: segName, Mode: segment.ModeLookup},
			wantDaxNames:  []string{connName},
			wantDialError: errNoClient,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			plainRec, accelRec := &recorder{}, &recorder{}
			fac := &clients{client: newClient(plainRec), accel: newClient(accelRec), daxErr: tt.daxErr}
			plan := planOf(t, dynamodial.New[*dynamodb.Client](fac), ddbConn(t, tt.body))

			handle, err := plan.Dial(t.Context())
			if tt.wantDialError != nil {
				require.ErrorIs(t, err, tt.wantDialError)
				assert.Equal(t, tt.wantDaxNames, fac.daxNames)

				return
			}

			require.NoError(t, err)

			bind, err := handle.Bind(segment.MissingNotMember, []segmentruntime.BoundDefinition{tt.def})
			require.NoError(t, err)

			contains(t, bind)
			assert.Len(t, plainRec.requests(), tt.wantPlain)
			assert.Len(t, accelRec.requests(), tt.wantAccel)
			assert.Equal(t, tt.wantDaxNames, fac.daxNames)
		})
	}
}

// The plan tells what /info and the metrics show: whether the connection has a cluster, its state, and that the
// metadata is read for the segments that have no cache of the relay.
func TestKind_Plan_Accelerator(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name               string
		body               string
		wantStatus         segment.AcceleratorStatus
		wantNoAccelerator  bool
		wantMetaForUncache bool
	}{
		{name: "no daxEndpoint", body: "", wantNoAccelerator: true},
		{
			name: "a daxEndpoint", body: ", daxEndpoint: \"dax://cluster.test:8111\"",
			wantStatus:         segment.AcceleratorStatus{Configured: true, State: segment.AcceleratorIdle},
			wantMetaForUncache: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			plan := planOf(t, dynamodial.New[*dynamodb.Client](&clients{}), ddbConn(t, tt.body))

			assert.Equal(t, tt.wantMetaForUncache, plan.MetaForUncached)

			if tt.wantNoAccelerator {
				assert.Nil(t, plan.Accelerator, "a connection without daxEndpoint has no accelerator to report")

				return
			}

			require.NotNil(t, plan.Accelerator)
			assert.Equal(t, tt.wantStatus, plan.Accelerator())
		})
	}
}

// The wait of a lookup for the first dial is the lookupTimeout of the connection.
func TestKind_Plan_LookupBound(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		body string
		want time.Duration
	}{
		{name: "the default", body: "", want: 100 * time.Millisecond},
		{name: "a lookupTimeout", body: ", lookupTimeout: 40ms", want: 40 * time.Millisecond},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			plan := planOf(t, dynamodial.New[*dynamodb.Client](&clients{}), ddbConn(t, tt.body))

			assert.Equal(t, tt.want, plan.LookupBound)
		})
	}
}
