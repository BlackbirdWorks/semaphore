package dynamodial_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"sync"
	"testing"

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
		return nil, err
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
	client *dynamodb.Client
	err    error
	names  []string
	mu     sync.Mutex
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

func dial(t *testing.T, kind dynamodial.Kind, conn *bootstrap.Connection) segmentstore.Handle {
	t.Helper()

	plan := kind.Plan(conn, &segmentstore.Env{Connection: connName})
	require.NotNil(t, plan.Dial)

	handle, err := plan.Dial(t.Context())
	require.NoError(t, err)

	return handle
}

func contains(t *testing.T, bind *segmentruntime.Binding) {
	t.Helper()

	lookups := []segment.Lookup{{Segment: segName, ID: memberID}}
	require.NoError(t, bind.Provider.Contains(t.Context(), lookups))
	assert.Equal(t, segment.NotMember, lookups[0].State)
}

func TestKind_TypeAndCapabilities(t *testing.T) {
	t.Parallel()

	kind := dynamodial.New(&clients{})

	assert.Equal(t, bootstrap.TypeDynamoDB, kind.Type())
	assert.Equal(t, dynamosegment.Capabilities(), kind.Capabilities())
	assert.True(t, kind.Capabilities().RefusesKey)
}

func TestKind_Plan(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		clients  dynamodial.Provider
		conn     *bootstrap.Connection
		wantDial bool
	}{
		{name: "a dynamodb connection with clients", clients: &clients{}, conn: ddbConn(t, ""), wantDial: true},
		{name: "no provider of clients", clients: nil, conn: ddbConn(t, ""), wantDial: false},
		{name: "a connection of another kind", clients: &clients{}, conn: &bootstrap.Connection{}, wantDial: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			plan := dynamodial.New(tt.clients).Plan(tt.conn, &segmentstore.Env{Connection: connName})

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

		handle := dial(t, dynamodial.New(fac), ddbConn(t, ""))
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
		plan := dynamodial.New(fac).Plan(ddbConn(t, ""), &segmentstore.Env{Connection: connName})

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
			want: keyOf{Table: flagsTable, PK: "s1#vip#alice", SK: memberSK},
		},
		{
			name: "no mode is a snapshot segment",
			def:  segmentruntime.BoundDefinition{Name: segName},
			want: keyOf{Table: flagsTable, PK: "s1#vip", SK: setSK},
		},
		{
			name: "a snapshot segment is read as a set",
			def:  segmentruntime.BoundDefinition{Name: segName, Mode: segment.ModeSnapshot},
			want: keyOf{Table: flagsTable, PK: "s1#vip", SK: setSK},
		},
		{
			name: "a lookup segment with the set layout",
			def:  segmentruntime.BoundDefinition{Name: segName, Mode: segment.ModeLookup, Layout: segment.LayoutSet},
			want: keyOf{Table: flagsTable, PK: "s1#vip", SK: setSK},
		},
		{
			name: "the table of the connection",
			body: ", table: " + ownTable,
			def:  segmentruntime.BoundDefinition{Name: segName, Mode: segment.ModeLookup},
			want: keyOf{Table: ownTable, PK: "s1#vip#alice", SK: memberSK},
		},
		{
			name: "consistent reads",
			body: ", consistentRead: true",
			def:  segmentruntime.BoundDefinition{Name: segName, Mode: segment.ModeLookup},
			want: keyOf{Table: flagsTable, PK: "s1#vip#alice", SK: memberSK, Consistent: true},
		},
		{
			name: "a request timeout",
			body: ", timeouts: {request: 3s}",
			def:  segmentruntime.BoundDefinition{Name: segName, Mode: segment.ModeLookup},
			want: keyOf{Table: flagsTable, PK: "s1#vip#alice", SK: memberSK},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := &recorder{}
			handle := dial(t, dynamodial.New(&clients{client: newClient(rec)}), ddbConn(t, tt.body))

			bind, err := handle.Bind(segment.MissingNotMember, []segmentruntime.BoundDefinition{tt.def})
			require.NoError(t, err)

			contains(t, bind)
			assert.Equal(t, tt.want, rec.asked(t))
		})
	}
}

func TestHandle_BindBehaviours(t *testing.T) {
	t.Parallel()

	rec := &recorder{}
	handle := dial(t, dynamodial.New(&clients{client: newClient(rec)}), ddbConn(t, ""))

	bind, err := handle.Bind(segment.MissingUnknown, []segmentruntime.BoundDefinition{
		{Name: segName, VersionKey: "ver", MetaVersion: false},
	})
	require.NoError(t, err)

	assert.NotNil(t, bind.Provider)
	assert.NotNil(t, bind.Source)
	assert.NotNil(t, bind.Versioner)
	assert.NotNil(t, bind.Sizer)
	assert.NotNil(t, bind.Meta)
}

func TestHandle_BindRefusesAnInvalidSegment(t *testing.T) {
	t.Parallel()

	handle := dial(t, dynamodial.New(&clients{client: newClient(&recorder{})}), ddbConn(t, ""))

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

			bind, err := handle.Bind(segment.MissingNotMember, []segmentruntime.BoundDefinition{tt.def})

			require.ErrorIs(t, err, dynamosegment.ErrInvalidOptions)
			assert.Nil(t, bind)
		})
	}
}

func TestHandle_SnapshotOfAKeysSegmentIsRefused(t *testing.T) {
	t.Parallel()

	handle := dial(t, dynamodial.New(&clients{client: newClient(&recorder{})}), ddbConn(t, ""))

	bind, err := handle.Bind(segment.MissingNotMember, []segmentruntime.BoundDefinition{
		{Name: segName, Mode: segment.ModeSnapshot, Layout: segment.LayoutKeys},
	})
	require.NoError(t, err)

	var got error

	for _, err := range bind.Source.Members(t.Context(), segName) {
		got = err

		break
	}

	require.ErrorIs(t, got, dynamosegment.ErrSnapshotLayout)
}
