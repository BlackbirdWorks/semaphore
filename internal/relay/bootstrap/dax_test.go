package bootstrap_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

const (
	pathDAXEndpoint = "connections.ddb.daxEndpoint"
	pathDAXItemTTL  = "connections.ddb.daxItemTtl"
)

const daxHead = "version: 2\nconnections:\n  ddb: {type: dynamodb, region: us-east-1"

func TestDynamoDBDAXErrors(t *testing.T) {
	t.Parallel()

	runParseErrors(t, []parseErrorCase{
		{
			name: "an endpoint with another scheme", doc: daxHead + ", daxEndpoint: \"http://h:8111\"}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathDAXEndpoint, wantLine: 3,
		},
		{
			name: "an endpoint with no host", doc: daxHead + ", daxEndpoint: \"dax://:8111\"}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathDAXEndpoint, wantLine: 3,
		},
		{
			name: "a host with no scheme and no port", doc: daxHead + ", daxEndpoint: \"dax.internal\"}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathDAXEndpoint, wantLine: 3,
		},
		{
			name: "an endpoint with a path", doc: daxHead + ", daxEndpoint: \"dax://h:8111/x\"}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathDAXEndpoint, wantLine: 3,
		},
		{
			name:    "consistent reads are never served by DAX",
			doc:     daxHead + ", daxEndpoint: \"h:8111\", consistentRead: true}\n",
			wantErr: bootstrap.ErrNotAllowed, wantPath: "connections.ddb.consistentRead", wantLine: 3,
		},
		{
			name: "an item ttl without an endpoint", doc: daxHead + ", daxItemTtl: 5m}\n",
			wantErr: bootstrap.ErrNotAllowed, wantPath: pathDAXItemTTL, wantLine: 3,
		},
		{
			name: "an item ttl under a second", doc: daxHead + ", daxEndpoint: \"h:8111\", daxItemTtl: 500ms}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathDAXItemTTL, wantLine: 3,
		},
		{
			name: "an item ttl over a day", doc: daxHead + ", daxEndpoint: \"h:8111\", daxItemTtl: 25h}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathDAXItemTTL, wantLine: 3,
		},
	})
}

func TestDynamoDBDAX(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantTTL      *bootstrap.Duration
		name         string
		doc          string
		wantEndpoint string
	}{
		{name: "no DAX", doc: daxHead + "}\n"},
		{
			name: "a dax URL", doc: daxHead + ", daxEndpoint: \"dax://c.example:8111\"}\n",
			wantEndpoint: "dax://c.example:8111",
		},
		{
			name: "a TLS URL", doc: daxHead + ", daxEndpoint: \"daxs://c.example:9111\"}\n",
			wantEndpoint: "daxs://c.example:9111",
		},
		{
			name:         "a host and a port",
			doc:          daxHead + ", daxEndpoint: \"c.example:8111\"}\n",
			wantEndpoint: "c.example:8111",
		},
		{
			name: "an item ttl", doc: daxHead + ", daxEndpoint: \"c.example:8111\", daxItemTtl: 90s}\n",
			wantEndpoint: "c.example:8111", wantTTL: durationOf(90 * time.Second),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, options(nil, nil, false))
			require.NoError(t, err)

			conn := cfg.Connections["ddb"].Cloud.DynamoDB()
			require.NotNil(t, conn)
			assert.Equal(t, tt.wantEndpoint, conn.DAXEndpoint)
			assert.Equal(t, tt.wantTTL, conn.DAXItemTTL)
		})
	}
}

func durationOf(d time.Duration) *bootstrap.Duration {
	val := bootstrap.Duration(d)

	return &val
}

func TestDAXItemTTLBounds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		got  time.Duration
		want time.Duration
	}{
		{name: "the default is the default of DAX", got: bootstrap.DefaultDAXItemTTL, want: 5 * time.Minute},
		{name: "the least", got: bootstrap.MinDAXItemTTL, want: time.Second},
		{name: "the most", got: bootstrap.MaxDAXItemTTL, want: 24 * time.Hour},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.got)
		})
	}
}
