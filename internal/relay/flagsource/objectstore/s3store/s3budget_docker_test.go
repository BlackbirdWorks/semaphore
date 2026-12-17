//go:build docker

package s3store_test

import (
	"fmt"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/adaptermetric"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/s3store"
	"github.com/blackbirdworks/semaphore/pkgs/secret"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// s3Series reads the count of the series of the connection, an operation and the result ok.
func s3Series(t *testing.T, reg *prometheus.Registry, operation string) float64 {
	t.Helper()

	families, err := reg.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() != "semaphore_s3_requests_total" {
			continue
		}

		for _, series := range family.GetMetric() {
			labels := map[string]string{}
			for _, pair := range series.GetLabel() {
				labels[pair.GetName()] = pair.GetValue()
			}

			if labels["connection"] == s3Conn && labels["operation"] == operation &&
				labels["result"] == connection.ResultOK {
				return series.GetCounter().GetValue()
			}
		}
	}

	return 0
}

// TestS3Store_RequestBudget_Emulator: on a real S3 emulator, a pass over 1,001 keys that did not change is exactly 2
// ListObjectsV2 (1,000 keys a page) and no GetObject; one changed object adds exactly one conditional GetObject. The
// counts are read from semaphore_s3_requests_total.
func TestS3Store_RequestBudget_Emulator(t *testing.T) {
	t.Parallel()

	const keys = 1001

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "budget")

	for i := range keys {
		srv.PutObject(t, bucket, fmt.Sprintf("sets/%05d.yaml", i), []byte("x"))
	}

	reg := prometheus.NewRegistry()
	requests, err := adaptermetric.NewS3Requests(reg)
	require.NoError(t, err)

	fac := connection.New(connection.WithObserver(requests))
	require.NoError(t, fac.Set(s3Conn, &connection.S3Spec{
		Endpoint: srv.Endpoint, Region: gopherstack.Region, Bucket: bucket, PathStyle: true,
		Credentials: connection.Credentials{
			Type: connection.CredentialsStatic, AccessKeyID: secret.New(gopherstack.AccessKey),
			SecretAccessKey: secret.New(gopherstack.SecretKey),
		},
	}))

	store := s3store.New(fac, s3Conn, bucket)
	seen := map[string]known{}

	// the first pass reads every object: 2 lists, 1,001 gets
	read, err := poll(t.Context(), store, seen)
	require.NoError(t, err)
	require.Len(t, read, keys)
	assert.InDelta(t, 2, s3Series(t, reg, connection.OperationList), 0)
	assert.InDelta(t, keys, s3Series(t, reg, connection.OperationGet), 0)

	// unchanged pass: exactly the 2 listing pages
	read, err = poll(t.Context(), store, seen)
	require.NoError(t, err)
	assert.Empty(t, read)
	assert.InDelta(t, 4, s3Series(t, reg, connection.OperationList), 0)
	assert.InDelta(t, keys, s3Series(t, reg, connection.OperationGet), 0, "no read in an unchanged pass")

	// one object changed: 2 lists and exactly one read
	srv.PutObject(t, bucket, "sets/00500.yaml", []byte("changed"))

	read, err = poll(t.Context(), store, seen)
	require.NoError(t, err)
	assert.Equal(t, []string{"sets/00500.yaml"}, read)
	assert.InDelta(t, 6, s3Series(t, reg, connection.OperationList), 0)
	assert.InDelta(t, keys+1, s3Series(t, reg, connection.OperationGet), 0)
}
