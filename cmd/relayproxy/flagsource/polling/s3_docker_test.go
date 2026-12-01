//go:build docker

package polling_test

import (
	"bytes"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/polling"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

func s3Spec(endpoint, bucket string) *connection.S3Spec {
	return &connection.S3Spec{
		Endpoint: endpoint, Region: gopherstack.Region, Bucket: bucket, PathStyle: true,
		Credentials: connection.Credentials{
			Type: connection.CredentialsStatic, AccessKeyID: connection.NewSecret(gopherstack.AccessKey),
			SecretAccessKey: connection.NewSecret(gopherstack.SecretKey),
		},
	}
}

// Two connections on two emulators, with a bucket of the same name: the flag set file is on the first, the flag file
// it names is on the second connection. Each store also holds, under the key of the file that lives on the other, other
// bytes of the same length, so a file read from the wrong store is told by its bytes. The pages of the listing, the
// marker and the conditional read go through the real S3 client.
func TestSource_Poll_S3SecondConnectionWithTheSameBucketName(t *testing.T) {
	t.Parallel()

	srvControl := gopherstack.Connect(t)

	srvObjects, err := gopherstack.StartIsolated(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, srvObjects.Terminate()) })

	require.NotEqual(t, srvControl.Endpoint, srvObjects.Endpoint, "two distinct emulators")

	bucket := srvControl.CreateBucket(t, "poll")
	_, err = srvObjects.S3Client(t).CreateBucket(t.Context(), &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)

	real, decoy := flagFile(1), string(bytes.Repeat([]byte("x"), len(flagFile(1))))

	srvControl.PutObject(t, bucket, setsPrefix+"a.yaml", []byte("flags:\n  - {connection: objs, key: flags/a.yaml}\n"))
	srvControl.PutObject(t, bucket, "flags/a.yaml", []byte(decoy))
	srvObjects.PutObject(t, bucket, "flags/a.yaml", []byte(real))

	fac := connection.New()
	require.NoError(t, fac.Replace(map[string]connection.Spec{
		"ctl": s3Spec(srvControl.Endpoint, bucket), "objs": s3Spec(srvObjects.Endpoint, bucket),
	}))

	ctl := manifestreader.NewS3Store(fac, "ctl", bucket)
	objs := manifestreader.NewS3Store(fac, "objs", bucket)

	src, err := polling.New(&polling.Config{
		Backends: map[string]polling.Backend{
			"ctl": {Store: ctl, Lister: ctl}, "objs": {Store: objs, Lister: objs},
		},
		Sources: []polling.SourceSpec{{Connection: "ctl", Prefix: setsPrefix}},
	})
	require.NoError(t, err)

	events, err := pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))
	require.Len(t, events[0].Files, 1)

	assert.Equal(t, flagsource.Ref{Connection: "objs", Key: "flags/a.yaml"}, events[0].Files[0].Ref)
	assert.Equal(t, real, string(events[0].Files[0].Bytes), "from the second connection, not the decoy of the first")

	// a quiet pass: the flag set file is not read again, and the flag file is asked for with its tag
	events, err = pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, []flagsource.Kind{flagsource.KindPass}, kinds(events))
}
