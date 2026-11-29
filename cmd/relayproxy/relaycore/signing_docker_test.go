//go:build docker

package relaycore_test

import (
	"testing"

	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// The signing scenario on a gopherstack bucket.
func TestE2E_S3StoreSigned(t *testing.T) {
	t.Parallel()

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "relaycore-signed")

	first, firstPub := signingKey(t, "first", 1)
	second, secondPub := signingKey(t, "second", 2)

	doc := "version: 2\nconnections:\n  " + connName + ":\n    type: s3\n    endpoint: " + srv.Endpoint +
		"\n    region: " + gopherstack.Region + "\n    bucket: " + bucket + "\n    pathStyle: true\n" +
		"    credentials:\n      type: static\n      accessKeyId: {fromEnv: AK}\n" +
		"      secretAccessKey: {fromEnv: SK}\n" + controlDoc(connName, "")

	runSigningScenario(t, func(key string, data []byte) { srv.PutObject(t, bucket, key, data) },
		signedDocFor(doc, firstPub, secondPub),
		map[string]string{"AK": gopherstack.AccessKey, "SK": gopherstack.SecretKey}, first, second)
}
