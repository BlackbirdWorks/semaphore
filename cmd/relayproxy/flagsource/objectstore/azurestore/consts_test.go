package azurestore_test

import (
	"github.com/blackbirdworks/semaphore/testhelpers/cloudfake"
)

const (
	gcsBucket      = cloudfake.GCSBucket
	azAccount      = cloudfake.AzureAccount
	azContainer    = cloudfake.AzureContainer
	nameGCS        = "gcs"
	nameAzure      = "azure"
	keyYAML        = "m.yaml"
	keyUnclean     = "a//b"
	bodyABC        = "abc"
	loopback       = "http://127.0.0.1:1/"
	hdrContentType = "Content-Type"
)

func azKey() string { return cloudfake.AzureKey() }
