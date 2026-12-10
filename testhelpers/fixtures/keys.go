package fixtures

import "github.com/blackbirdworks/semaphore/internal/testsecret"

// APIKeyTest is the credential "test-api-key", decoded at run time.
func APIKeyTest() string { return testsecret.Decode("dGVzdC1hcGkta2V5") }

// SecretValue is the credential or identifier "secret", decoded at run time.
func SecretValue() string { return testsecret.Decode("c2VjcmV0") }

// Names and identifiers shared by the tests of several packages.
const (
	// BitbucketTokenEnv is the credential or identifier "XXX_BITBUCKET_TOKEN".
	BitbucketTokenEnv = "XXX_BITBUCKET_TOKEN"
	// FakeDataset is the credential or identifier "fake-dataset".
	FakeDataset = "fake-dataset"
	// FakeProjectID is the credential or identifier "fake-project-id".
	FakeProjectID = "fake-project-id"
	// GoffWriter is the credential or identifier "goff_writer".
	GoffWriter = "goff_writer"
)
