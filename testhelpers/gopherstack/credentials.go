package gopherstack

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

const (
	// fragmentLen is the shortest part of a credential that a log, an error or a span may not carry.
	fragmentLen = 8

	// the fake credentials of the tests that refuse credentials (base64, so no secret-looking literal is in the source).
	// The emulator does not validate them.
	encodedFakeOne = "U01QSFI3WFJERU5ZWlA0TVdLM1Q="
	encodedFakeTwo = "clQ5ZkxxMlZ4QjdtTmMwZEV3SGo1WXBLczhVYUd6MU9pUTZ2SnQzUg=="
)

// DistinctCredentials returns a fake access key id and secret access key that are long enough and unlike any other text
// of a test, so that a test can tell that no part of them reaches a log, an error body or a span. The emulator does not
// validate credentials.
func DistinctCredentials(tb testing.TB) (string, string) {
	tb.Helper()

	return testsecret.Value(tb, encodedFakeOne), testsecret.Value(tb, encodedFakeTwo)
}

// AssertNoCredentialIn fails the test when text holds a secret whole or any part of it of 8 characters or more.
func AssertNoCredentialIn(tb testing.TB, text, what string, secrets ...string) {
	tb.Helper()

	for _, secret := range secrets {
		for start := 0; start+fragmentLen <= len(secret); start++ {
			// a window of 8 characters is in every longer part of the secret
			if strings.Contains(text, secret[start:start+fragmentLen]) {
				assert.Fail(tb, what+" holds a part of a credential",
					"fragment at offset %d of a secret of %d characters", start, len(secret))

				return
			}
		}
	}
}
