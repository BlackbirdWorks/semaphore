package s3publish_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane/s3publish"
)

// TestPublisher_NoChangePublishDoesNotSignChosenFields: a manifest that lists exactly the objects of the publication
// but carries a generation and a creation time that someone else chose is not "what this publisher writes": those
// fields come from the store, so signing it would give a store writer a signed manifest of a generation they chose.
func TestPublisher_NoChangePublishDoesNotSignChosenFields(t *testing.T) {
	t.Parallel()

	signer, verifier := signKeys(t)
	created := time.Date(2001, 2, 3, 4, 5, 6, 0, time.UTC)

	fake := newFake()
	unsigned := newPublisher(t, fake, nil)

	_, err := unsigned.Publish(t.Context(), s3publish.Request{
		Objects: standardObjects(t, "b"), Generation: plantedGeneration, CreatedAt: &created,
	})
	require.NoError(t, err)

	planted := mustBody(t, fake, manifestKey)

	pub := newPublisher(t, fake, func(c *s3publish.Config) { c.Signer = signer })

	res, err := pub.Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "b")})
	require.NoError(t, err)
	assert.False(t, res.Changed)
	assert.Empty(t, signedAnywhere(fake, verifier, planted))
	assert.NotEmpty(t, res.Warnings)
}
