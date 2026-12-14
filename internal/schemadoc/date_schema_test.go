package schemadoc_test

import (
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/schemadoc"
)

// A date is a string with the pattern that the reader of dates accepts, and no date-time format that would make an
// editor refuse a date without a zone; any other type is left to the reflector.
func TestDateSchema(t *testing.T) {
	t.Parallel()

	got := schemadoc.DateSchema(reflect.TypeFor[flagspec.UTCTime]())
	require.NotNil(t, got)
	assert.Equal(t, "string", got.Type)
	assert.Equal(t, flagspec.DatePattern, got.Pattern)
	assert.Empty(t, got.Format)

	assert.Nil(t, schemadoc.DateSchema(reflect.TypeFor[time.Time]()))
}
