package err_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	cmderr "github.com/blackbirdworks/semaphore/cmdhelpers/err"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	bucket                       = "bucket"
	bucketName                   = "bucketName"
	invalidRetrieverNoBucket     = `invalid retriever: no "bucket" property found for kind "s3"`
	invalidRetrieverNoBucketName = `invalid retriever: no "bucket-name" property found for kind "s3"`
)

func TestRetrieverConfError_Error(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		property string
		kind     string
		expected string
	}{
		{
			name:     "simple property and kind",
			property: bucket,
			kind:     "s3",
			expected: invalidRetrieverNoBucket,
		},
		{
			name:     "camelCase property - not converted",
			property: bucketName,
			kind:     "s3",
			expected: `invalid retriever: no "bucketName" property found for kind "s3"`,
		},
		{
			name:     "multiple words in camelCase",
			property: "someLongPropertyName",
			kind:     fixtures.KindHTTP,
			expected: `invalid retriever: no "someLongPropertyName" property found for kind "http"`,
		},
		{
			name:     "empty property and kind",
			property: "",
			kind:     "",
			expected: `invalid retriever: no "" property found for kind ""`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := cmderr.NewRetrieverConfError(tt.property, tt.kind)
			got := err.Error()
			assert.Equal(t, tt.expected, got, "Error() message should match expected format")
		})
	}
}

func TestRetrieverConfError_CliErrorMessage(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		property string
		kind     string
		expected string
	}{
		{
			name:     "simple lowercase property",
			property: bucket,
			kind:     "s3",
			expected: invalidRetrieverNoBucket,
		},
		{
			name:     "camelCase to kebab-case",
			property: bucketName,
			kind:     "s3",
			expected: invalidRetrieverNoBucketName,
		},
		{
			name:     "multiple camelCase words",
			property: "someLongPropertyName",
			kind:     fixtures.KindHTTP,
			expected: `invalid retriever: no "some-long-property-name" property found for kind "http"`,
		},
		{
			name:     "single uppercase letter",
			property: "a",
			kind:     fixtures.PlaceholderTest,
			expected: `invalid retriever: no "a" property found for kind "test"`,
		},
		{
			name:     "uppercase property",
			property: "BUCKET",
			kind:     "s3",
			expected: invalidRetrieverNoBucket,
		},
		{
			name:     "mixed case with numbers",
			property: "bucket1Name",
			kind:     "s3",
			expected: `invalid retriever: no "bucket1-name" property found for kind "s3"`,
		},
		{
			name:     "already kebab-case",
			property: "bucket-name",
			kind:     "s3",
			expected: invalidRetrieverNoBucketName,
		},
		{
			name:     "starts with uppercase",
			property: "BucketName",
			kind:     "s3",
			expected: invalidRetrieverNoBucketName,
		},
		{
			name:     "consecutive uppercase letters",
			property: "HTTPSEndpoint",
			kind:     fixtures.KindHTTP,
			expected: `invalid retriever: no "httpsendpoint" property found for kind "http"`,
		},
		{
			name:     "empty property and kind",
			property: "",
			kind:     "",
			expected: `invalid retriever: no "" property found for kind ""`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := cmderr.NewRetrieverConfError(tt.property, tt.kind)
			got := err.CliErrorMessage()
			assert.Equal(t, tt.expected, got, "CliErrorMessage() should convert camelCase to kebab-case")
		})
	}
}

func TestRetrieverConfError_ImplementsError(t *testing.T) {
	t.Parallel()

	var got error = cmderr.NewRetrieverConfError(fixtures.PlaceholderTest, fixtures.PlaceholderTest)

	require.Error(t, got)
	assert.EqualError(t, got, `invalid retriever: no "test" property found for kind "test"`)
}
