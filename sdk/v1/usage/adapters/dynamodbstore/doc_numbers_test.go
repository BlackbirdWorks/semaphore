package dynamodbstore_test

import (
	"fmt"
	"go/parser"
	"go/token"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/internal/dynamoitems"
)

// packageDoc is the text of the package comment of store.go, on one line.
func packageDoc(t *testing.T) string {
	t.Helper()

	file, err := parser.ParseFile(token.NewFileSet(), "store.go", nil, parser.ParseComments|parser.PackageClauseOnly)
	require.NoError(t, err)
	require.NotNil(t, file.Doc)

	return strings.Join(strings.Fields(file.Doc.Text()), " ")
}

// TestPackageDoc_numbers: every number that the package comment states is the value of the constant behind it.
func TestPackageDoc_numbers(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		want string
	}{
		{name: "the shard partitions", want: fmt.Sprintf("in %d partitions", dynamoschema.Shards)},
		{name: "the shard hash modulus", want: fmt.Sprintf("modulo %d)", dynamoschema.Shards)},
		{
			name: "the size budget",
			want: fmt.Sprintf("packed items (%d KB)", dynamoschema.MaxItemBytes/1024),
		},
		{
			name: "the shard queries of a whole set",
			want: fmt.Sprintf("one Query for each of the %d shard", dynamoschema.Shards),
		},
		{name: "the parallel calls", want: fmt.Sprintf("At most %d calls run at once", dynamoitems.MaxParallel)},
	}

	doc := packageDoc(t)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Contains(t, doc, tt.want)
		})
	}

	assert.Equal(t, 0, dynamoschema.MaxItemBytes%1024, "the budget is a whole number of KB")
	assert.Equal(t, time.Hour, dynamoschema.ConfirmDelay)
}
