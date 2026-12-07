//go:build docker

package mongofake_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers/mongoreal"
)

// TestServer_Pipeline_RealServer runs the shape table of the fake on a real server: the same statement gives the same
// changed documents and the same three counts (the fidelity of the fake).
func TestServer_Pipeline_RealServer(t *testing.T) {
	t.Parallel()

	server := mongoreal.Start(t, "fake-fidelity", false)
	client := connect(t, server.URI, nil)

	for _, tt := range shapes() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			coll := client.Database(database).Collection("shape_" + safe(tt.name))

			if len(tt.docs) > 0 {
				docs := make([]any, len(tt.docs))
				for i, doc := range tt.docs {
					docs[i] = doc
				}

				_, err := coll.InsertMany(t.Context(), docs)
				require.NoError(t, err)
			}

			got, err := aggregateOne(t, coll, statementOn(coll.Name(), tt.since))
			require.NoError(t, err)

			assertShape(t, &tt, got)

			if got.Counts != nil {
				assert.NotZero(t, got.Counts.Now, "the clock of the real server")
			}
		})
	}
}

// safe is the name of a collection made of the name of a shape.
func safe(name string) string {
	out := []byte(name)
	for i, c := range out {
		if c < 'a' || c > 'z' {
			out[i] = '_'
		}
	}

	return string(out)
}
