package middleware_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/api/middleware"
)

// BodyTagger tags a body as the ETag middleware does, whatever the way the body is written.
func TestBodyTagger(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		writes []string
	}{
		{name: "one write", writes: []string{`{"flags":[]}` + "\n"}},
		{name: "several writes", writes: []string{`{"flags":`, `[`, `{"key":"a"}`, `]}`, "\n"}},
		{name: "empty writes inside", writes: []string{"ab", "", "cd"}},
		{name: "long body", writes: []string{string(make([]byte, 100_000)), "end"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tagger := middleware.NewBodyTagger()
			rec := httptest.NewRecorder()

			middleware.ETag()(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				for _, chunk := range tt.writes {
					tagger.Add([]byte(chunk))

					_, err := w.Write([]byte(chunk))
					assert.NoError(t, err)
				}
			})).ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", http.NoBody))

			assert.Equal(t, rec.Header().Get("ETag"), tagger.Tag())
		})
	}
}
