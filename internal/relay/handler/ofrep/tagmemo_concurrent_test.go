package ofrep_test

import (
	"fmt"
	"net/http"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestOFREPEvaluate_TagMemoConcurrent(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		memo       int
		wantStatus int
	}{
		{name: "unsharded small memo", memo: 8, wantStatus: http.StatusOK},
		{name: "sharded memo", memo: 128, wantStatus: http.StatusOK},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			subject := newRelay(t, relayConfig{memo: tt.memo})

			var wg sync.WaitGroup

			for worker := range 8 {
				wg.Go(func() {
					for i := range 25 {
						body := fmt.Sprintf(`{"context":{"targetingKey":"user-%d-%d"}}`, worker, i)
						resp := subject.send(t, baseRequest().with(withBody(body)))
						assert.Equal(t, tt.wantStatus, resp.status)
					}
				})
			}

			wg.Wait()
		})
	}
}
