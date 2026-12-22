package redisretriever_test

import (
	"context"
	"net"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/retriever/redisretriever"
)

func TestRetriever_InitShutdownRace(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		wantStatus retriever.Status
		shutdown   bool
	}{
		{name: "shutdown during failing init stays not ready", shutdown: true, wantStatus: retriever.RetrieverNotReady},
		{name: "failing init without shutdown reports error", shutdown: false, wantStatus: retriever.RetrieverError},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			entered := make(chan struct{})
			release := make(chan struct{})

			ret := &redisretriever.Retriever{
				Options: &redis.Options{
					Addr: "127.0.0.1:0",
					Dialer: func(context.Context, string, string) (net.Conn, error) {
						close(entered)
						<-release

						return nil, net.ErrClosed
					},
				},
			}

			initDone := make(chan error, 1)

			go func() {
				initDone <- ret.Init(context.Background(), nil)
			}()

			<-entered

			if tt.shutdown {
				require.NoError(t, ret.Shutdown(context.Background()))
			}

			close(release)
			require.Error(t, <-initDone)
			assert.Equal(t, tt.wantStatus, ret.Status())
		})
	}
}
