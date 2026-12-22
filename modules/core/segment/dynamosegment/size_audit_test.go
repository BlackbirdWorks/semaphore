package dynamosegment_test

import (
	"context"
	"testing"

	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamosegment"
)

func TestProvider_Size_Guards(t *testing.T) {
	t.Parallel()

	denied := &smithy.GenericAPIError{Code: "AccessDeniedException", Message: "denied"}

	tests := []struct {
		wantErr error
		setup   func(t *testing.T, fake *fakeClient) (context.Context, *dynamosegment.Provider)
		name    string
	}{
		{
			name: "cancelled context",
			setup: func(t *testing.T, fake *fakeClient) (context.Context, *dynamosegment.Provider) {
				t.Helper()

				prov, _ := newProvider(t, fake, &dynamosegment.Options{Segments: setSeg()})
				ctx, cancel := context.WithCancel(context.Background())
				cancel()

				return ctx, prov
			},
			wantErr: context.Canceled,
		},
		{
			name: "closed provider",
			setup: func(t *testing.T, fake *fakeClient) (context.Context, *dynamosegment.Provider) {
				t.Helper()

				prov, _ := newProvider(t, fake, &dynamosegment.Options{Segments: setSeg()})
				require.NoError(t, prov.Shutdown(context.Background()))

				return context.Background(), prov
			},
			wantErr: dynamosegment.ErrClosed,
		},
		{
			name: "cached metadata failure",
			setup: func(t *testing.T, fake *fakeClient) (context.Context, *dynamosegment.Provider) {
				t.Helper()

				fake.failKeys = map[string]error{dynamoproto.MetaPK(segGamma): denied}
				opts := map[string]dynamosegment.SegmentOptions{
					segGamma: {Layout: dynamosegment.LayoutSet, MetaVersion: true},
				}
				prov, _ := newProvider(t, fake, &dynamosegment.Options{Segments: opts})
				require.Error(t, prov.RefreshMeta(context.Background()))

				return context.Background(), prov
			},
			wantErr: dynamosegment.ErrServer,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, prov := tt.setup(t, newFake())
			_, err := prov.Size(ctx, segGamma)
			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}
