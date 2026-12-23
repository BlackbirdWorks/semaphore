package semaphore_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

func TestCollectEvalData_Handle_AuthErrorsReturnUnauthorized(t *testing.T) {
	t.Parallel()

	key := testsecret.Decode("cmV2b2tlZC1ldmFsLWtleQ==")

	tests := []struct {
		name    string
		err     error
		wantMsg string
	}{
		{name: "revoked key", err: service.ErrFlagSetNotFound, wantMsg: helper.RefusedKeyMessage},
		{name: "key became admin key", err: service.ErrAdminKey, wantMsg: helper.RefusedKeyMessage},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			resolver := &relaymock.Resolver{
				Keyed: map[string]relaymock.KeyedAnswer{key: {Err: tt.err}},
			}
			ctrl := semaphore.NewCollectEvalData(resolver, &metric.Metrics{}, 0)

			input := &semaphore.CollectEvalDataInput{
				Request: semaphore.NewRequest(key, protocol.MIMEApplicationJSON),
				RawBody: []byte(`{"events":[]}`),
			}

			_, err := ctrl.Handle(t.Context(), input)
			require.Error(t, err)

			var httpErr *helper.HTTPError
			require.ErrorAs(t, err, &httpErr)
			assert.Equal(t, http.StatusUnauthorized, httpErr.Code)
			assert.Equal(t, tt.wantMsg, httpErr.Message)
		})
	}
}
