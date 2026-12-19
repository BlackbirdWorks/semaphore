//go:build docker

package polling_test

import (
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/s3store"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// switchedS3 is a proxy in front of the emulator that answers 403 with an S3 error code while denied is set, and
// forwards every request while it is not: the credentials or the bucket policy of the emulator side changed.
type switchedS3 struct {
	url    string
	denied atomic.Bool
}

func startSwitchedS3(t *testing.T, target, code string) *switchedS3 {
	t.Helper()

	upstream, err := url.Parse(target)
	require.NoError(t, err)

	sw := &switchedS3{}
	proxy := httputil.NewSingleHostReverseProxy(upstream)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if sw.denied.Load() {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte("<Error><Code>" + code + "</Code><Message>refused</Message></Error>"))

			return
		}

		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	sw.url = srv.URL

	return sw
}

// A source whose credentials are refused by S3 (403) is asked again at the next pass: once the refusal ends, the
// flag set loads in the same process, without a restart. While it lasts the first pass reports the place as not
// listed, never a set.
func TestSource_Poll_S3RefusedThenAcceptedLoadsAtTheNextPass(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		code string
	}{
		{name: "AccessDenied", code: "AccessDenied"},
		{name: "InvalidAccessKeyId", code: "InvalidAccessKeyId"},
		{name: "SignatureDoesNotMatch", code: "SignatureDoesNotMatch"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := gopherstack.Connect(t)
			bucket := srv.CreateBucket(t, "denied")

			srv.PutObject(t, bucket, setsPrefix+"a.yaml", []byte(setA))
			srv.PutObject(t, bucket, fileA, []byte(flagFile(1)))

			wire := startSwitchedS3(t, srv.Endpoint, tt.code)
			wire.denied.Store(true)

			fac := connection.New()
			require.NoError(t, fac.Replace(map[string]connection.Spec{connCtl: s3Spec(wire.url, bucket)}))

			store := s3store.New(fac, connCtl, bucket)

			src, err := polling.New(&polling.Config{
				Backends: map[string]polling.Backend{connCtl: {Store: store, Lister: store}},
				Sources:  []polling.SourceSpec{{Connection: connCtl, Prefix: setsPrefix}},
			})
			require.NoError(t, err)

			events, err := pass(t, src)
			t.Logf("denied pass: err=%v kinds=%v events=%+v", err, kinds(events), events)

			wire.denied.Store(false)

			events, err = pass(t, src)
			require.NoError(t, err)
			require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))
			assert.Equal(t, setA, string(events[0].Bytes))
		})
	}
}
