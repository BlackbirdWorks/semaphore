package relayapp_test

import (
	"net/http/httptest"
	"testing"

	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
)

const (
	httpTokenEnv = "WEB_TOKEN"
	httpToken    = "Bearer PLANTED-HTTP-TOKEN-4711"
)

// httpRemote is the flag store of a relay on an http server: the flag set files are named by key, and the token is a
// header the server requires.
func httpRemote(t *testing.T, fake *httpfake.Server) (*remoteStore, *httptest.Server) {
	t.Helper()

	fake.RequireHeader("Authorization", httpToken)

	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	return &remoteStore{
		connection: "    type: http\n    url: " + srv.URL + "\n    headers:\n      Authorization: {fromEnv: " +
			httpTokenEnv + "}\n",
		sources: "    - {connection: " + connName + ", key: flagsets/" + tenantSet + ".yaml}\n" +
			"    - {connection: " + connName + ", key: flagsets/second.yaml}\n",
		put:    fake.Put,
		remove: fake.Delete,
	}, srv
}

// The relay on an http server, with each kind of validator: flags served through OFREP, a changed flag file, a flag
// set file that was a 404 and appears, a removed flag set file; a change stream that was open before a change is told
// once, with the id of the new state.
func TestE2E_RelayHTTPSource(t *testing.T) {
	t.Parallel()

	for name, validators := range map[string]httpfake.Validators{
		"etag": httpfake.ETag, "last modified": httpfake.LastModified, "no validator": httpfake.None,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			remote, _ := httpRemote(t, httpfake.New(validators))

			runCloudRelay(t, remote, map[string]string{httpTokenEnv: httpToken})
		})
	}
}

// The header values of an http connection never show in what the relay prints or serves, also while its server fails.
func TestE2E_RelayHTTPSourceNeverShowsACredential(t *testing.T) {
	t.Parallel()

	remote, srv := httpRemote(t, httpfake.New(httpfake.ETag))

	runCredentialScan(t, remote, map[string]string{httpTokenEnv: httpToken}, srv.Close,
		[]string{httpToken, "PLANTED-HTTP-TOKEN"})
}
