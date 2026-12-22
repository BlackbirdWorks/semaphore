package connection_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/secret"
)

const (
	// valueHello is the body of the objects the scripted transport serves.
	valueHello = "hello"
	// testSTSEndpoint is the STS endpoint of the credential tests.
	testSTSEndpoint = "http://sts.test"
	contentXML      = "text/xml"
	testRoleARN     = "arn:r"
	fieldRegion     = "region"
	testEndpoint    = "http://s3.test"
	envDefaultsMode = "AWS_DEFAULTS_MODE"
	envProfile      = "AWS_PROFILE"
	keyChain        = "AKIDCHAIN"
	missingProfile  = "profile-that-does-not-exist"
	nameStatic      = "static"
	nameWebIdentity = "webIdentity"
	valBogus        = "bogus"
	bundleGarbage   = "garbage"
	hopSTS          = "sts"
	hopS3           = "s3"
	verbPlusV       = "%+v"
	verbGoV         = "%#v"
	pemCertificate  = "CERTIFICATE"
	hostSTS         = "sts.test"
	headerType      = "Content-Type"
	testCAPath      = "/ca.pem"
	testRoleFull    = "arn:aws:iam::1:role/r"
	testSession     = "sess"
	formAction      = "Action"
	formRoleArn     = "RoleArn"
	testRegionEU    = "eu-west-1"
	connC           = "c"
	connOne         = "one"
	connTwo         = "two"
	fieldCreds      = "credentials"
	bucketOther     = "other"
)

// The operation and result labels, spelled out so that renaming a value of the package fails the tests.
const (
	opGet          = "get"
	opPut          = "put"
	opHead         = "head"
	opList         = "list"
	opDelete       = "delete"
	opOther        = "other"
	resOK          = "ok"
	resNotModified = "not_modified"
	resNotFound    = "not_found"
	resThrottled   = "throttled"
	resClientError = "client_error"
	resServerError = "server_error"
	resError       = "error"
	resRedirect    = "redirect"
)

const (
	noSuchKeyXML = `<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchKey</Code>` +
		`<Message>The specified key does not exist.</Message></Error>`
	slowDownXML = `<?xml version="1.0" encoding="UTF-8"?><Error><Code>SlowDown</Code>` +
		`<Message>Please reduce your request rate.</Message></Error>`
	accessDeniedXML = `<?xml version="1.0" encoding="UTF-8"?><Error><Code>AccessDenied</Code>` +
		`<Message>Access Denied</Message></Error>`
	internalErrorXML = `<?xml version="1.0" encoding="UTF-8"?><Error><Code>InternalError</Code>` +
		`<Message>We encountered an internal error.</Message></Error>`
	tooManyXML = `<?xml version="1.0" encoding="UTF-8"?><Error><Code>Throttling</Code>` +
		`<Message>Rate exceeded</Message></Error>`
)

const (
	certValidBackdate = time.Hour
	certValidForward  = 24 * time.Hour
	darwinUntrusted   = "certificate is not trusted"
)

// errScriptExhausted is returned by a scripted transport that is asked for more requests than it has steps.
var errScriptExhausted = errors.New("scripted transport: no step left")

// step is one scripted HTTP answer; err makes the transport fail instead.
type step struct {
	err    error
	header http.Header
	body   string
	status int
}

// scriptedTransport answers the requests in order and records them.
type scriptedTransport struct {
	steps    []step
	requests []*http.Request
	mu       sync.Mutex
}

// roundTripFunc adapts a function to an [http.RoundTripper].
type roundTripFunc func(*http.Request) (*http.Response, error)

// observation is one call of the observer.
type observation struct {
	Connection string
	Operation  string
	Result     string
}

// recorder is a RequestObserver that keeps the calls in order.
type recorder struct {
	obs []observation
	mu  sync.Mutex
}

// testCA is a certificate authority created for one test, and the servers it can sign for.
type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	// pem is the certificate of the authority, the content of a bundle file.
	pem []byte
	// serial is the last serial number issued.
	serial int64
}

// countingServer is a TLS test server that counts the requests it completed and the TLS handshakes it refused.
type countingServer struct {
	*httptest.Server

	requests atomic.Int32
	refused  atomic.Int32
}

// refusalCounter is a slog handler that counts the TLS handshake errors the HTTP server logs.
type refusalCounter struct{ refused *atomic.Int32 }

func newScripted(steps ...step) *scriptedTransport { return &scriptedTransport{steps: steps} }

func (s *scriptedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.requests = append(s.requests, req)

	if len(s.requests) > len(s.steps) {
		return nil, errScriptExhausted
	}

	cur := s.steps[len(s.requests)-1]
	if cur.err != nil {
		return nil, cur.err
	}

	header := cur.header.Clone()
	if header == nil {
		header = http.Header{}
	}

	header.Set("Content-Length", strconv.Itoa(len(cur.body)))

	return &http.Response{
		StatusCode: cur.status,
		Status:     strconv.Itoa(cur.status) + " " + http.StatusText(cur.status),
		Header:     header,
		Body:       io.NopCloser(strings.NewReader(cur.body)),
		Request:    req,
	}, nil
}

func (s *scriptedTransport) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return len(s.requests)
}

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func (r *recorder) Observe(conn, operation, result string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.obs = append(r.obs, observation{Connection: conn, Operation: operation, Result: result})
}

func (r *recorder) all() []observation {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]observation(nil), r.obs...)
}

// testS3 is a valid S3 spec whose retries do not wait.
func testS3() *connection.S3Spec {
	return &connection.S3Spec{
		Endpoint: testEndpoint,
		Region:   "us-east-1",
		Credentials: connection.Credentials{
			Type:            connection.CredentialsStatic,
			AccessKeyID:     secret.New(testsecret.Decode("QUtJRFRFU1Q=")),
			SecretAccessKey: secret.New(testsecret.Decode("c2VjcmV0LXRlc3Q=")),
		},
		Retry:     connection.Retry{MaxAttempts: 3, MaxBackoff: time.Millisecond},
		Bucket:    "bucket",
		PathStyle: true,
	}
}

func stringsReader(s string) io.Reader { return strings.NewReader(s) }

// certValidity returns a short window around the current wall clock. Production TLS verification always checks
// certificates against the real clock, and macOS Security.framework rejects TLS server certificates issued on
// or after 2019-07-01 whose validity exceeds 825 days as not standards compliant before checking trust.
func certValidity() (time.Time, time.Time) {
	//idioms:allow wallclock: TLS certificate validity is checked against the real clock
	now := time.Now().UTC()

	return now.Add(-certValidBackdate), now.Add(certValidForward)
}

// newTestCA creates a CA. Two calls give two CAs that do not trust each other.
func newTestCA(t *testing.T, name string) *testCA {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	notBefore, notAfter := certValidity()

	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}

	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)

	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)

	return &testCA{
		cert: cert, key: key, serial: 1,
		pem: pem.EncodeToMemory(&pem.Block{Type: pemCertificate, Bytes: der}),
	}
}

func (refusalCounter) Enabled(context.Context, slog.Level) bool { return true }

//nolint:gocritic // slog.Handler requires the Record by value
func (r refusalCounter) Handle(_ context.Context, record slog.Record) error {
	if strings.Contains(record.Message, "TLS handshake error") {
		r.refused.Add(1)
	}

	return nil
}

func (r refusalCounter) WithAttrs([]slog.Attr) slog.Handler { return r }

func (r refusalCounter) WithGroup(string) slog.Handler { return r }

// startCounting starts a TLS server issued by the CA that counts completed requests and refused handshakes.
func (ca *testCA) startCounting(t *testing.T, handler http.Handler) *countingServer {
	t.Helper()

	counted := &countingServer{}
	counted.Server = ca.serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		counted.requests.Add(1)
		handler.ServeHTTP(w, r)
	}), func(srv *http.Server) {
		srv.ErrorLog = slog.NewLogLogger(refusalCounter{refused: &counted.refused}, slog.LevelError)
	})

	return counted
}

// startServer starts a TLS server on 127.0.0.1 whose certificate is issued by the CA.
func (ca *testCA) startServer(t *testing.T, handler http.Handler) *httptest.Server {
	t.Helper()

	return ca.serve(t, handler, nil)
}

func (ca *testCA) serve(t *testing.T, handler http.Handler, configure func(*http.Server)) *httptest.Server {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	ca.serial++

	notBefore, notAfter := certValidity()

	template := &x509.Certificate{
		SerialNumber: big.NewInt(ca.serial),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    notBefore,
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}

	der, err := x509.CreateCertificate(rand.Reader, template, ca.cert, &key.PublicKey, ca.key)
	require.NoError(t, err)

	srv := httptest.NewUnstartedServer(handler)
	if configure != nil {
		configure(srv.Config)
	}

	srv.TLS = &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
		MinVersion:   tls.VersionTLS12,
	}
	srv.StartTLS()
	t.Cleanup(srv.Close)

	return srv
}

func okHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
}

// requireUntrustedCertError asserts that err failed TLS certificate verification because the server's
// authority is not trusted. Custom CA bundles and non-Darwin platforms return [x509.UnknownAuthorityError];
// macOS Security.framework reports system-roots untrusted-authority errors as "certificate is not trusted"
// rather than mapping them to [x509.UnknownAuthorityError].
func requireUntrustedCertError(t *testing.T, err error) {
	t.Helper()

	var verifyErr *tls.CertificateVerificationError

	require.ErrorAs(t, err, &verifyErr)

	if _, ok := errors.AsType[x509.UnknownAuthorityError](verifyErr.Err); ok {
		return
	}

	if runtime.GOOS == "darwin" {
		require.ErrorContains(t, verifyErr.Err, darwinUntrusted)

		return
	}

	var unknownAuth x509.UnknownAuthorityError

	require.ErrorAs(t, verifyErr.Err, &unknownAuth)
}

func roleKeyID() string {
	return testsecret.Decode("QVNJQVJPTEU=")
}
