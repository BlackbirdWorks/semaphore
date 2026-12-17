package httpretriever

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
	"github.com/blackbirdworks/semaphore/pkgs/tlsroots"
	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/retriever/shared"
)

var (
	errHTTPDefaultTransportIs     = errors.New("http default transport is")
	errClientCertificateAndClient = errors.New("client certificate and client key must be provided together")
	errFailedToParseCA            = errors.New("failed to parse CA certificate")
)

// Retriever is a configuration struct for an HTTP endpoint retriever.
type Retriever struct {
	httpClient httpclient.HTTPClient
	// baseTransport is the transport the TLS transport is cloned from (http.DefaultTransport when nil).
	baseTransport http.RoundTripper
	// Header added to the request
	Header http.Header
	// URL of your endpoint
	URL string
	// HTTP Method we should use (default: GET)
	Method string
	// Body of the request if needed (default: empty body)
	Body string
	// ClientCertPath is the path to the client certificate file used for mTLS.
	ClientCertPath string
	// ClientKeyPath is the path to the client certificate key file used for mTLS.
	ClientKeyPath string
	// CACertPath is the path to the CA certificate file used to verify the server certificate.
	CACertPath string
	status     retriever.Status
	// FS is where the certificate files are read from; nil is the operating system. It lets a test or an embedder
	// give the files without a disk.
	FS fs.FS
	// mu guards httpClient, baseTransport and status; it is never held while a file is read.
	mu sync.Mutex
	// Timeout we should wait before failing (default: 10 seconds)
	Timeout time.Duration
}

// SetBaseTransport sets the transport that the TLS transport (mTLS, custom CA) is cloned from, which
// must be a *[http.Transport]. It is [http.DefaultTransport] by default.
func (r *Retriever) SetBaseTransport(transport http.RoundTripper) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.baseTransport = transport
}

// SetHTTPClient is here if you want to override the default [http.Client] we are using.
// It is also used for the tests.
func (r *Retriever) SetHTTPClient(client httpclient.HTTPClient) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.httpClient = client
}

// Init is initializing the retriever to start fetching the flags configuration.
func (r *Retriever) Init(_ context.Context, _ *string) error {
	r.setStatus(retriever.RetrieverNotReady)

	_, err := r.ensureHTTPClient()
	if err != nil {
		r.setStatus(retriever.RetrieverError)

		return err
	}

	r.setStatus(retriever.RetrieverReady)

	return nil
}

var _ retriever.InitializableRetriever = (*Retriever)(nil)

// Shutdown gracefully shutdown the retriever and set the status as not ready.
func (r *Retriever) Shutdown(_ context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.httpClient = nil
	r.status = retriever.RetrieverNotReady

	return nil
}

// Status is the function returning the internal state of the retriever.
func (r *Retriever) Status() retriever.Status {
	if r == nil {
		return retriever.RetrieverNotReady
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.status == "" {
		return retriever.RetrieverNotReady
	}

	return r.status
}

func (r *Retriever) setStatus(status retriever.Status) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.status = status
}

// Retrieve is the function in charge of fetching the flag configuration.
func (r *Retriever) Retrieve(ctx context.Context) ([]byte, error) {
	client, err := r.ensureHTTPClient()
	if err != nil {
		return nil, err
	}

	body, err := shared.Fetch(ctx, &shared.Request{
		Client: client, Header: r.Header, URL: r.URL, Method: r.Method, Body: r.Body, Timeout: r.Timeout,
	})
	if err != nil {
		// Fetch names what failed: the text of the error stays the one of the retriever before the split
		return nil, fmt.Errorf("%w", err)
	}

	return body, nil
}

// ensureHTTPClient returns the HTTP client, building it on first use. The certificate files are read without the lock:
// two calls that start together may both build a client, and the first one stored is the one both use.
func (r *Retriever) ensureHTTPClient() (httpclient.HTTPClient, error) {
	r.mu.Lock()
	client, base := r.httpClient, r.baseTransport
	r.mu.Unlock()

	if client != nil {
		return client, nil
	}

	var transport http.RoundTripper

	if r.ClientCertPath != "" || r.ClientKeyPath != "" || r.CACertPath != "" {
		tlsConfig, err := r.tlsConfig()
		if err != nil {
			return nil, err
		}

		if base == nil {
			base = http.DefaultTransport
		}

		defaultTransport, ok := base.(*http.Transport)
		if !ok {
			return nil, fmt.Errorf("%w %T, expected *http.Transport", errHTTPDefaultTransportIs, base)
		}

		tlsTransport := defaultTransport.Clone()
		tlsTransport.TLSClientConfig = tlsConfig
		transport = tlsTransport
	}

	built := httpclient.NewHTTPClient(r.Timeout, transport)

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.httpClient == nil {
		r.httpClient = built
	}

	return r.httpClient, nil
}

func (r *Retriever) tlsConfig() (*tls.Config, error) {
	config := &tls.Config{
		MinVersion: tls.VersionTLS12,
	}

	certificates, err := r.clientCertificates()
	if err != nil {
		return nil, err
	}

	config.Certificates = certificates

	rootCAs, err := r.rootCAs()
	if err != nil {
		return nil, err
	}

	config.RootCAs = rootCAs

	return config, nil
}

func (r *Retriever) clientCertificates() ([]tls.Certificate, error) {
	if (r.ClientCertPath == "") != (r.ClientKeyPath == "") {
		return nil, errClientCertificateAndClient
	}

	if r.ClientCertPath == "" {
		return nil, nil
	}

	certPEM, err := shared.ReadFile(r.FS, r.ClientCertPath)
	if err != nil {
		return nil, fmt.Errorf("loading the client key pair: %w", err)
	}

	keyPEM, err := shared.ReadFile(r.FS, r.ClientKeyPath)
	if err != nil {
		return nil, fmt.Errorf("loading the client key pair: %w", err)
	}

	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("loading the client key pair: %w", err)
	}

	return []tls.Certificate{cert}, nil
}

func (r *Retriever) rootCAs() (*x509.CertPool, error) {
	if r.CACertPath == "" {
		//nolint:nilnil // a nil pool means no custom CA is configured, the transport then uses the system pool
		return nil, nil
	}

	caCert, err := shared.ReadFile(r.FS, r.CACertPath)
	if err != nil {
		return nil, fmt.Errorf("reading the CA certificate: %w", err)
	}

	rootCAs, err := tlsroots.Pool(caCert)
	if err != nil {
		return nil, errFailedToParseCA
	}

	return rootCAs, nil
}
