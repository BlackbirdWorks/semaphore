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

var _ retriever.InitializableRetriever = (*Retriever)(nil)

// Retriever is a configuration struct for an HTTP endpoint retriever.
type Retriever struct {
	httpClient httpclient.HTTPClient
	// baseTransport is the transport the TLS transport is cloned from ([httpclient.NewTransport] when nil).
	baseTransport http.RoundTripper
	// owned is the transport the retriever built for its TLS settings: Shutdown closes its idle connections. It is nil
	// when the client is the default one or was set by the caller.
	owned *http.Transport
	// FS is where the certificate files are read from; nil is the operating system. It lets a test or an embedder
	// give the files without a disk.
	FS fs.FS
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
	// Timeout we should wait before failing (default: 10 seconds)
	Timeout time.Duration
	// mu guards httpClient, baseTransport and status; it is never held while a file is read.
	mu sync.Mutex
}

// SetBaseTransport sets the transport that the TLS transport (mTLS, custom CA) is cloned from, which
// must be a *[http.Transport]. It is [httpclient.NewTransport] by default.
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

	err := r.ensureHTTPClient()
	if err != nil {
		r.setStatus(retriever.RetrieverError)

		return err
	}

	r.setStatus(retriever.RetrieverReady)

	return nil
}

// Shutdown gracefully shutdown the retriever and set the status as not ready.
func (r *Retriever) Shutdown(_ context.Context) error {
	r.mu.Lock()
	owned := r.owned
	r.httpClient, r.owned = nil, nil
	r.status = retriever.RetrieverNotReady
	r.mu.Unlock()

	// a connection that stays idle on a transport that nobody uses anymore is held until its idle timeout
	if owned != nil {
		owned.CloseIdleConnections()
	}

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

// Retrieve is the function in charge of fetching the flag configuration.
func (r *Retriever) Retrieve(ctx context.Context) ([]byte, error) {
	err := r.ensureHTTPClient()
	if err != nil {
		return nil, err
	}

	r.mu.Lock()
	client := r.httpClient
	r.mu.Unlock()

	body, err := shared.Fetch(ctx, &shared.Request{
		Client: client, Header: r.Header, URL: r.URL, Method: r.Method, Body: r.Body, Timeout: r.Timeout,
	})
	if err != nil {
		return nil, fmt.Errorf("http retriever: %w", err)
	}

	return body, nil
}

func (r *Retriever) setStatus(status retriever.Status) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.status = status
}

// ensureHTTPClient returns the HTTP client, building it on first use. The certificate files are read without the lock:
// two calls that start together may both build a client, and the first one stored is the one both use.
func (r *Retriever) ensureHTTPClient() error {
	r.mu.Lock()
	client, base := r.httpClient, r.baseTransport
	r.mu.Unlock()

	if client != nil {
		return nil
	}

	var (
		transport http.RoundTripper
		owned     *http.Transport
	)

	if r.ClientCertPath != "" || r.ClientKeyPath != "" || r.CACertPath != "" {
		tlsConfig, err := r.tlsConfig()
		if err != nil {
			return err
		}

		tlsTransport, err := tlsBaseTransport(base)
		if err != nil {
			return err
		}

		tlsTransport.TLSClientConfig = tlsConfig
		transport, owned = tlsTransport, tlsTransport
	}

	built := httpclient.NewHTTPClient(r.Timeout, transport)

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.httpClient == nil {
		r.httpClient, r.owned = built, owned
	}

	return nil
}

// tlsBaseTransport is the transport that gets the TLS settings: a clone of base, or a new one when base is nil.
func tlsBaseTransport(base http.RoundTripper) (*http.Transport, error) {
	if base == nil {
		return httpclient.NewTransport(), nil
	}

	baseTransport, ok := base.(*http.Transport)
	if !ok {
		return nil, fmt.Errorf("%w %T, expected *http.Transport", errHTTPDefaultTransportIs, base)
	}

	return baseTransport.Clone(), nil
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

	// without a CA file the RootCAs stay nil: the transport then uses the system pool
	if r.CACertPath != "" {
		rootCAs, caErr := r.rootCAs()
		if caErr != nil {
			return nil, caErr
		}

		config.RootCAs = rootCAs
	}

	return config, nil
}

func (r *Retriever) clientCertificates() ([]tls.Certificate, error) {
	if (r.ClientCertPath == "") != (r.ClientKeyPath == "") {
		return nil, errClientCertificateAndClient
	}

	if r.ClientCertPath == "" {
		return nil, nil
	}

	certPEM, err := r.readFile(r.ClientCertPath)
	if err != nil {
		return nil, fmt.Errorf("loading the client key pair: %w", err)
	}

	keyPEM, err := r.readFile(r.ClientKeyPath)
	if err != nil {
		return nil, fmt.Errorf("loading the client key pair: %w", err)
	}

	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("loading the client key pair: %w", err)
	}

	return []tls.Certificate{cert}, nil
}

// rootCAs is the pool of the CA file; the caller calls it only when the retriever has one.
func (r *Retriever) rootCAs() (*x509.CertPool, error) {
	caCert, err := r.readFile(r.CACertPath)
	if err != nil {
		return nil, fmt.Errorf("reading the CA certificate: %w", err)
	}

	rootCAs, err := tlsroots.Pool(caCert)
	if err != nil {
		return nil, errFailedToParseCA
	}

	return rootCAs, nil
}

// readFile reads a certificate file from the FS of the retriever, or from the operating system when it has none.
func (r *Retriever) readFile(path string) ([]byte, error) {
	if r.FS != nil {
		content, err := shared.ReadFile(r.FS, path)
		if err != nil {
			return nil, fmt.Errorf("reading %s: %w", path, err)
		}

		return content, nil
	}

	content, err := shared.ReadFile(nil, path)
	if err != nil {
		return nil, fmt.Errorf("reading %s: %w", path, err)
	}

	return content, nil
}
