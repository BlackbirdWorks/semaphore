package configmapstore

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"k8s.io/client-go/rest"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
)

// DefaultServiceAccountDir is where a pod finds the credentials of its service account: the token, ca.crt and
// namespace files.
const DefaultServiceAccountDir = "/var/run/secrets/kubernetes.io/serviceaccount"

const (
	hostEnv   = "KUBERNETES_SERVICE_HOST"
	portEnv   = "KUBERNETES_SERVICE_PORT"
	userAgent = "semaphore"
)

// The causes of a refused cluster access setting. None of them holds a path, an address or a credential.
var (
	// ErrAccessMode is the cause of a token file or a CA bundle without an endpoint: the in-cluster access has its own.
	ErrAccessMode = fmt.Errorf(
		"%w: tokenFile and the CA bundle go with endpoint", objectstore.ErrInvalidConfig)
	// ErrNotInCluster is the cause of an in-cluster setting outside a cluster: the service address is not set.
	ErrNotInCluster = fmt.Errorf(
		"%w: not running in a cluster (%s and %s are not set): set endpoint",
		objectstore.ErrInvalidConfig, hostEnv, portEnv)
	// ErrServiceAccount is the cause of a service account directory without a readable token or CA file.
	ErrServiceAccount = fmt.Errorf(
		"%w: the service account token or CA file cannot be read", objectstore.ErrInvalidConfig)
	// ErrTLS is the cause of a TLS setting that cannot be used (a CA bundle that holds no certificate). The cause is
	// dropped: it may quote a key.
	ErrTLS = fmt.Errorf("%w: the TLS setting cannot be used", objectstore.ErrInvalidConfig)
)

// restConfig is the setting of the client for the way to reach the cluster that the config names: a kubeconfig file, an
// explicit endpoint, or (none) the service account of the pod.
func (c *Config) restConfig() (*rest.Config, string, error) {
	switch {
	case c.Kubeconfig != "":
		return c.fromKubeconfig()
	case c.KubeContext != "":
		return nil, "", ErrKubeContextAlone
	case c.Endpoint != "":
		return c.explicit()
	case c.TokenFile != "" || len(c.CABundlePEM) > 0:
		return nil, "", ErrAccessMode
	}

	return c.inCluster()
}

// explicit is the access by the address of the API server, with the token of a file when there is one.
func (c *Config) explicit() (*rest.Config, string, error) {
	err := storekit.ValidCloudEndpoint(c.Endpoint)
	if err != nil {
		return nil, "", fmt.Errorf("%w", err)
	}

	cfg := &rest.Config{Host: c.Endpoint}
	cfg.CAData = c.CABundlePEM

	return cfg, c.TokenFile, nil
}

// inCluster is the access of a pod: the service address from the environment and the service account files. The token
// is read from its file at every request, so a rotated token is picked up.
func (c *Config) inCluster() (*rest.Config, string, error) {
	lookup := c.LookupEnv
	if lookup == nil {
		lookup = os.LookupEnv
	}

	host, _ := lookup(hostEnv)
	port, _ := lookup(portEnv)

	if host == "" || port == "" {
		return nil, "", ErrNotInCluster
	}

	dir := c.ServiceAccountDir
	if dir == "" {
		dir = DefaultServiceAccountDir
	}

	tokenFile := filepath.Join(dir, "token")

	// readable now, so that a pod without a token fails at the start and not at the first poll
	token, tokenErr := os.ReadFile(tokenFile)
	authority, caErr := os.ReadFile(filepath.Join(dir, "ca.crt"))

	if tokenErr != nil || caErr != nil || strings.TrimSpace(string(token)) == "" || len(authority) == 0 {
		return nil, "", ErrServiceAccount
	}

	cfg := &rest.Config{Host: "https://" + net.JoinHostPort(host, port)}
	cfg.CAData = authority

	return cfg, tokenFile, nil
}

// withTransport gives the client its own transport: the TLS setting of cfg is turned into one [tls.Config] (the CA
// bundle replaces the system roots, as in a pod), a cleartext address is dialled over loopback only, and the transport
// is the one the store closes. It returns the transport. The credentials stay in cfg: client-go adds the token (read
// from its file) and the client certificate.
func (c *Config) withTransport(cfg *rest.Config, tokenFile string) (*http.Transport, error) {
	tlsCfg, err := rest.TLSConfigFor(cfg)
	if err != nil {
		return nil, ErrTLS
	}

	if tlsCfg == nil {
		tlsCfg = &tls.Config{MinVersion: tls.VersionTLS12}
	}

	tlsCfg.MinVersion = max(c.MinTLSVersion, tls.VersionTLS12)

	base := storekit.NewCloudTransport(cfg.Host)
	base.TLSClientConfig = tlsCfg

	cfg.TLSClientConfig = rest.TLSClientConfig{}
	cfg.Transport = newAnswerCap(storekit.WholeObjectsOnly(base))

	if tokenFile != "" {
		cfg.Transport = newFileToken(cfg.Transport, tokenFile)
	}

	cfg.WrapTransport = func(base http.RoundTripper) http.RoundTripper { return c.Tracing.Transport(base) }
	cfg.UserAgent = userAgent
	// no limiter of client-go: the connection limit of the relay (maxRequestsPerSecond) is the only one
	cfg.QPS = -1

	return base, nil
}

// ErrTokenFile is the cause of a request that could not read the token file: it is gone, or empty.
var ErrTokenFile = errors.New("objectstore: the token file cannot be read")

// fileToken sends the token of its file with every request. It reads the file each time: a token that the kubelet
// rotates, or an operator replaces, is used by the next request. (client-go reads a token file once a minute.)
type fileToken struct {
	next      http.RoundTripper
	closeIdle func()
	path      string
}

func newFileToken(next http.RoundTripper, path string) fileToken {
	return fileToken{next: next, closeIdle: httpclient.IdleCloserOf(next), path: path}
}

// CloseIdleConnections closes the idle connections of the transport below, which [http.Client] looks for.
func (f fileToken) CloseIdleConnections() { f.closeIdle() }

// RoundTrip implements [http.RoundTripper].
func (f fileToken) RoundTrip(req *http.Request) (*http.Response, error) {
	raw, err := os.ReadFile(f.path)

	token := strings.TrimSpace(string(raw))
	if err != nil || token == "" {
		return nil, ErrTokenFile
	}

	req = req.Clone(req.Context())
	req.Header.Set("Authorization", "Bearer "+token)

	resp, err := f.next.RoundTrip(req)
	if err != nil {
		return nil, fmt.Errorf("kubernetes request: %w", err)
	}

	return resp, nil
}
