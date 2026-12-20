package configmapstore

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"os"
	"strings"

	utilnet "k8s.io/apimachinery/pkg/util/net"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/clientcmd/api"

	"github.com/blackbirdworks/semaphore/internal/errlog"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

// The causes of a refused kubeconfig setting. None of them holds more than the path of the file and the name of the
// context, which the operator wrote: the cause of client-go is dropped, because the parser of a file that holds
// credentials can quote them.
var (
	// ErrKubeconfigMode is the cause of a kubeconfig file together with an endpoint, a token file or a CA bundle: the
	// file names the server and brings the credentials.
	ErrKubeconfigMode = fmt.Errorf(
		"%w: kubeconfig goes without endpoint, tokenFile and the CA bundle", objectstore.ErrInvalidConfig)
	// ErrKubeContextAlone is the cause of a context without a kubeconfig file.
	ErrKubeContextAlone = fmt.Errorf("%w: a context belongs to a kubeconfig file", objectstore.ErrInvalidConfig)
	// ErrKubeconfigMissing is the cause of a kubeconfig path that does not exist.
	ErrKubeconfigMissing = fmt.Errorf("%w: the kubeconfig file does not exist", objectstore.ErrInvalidConfig)
	// ErrKubeconfigUnreadable is the cause of a kubeconfig file that cannot be read (no permission, a directory).
	ErrKubeconfigUnreadable = fmt.Errorf("%w: the kubeconfig file cannot be read", objectstore.ErrInvalidConfig)
	// ErrKubeconfigInvalid is the cause of a file that is no kubeconfig, or one with no usable cluster and user.
	ErrKubeconfigInvalid = fmt.Errorf("%w: the kubeconfig file is not usable", objectstore.ErrInvalidConfig)
	// ErrKubeconfigContext is the cause of a context name that the file does not define (or, without a context
	// setting, a file with no current-context).
	ErrKubeconfigContext = fmt.Errorf("%w: the kubeconfig context is not defined", objectstore.ErrInvalidConfig)
)

// ErrServerScheme is the cause of a kubeconfig server that is not an https URL, or an http URL of a loopback host.
var ErrServerScheme = errors.New("the server must be an https URL (http only on a loopback address)")

// fromKubeconfig is the access by a kubeconfig file. Only the file that the operator named is read: the loading rules
// have an explicit path and no precedence list, so the KUBECONFIG variable and ~/.kube/config are never consulted, and
// a file with no usable context is an error, never the in-cluster fallback of the deferred loader.
func (c *Config) fromKubeconfig() (*rest.Config, string, error) {
	if c.Endpoint != "" || c.TokenFile != "" || len(c.CABundlePEM) > 0 {
		return nil, "", ErrKubeconfigMode
	}

	// the loader of client-go flattens the cause of a read into text: the file is opened here, to tell the three
	// reasons that an operator can fix apart
	file, err := os.Open(c.Kubeconfig)

	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil, "", fmt.Errorf("%w: %s", ErrKubeconfigMissing, c.Kubeconfig)
	case err != nil:
		return nil, "", fmt.Errorf("%w: %s", ErrKubeconfigUnreadable, c.Kubeconfig)
	}

	errlog.Warn(context.Background(), "Close", file.Close())

	rules := &clientcmd.ClientConfigLoadingRules{ExplicitPath: c.Kubeconfig}

	raw, err := rules.Load()
	if err != nil {
		return nil, "", fmt.Errorf("%w: %s", ErrKubeconfigInvalid, c.Kubeconfig)
	}

	name := c.KubeContext
	if name == "" {
		name = raw.CurrentContext
	}

	if raw.Contexts[name] == nil {
		return nil, "", fmt.Errorf("%w: %q in %s", ErrKubeconfigContext, name, c.Kubeconfig)
	}

	// client-go reads a server with no scheme (host:port) as plain http and then leaves out the TLS and the credentials of
	// the file: a request in the clear, to any host. It is refused here, before the client is built, whatever the host is
	// (normalising it to https would be a guess about what the operator meant)
	err = checkServer(raw, name)
	if err != nil {
		return nil, "", fmt.Errorf("%w: %s: context %q: %w", ErrKubeconfigInvalid, c.Kubeconfig, name, err)
	}

	cfg, err := clientcmd.NewNonInteractiveClientConfig(*raw, name, &clientcmd.ConfigOverrides{}, rules).ClientConfig()
	if err != nil {
		return nil, "", fmt.Errorf("%w: %s", ErrKubeconfigInvalid, c.Kubeconfig)
	}

	// what the client will use: https, or http on a loopback address (the dialer then refuses any other address, a
	// proxy included)
	err = storekit.ValidCloudEndpoint(cfg.Host)
	if err != nil {
		return nil, "", fmt.Errorf("%w: %s: context %q: %w", ErrKubeconfigInvalid, c.Kubeconfig, name, ErrServerScheme)
	}

	return cfg, "", nil
}

// checkServer refuses the server of the cluster of the context when it has no scheme.
func checkServer(raw *api.Config, name string) error {
	cluster := raw.Clusters[raw.Contexts[name].Cluster]
	if cluster == nil || !strings.Contains(cluster.Server, "://") {
		return ErrServerScheme
	}

	return nil
}

// wrapKubeconfig sets what a client that client-go builds itself needs: client-go keeps the TLS, the proxy and the
// credentials of the file (an exec plugin's token and certificate included), and the relay adds the dial rule, the
// bounds of the answers and the traced and redacted transport. It returns the way to read the transport of client-go
// once the client is built.
func (c *Config) wrapKubeconfig(cfg *rest.Config) func() http.RoundTripper {
	var base http.RoundTripper

	dialer := &net.Dialer{Timeout: storekit.DefaultHTTPConnectTimeout}
	if strings.HasPrefix(strings.ToLower(cfg.Host), "http://") {
		dialer.Control = storekit.LoopbackOnly
	}

	cfg.Dial = dialer.DialContext
	cfg.UserAgent = userAgent
	cfg.QPS = -1

	cfg.Wrap(func(next http.RoundTripper) http.RoundTripper {
		if c.RoundTripper != nil {
			utilnet.CloseIdleConnectionsFor(next)

			return c.Tracing.Transport(newAnswerCap(storekit.WholeObjectsOnly(c.RoundTripper)))
		}

		base = next // the transport that client-go made: its idle connections are the ones to close

		return c.Tracing.Transport(newAnswerCap(storekit.WholeObjectsOnly(next)))
	})

	return func() http.RoundTripper { return base }
}
