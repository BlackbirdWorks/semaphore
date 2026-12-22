package configmapstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/util/net"
	"k8s.io/client-go/rest"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/pkgs/cloudtimeout"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/storename"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// maxAnswerBytes bounds the answer of the API server: a ConfigMap holds at most 1 MiB, and its JSON form is a little
// larger than that.
const maxAnswerBytes = 16 << 20

var _ objectstore.ObjectStore = (*Store)(nil)

// ErrConfigMapMissing is the cause of a read whose ConfigMap does not exist (the API server answers 404): the container
// of every key is gone, as a bucket or a table can be. It is a retryable failure, never [objectstore.ErrNotFound]: that
// is for a data key that a ConfigMap which is there does not have.
var ErrConfigMapMissing = errors.New("objectstore: the ConfigMap does not exist")

// ErrNotConfigMap is the cause of an answer that is no ConfigMap: something other than the API server answered.
var ErrNotConfigMap = errors.New("objectstore: the answer is not a ConfigMap")

// Config is the setting of a [Store].
type Config struct {
	// Tracing are the OpenTelemetry providers of the store: with them enabled every request has a client span and
	// carries the trace context and the baggage of the context of the call, from the stock HTTP instrumentation
	// (client-go takes it as the WrapTransport of its setting). The zero value instruments nothing.
	Tracing tracing.Providers
	// RoundTripper replaces the transport of the store, with its dialer and its connection pool: WholeObjectsOnly,
	// newAnswerCap, newFileToken and Tracing stay around it. Nil means the transport of the store. It is for a caller
	// that owns the wire, such as a test that serves the requests from memory.
	RoundTripper http.RoundTripper
	// LookupEnv reads the service address of the cluster (KUBERNETES_SERVICE_HOST and KUBERNETES_SERVICE_PORT) for the
	// in-cluster access. Nil means [os.LookupEnv].
	LookupEnv func(string) (string, bool)
	// Wait is the pause between two streams of [Store.Watch]; nil is a timer.
	Wait poller.Waiter
	// Jitter returns a value in [0, 1) that spreads the pauses and the length of the streams; nil is the random source
	// of the system.
	Jitter func() float64
	// Namespace is the namespace of the ConfigMap.
	Namespace string
	// ConfigMap is the name of the ConfigMap: its data keys are the keys of the store.
	ConfigMap string
	// Endpoint is the address of the API server (https, or http for a loopback host). Empty means the service account
	// of the pod the relay runs in.
	Endpoint string
	// TokenFile is the file of the bearer token sent to Endpoint. It is read at every request, so that a rotated token
	// is picked up. Empty sends none.
	TokenFile string
	// ServiceAccountDir is where the in-cluster access reads token and ca.crt. Empty means
	// [DefaultServiceAccountDir].
	ServiceAccountDir string
	// Kubeconfig is the path of a kubeconfig file: the access of a relay that runs outside the cluster. Only this file
	// is read (never the KUBECONFIG variable or ~/.kube/config). Its server, CA, credentials and proxy are used as
	// client-go uses them, an exec plugin of a user entry included, which runs a command of the host. It goes without
	// Endpoint, TokenFile and CABundlePEM.
	Kubeconfig string
	// KubeContext is the context of the kubeconfig file; empty means its current-context. Only with Kubeconfig.
	KubeContext string
	// CABundlePEM are the certificate authorities that sign the API server of Endpoint, instead of the system roots.
	CABundlePEM []byte
	// MinTLSVersion is the lowest TLS version; zero means TLS 1.2.
	MinTLSVersion uint16
	// RequestTimeout bounds one Get or List from the request to the last byte of the answer. Zero means
	// [cloudtimeout.Default].
	RequestTimeout time.Duration
}

// Store is an [objectstore.ObjectStore] on the data of one Kubernetes ConfigMap. Every Get is one GET of the ConfigMap
// (`get` on that one ConfigMap is the permission it needs, never `list`): the keys of its data are the
// objects, and the key of a Get is the key of the data entry. The ETag, and the marker of a listing, is a hash of the
// value, so a write to another key of the ConfigMap changes nothing for this one. Kubernetes keeps no time for a single
// key: the modification time is the creation time of the ConfigMap.
//
// A key of binaryData is read like one of data (a ConfigMap holds no key in both). The retries of client-go are off:
// the reader owns the retries and their budget, so a throttled answer is not waited for inside the call.
//
// [Store.Watch] follows the ConfigMap with one stream, to tell the owner of a change at once; it is a hint on top of
// the reads and carries no state.
type Store struct {
	tracing   tracing.Providers
	client    rest.Interface
	closeIdle func()
	watches   map[int]context.CancelFunc
	pause     poller.Waiter
	jitter    func() float64
	state     *watchState
	namespace string
	name      string
	timeout   time.Duration
	nextWatch int
	mu        sync.Mutex
	closed    bool
	insecure  bool
}

// configMap is the part of the answer the store reads.
type configMap struct {
	Metadata struct {
		Created         time.Time `json:"creationTimestamp"`
		UID             string    `json:"uid"`
		ResourceVersion string    `json:"resourceVersion"`
	} `json:"metadata"`
	Data       map[string]string `json:"data"`
	BinaryData map[string][]byte `json:"binaryData"`
	Kind       string            `json:"kind"`
}

// answerCap bounds the body of a successful answer to [maxAnswerBytes]: client-go reads it whole.
type answerCap struct {
	next http.RoundTripper
}

type limited struct {
	io.Reader
	io.Closer
}

// New checks the setting and returns the store. It sends no request.
func New(cfg *Config) (*Store, error) {
	switch {
	case !storename.ValidKubeNamespace(cfg.Namespace):
		return nil, fmt.Errorf("%w: the namespace is not a valid Kubernetes name", objectstore.ErrInvalidConfig)
	case !storename.ValidKubeName(cfg.ConfigMap):
		return nil, fmt.Errorf("%w: the ConfigMap is not a valid Kubernetes name", objectstore.ErrInvalidConfig)
	case cfg.RequestTimeout < 0 || cfg.RequestTimeout > storekit.MaxCloudRequestTimeout:
		return nil, fmt.Errorf("%w: the request timeout is out of bounds", objectstore.ErrInvalidConfig)
	}

	restCfg, tokenFile, err := cfg.restConfig()
	if err != nil {
		return nil, err
	}

	insecure := restCfg.TLSClientConfig.Insecure

	httpClient, closeIdle, err := cfg.buildHTTPClient(restCfg, tokenFile)
	if err != nil {
		return nil, err
	}

	// a redirect to another host is refused: the credentials are sent to the host that was configured only
	httpClient.CheckRedirect = storekit.HTTPRedirectPolicy(storekit.DefaultHTTPMaxRedirects)

	// the REST client of the core API only: the typed clientset would link every API group into the relay
	restCfg.GroupVersion = &schema.GroupVersion{Version: "v1"}
	restCfg.APIPath = "/api"
	restCfg.NegotiatedSerializer = serializer.WithoutConversionCodecFactory{
		CodecFactory: serializer.NewCodecFactory(runtime.NewScheme()),
	}

	restClient, err := rest.RESTClientForConfigAndClient(restCfg, httpClient)
	if err != nil {
		closeIdle()

		return nil, fmt.Errorf("%w: the Kubernetes client cannot be built", objectstore.ErrInvalidConfig)
	}

	timeout := cfg.RequestTimeout
	if timeout == 0 {
		timeout = cloudtimeout.Default
	}

	return &Store{
		client:    restClient,
		closeIdle: closeIdle,
		namespace: cfg.Namespace,
		name:      cfg.ConfigMap,
		timeout:   timeout,
		watches:   map[int]context.CancelFunc{},
		state:     &watchState{},
		pause:     cfg.Wait,
		jitter:    cfg.Jitter,
		insecure:  insecure,
		tracing:   cfg.Tracing,
	}, nil
}

func (c *Config) buildHTTPClient(restCfg *rest.Config, tokenFile string) (*http.Client, func(), error) {
	closeIdle := func() {}

	var kubeBase func() http.RoundTripper

	if c.Kubeconfig != "" {
		kubeBase = c.wrapKubeconfig(restCfg)
	} else {
		transport, err := c.withTransport(restCfg, tokenFile)
		if err != nil {
			return nil, nil, err
		}

		if transport != nil {
			closeIdle = transport.CloseIdleConnections
		}
	}

	httpClient, err := rest.HTTPClientFor(restCfg)
	if err != nil {
		closeIdle()

		// the cause is dropped: it may quote a credential
		return nil, nil, fmt.Errorf("%w: the Kubernetes client cannot be built", objectstore.ErrInvalidConfig)
	}

	if kubeBase != nil {
		// the transport is client-go's own: it is the one whose idle connections are closed
		closeIdle = func() {
			if transport := kubeBase(); transport != nil {
				net.CloseIdleConnectionsFor(transport)
			}
		}
	}

	return httpClient, closeIdle, nil
}

// InsecureTLS tells that the kubeconfig file of the store turns the verification of the API server certificate off
// (insecure-skip-tls-verify): the owner of the store says so once at the start, and /info shows it.
func (s *Store) InsecureTLS() bool { return s.insecure }

// Format implements [fmt.Formatter]: every verb prints the ConfigMap and nothing of the setting.
func (s *Store) Format(f fmt.State, _ rune) {
	//nolint:errcheck // fmt.State.Write errors cannot be returned from Format
	_, _ = f.Write([]byte("ConfigMapStore{" + s.namespace + "/" + s.name + "}"))
}

// Close ends the watches of the store and releases the idle connections of the client.
func (s *Store) Close(context.Context) error {
	s.mu.Lock()
	s.closed = true

	for _, cancel := range s.watches {
		cancel()
	}

	s.mu.Unlock()

	s.closeIdle()

	return nil
}

// CloseIdleConnections closes the idle connections of the transport of the client.
func (s *Store) CloseIdleConnections() { s.closeIdle() }

// value returns the value of a key of data or binaryData.
func (c *configMap) value(key string) ([]byte, bool) {
	text, ok := c.Data[key]
	if ok {
		return []byte(text), true
	}

	raw, ok := c.BinaryData[key]

	return raw, ok
}

// Get implements [objectstore.ObjectStore]. See [Store] for the rules.
func (s *Store) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	if !storekit.ValidCloudKey(req.Key) {
		return objectstore.Object{}, &objectstore.FetchError{
			Err:    storekit.ErrCloudKeyRefused,
			Reason: objectstore.ReasonDenied,
		}
	}

	if req.VersionID != "" {
		return objectstore.Object{}, objectstore.ErrNotFound // a ConfigMap keeps no versions of its keys
	}

	doc, err := s.fetch(ctx)
	if err != nil {
		return objectstore.Object{}, err
	}

	value, ok := doc.value(req.Key)
	if !ok {
		return objectstore.Object{}, objectstore.ErrNotFound
	}

	etag := hashOf(value)

	switch {
	case req.ETag == etag:
		return objectstore.Object{}, objectstore.ErrNotModified
	case int64(len(value)) > max(req.Limit, 0):
		return objectstore.Object{}, objectstore.ErrTooLarge
	}

	return objectstore.Object{Bytes: value, ETag: etag, Modified: storekit.WholeSecond(doc.Metadata.Created)}, nil
}

// fetch reads the ConfigMap with one request (client-go retries nothing). A missing ConfigMap is
// [objectstore.ErrNotFound].
func (s *Store) fetch(ctx context.Context) (*configMap, error) {
	ctx, cancel := context.WithTimeout(storekit.WithOneRequest(ctx), s.timeout)
	defer cancel()

	began := s.state.began()

	body, err := s.client.Get().Namespace(s.namespace).Resource("configmaps").Name(s.name).
		SetHeader("Accept", "application/json").MaxRetries(0).Do(ctx).Raw()
	if err != nil {
		return nil, classify(ctx, err)
	}

	var doc configMap

	err = json.Unmarshal(body, &doc, jsonkit.Lenient())
	if err != nil || doc.Kind != "ConfigMap" {
		return nil, &objectstore.FetchError{Err: ErrNotConfigMap, Reason: objectstore.ReasonError, Retryable: true}
	}

	taken, back := s.state.admit(doc.Metadata.UID, doc.Metadata.ResourceVersion, began)
	if back {
		logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn,
			"the ConfigMap is at an older version than before, in several reads in a row: the cluster went back (a restored "+
				"etcd?) and the older state is applied", slog.String("namespace", s.namespace), slog.String("configMap", s.name))
	}

	if !taken {
		return nil, &objectstore.FetchError{Err: ErrStaleRead, Reason: objectstore.ReasonError, Retryable: true}
	}

	return &doc, nil
}

// hashOf is the ETag and the marker of a value.
func hashOf(value []byte) string {
	sum := sha256.Sum256(value)

	return hex.EncodeToString(sum[:])
}

// classify maps the error of a request to the results of [objectstore.ObjectStore]. No result holds an address.
func classify(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return fmt.Errorf("configmap read: %w", storekit.EndedFailure(ctx))
	}

	status, isStatus := errors.AsType[*apierrors.StatusError](err)
	if !isStatus {
		return fmt.Errorf("configmap read: %w", storekit.TransportFailure(err))
	}

	if status.Status().Code == http.StatusNotFound {
		// the container is missing, not an object of it: a failure of the source that the reader keeps the flags
		// through, logs once and shows in the status, and that ends when the ConfigMap is back
		return &objectstore.FetchError{Err: ErrConfigMapMissing, Reason: objectstore.ReasonError, Retryable: true}
	}

	var wait time.Duration

	seconds, suggested := apierrors.SuggestsClientDelay(err)
	if suggested {
		wait = min(time.Duration(max(seconds, 0))*time.Second, storekit.MaxCloudRetryAfter)
	}

	return fmt.Errorf("configmap read: %w", storekit.StatusResult(int(status.Status().Code), wait, false))
}

func newAnswerCap(next http.RoundTripper) answerCap {
	return answerCap{next: next}
}

// RoundTrip implements [http.RoundTripper].
func (a answerCap) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := a.next.RoundTrip(req)
	if err != nil {
		return nil, fmt.Errorf("kubernetes request: %w", err)
	}

	if resp.StatusCode < http.StatusMultipleChoices && !isWatchRequest(req) {
		resp.Body = limited{Reader: io.LimitReader(resp.Body, maxAnswerBytes), Closer: resp.Body}
	}

	return resp, nil
}

// isWatchRequest reports whether req opens a long-lived Kubernetes watch stream.
func isWatchRequest(req *http.Request) bool {
	return req != nil && req.URL != nil && req.URL.Query().Get("watch") == "true"
}
