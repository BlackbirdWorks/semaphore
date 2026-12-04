package bootstrap

import (
	"strings"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

// The names of two settings, in the paths of the errors.
const (
	cmFieldEndpoint = ".endpoint"
	cmFieldContext  = ".context"
)

// KubernetesConfigMapConnection is a connection of type kubernetesConfigMap: the flag set files and flag files are the
// data keys of one Kubernetes ConfigMap, read with one request for the ConfigMap. A key is the name of a data key, such
// as flags.yaml. The relay reaches the API server in one of three ways: a kubeconfig file (kubeconfig), an address with
// an optional token file (endpoint), or, with neither, the service account of its pod. A watch on the ConfigMap makes a
// change count at once instead of at the next poll.
type KubernetesConfigMapConnection struct {
	RequestLimit `yaml:",inline"`

	TLS      *HTTPTLS       `json:"tls,omitzero"      yaml:"tls,omitempty"`
	Timeouts *CloudTimeouts `json:"timeouts,omitzero" yaml:"timeouts,omitempty"`
	// Watch turns the watch on the ConfigMap on (the default) or off. With it a change of the ConfigMap is read at
	// once; the polling of the flag sources stays the safety net either way. It needs the get and watch verbs.
	Watch *bool `json:"watch,omitempty" jsonschema:"default=true" yaml:"watch,omitempty"`

	Type string `json:"type" jsonschema:"enum=kubernetesConfigMap" yaml:"type"`
	// Namespace is the namespace of the ConfigMap.
	Namespace string `json:"namespace,omitempty" yaml:"namespace,omitempty"`
	// ConfigMap is the name of the ConfigMap.
	ConfigMap string `json:"configMap,omitempty" yaml:"configMap,omitempty"`
	// Endpoint is the address of the API server, for a relay that runs outside the cluster, a proxy or a test:
	// https, or http for a loopback host. Without it the relay uses the service account of its pod.
	Endpoint string `json:"endpoint,omitempty" yaml:"endpoint,omitempty"`
	// TokenFile is the file with the bearer token that is sent to the endpoint. The file is read at every request,
	// so a token that is replaced is used at once. Only with endpoint.
	TokenFile string `json:"tokenFile,omitempty" yaml:"tokenFile,omitempty"`
	// Kubeconfig is the path of a kubeconfig file, for a relay that runs outside the cluster. Only this file is read:
	// the KUBECONFIG variable and ~/.kube/config are never consulted. The credentials of the file are used as client-go
	// uses them, including the exec plugin of a user entry (which runs a command of the host). Not with endpoint.
	Kubeconfig string `json:"kubeconfig,omitempty" yaml:"kubeconfig,omitempty"`
	// Context is the context of the kubeconfig file to use; empty means its current-context. Only with kubeconfig.
	Context string `json:"context,omitempty" yaml:"context,omitempty"`
}

// WatchEnabled tells whether the watch on the ConfigMap runs: on unless watch is set to false.
func (k *KubernetesConfigMapConnection) WatchEnabled() bool { return k.Watch == nil || *k.Watch }

func (k *KubernetesConfigMapConnection) applyDefaults() {
	if k.TLS == nil {
		k.TLS = &HTTPTLS{}
	}

	if k.TLS.MinVersion == "" {
		k.TLS.MinVersion = TLSVersion12
	}

	k.Timeouts = k.Timeouts.applyDefaults()
}

// validate checks the connection at the path.
func (k *KubernetesConfigMapConnection) validate(val *validator, path string) {
	switch {
	case k.Namespace == "":
		val.fail(path+".namespace", ErrMissingValue)
	case !storekit.ValidKubeNamespace(k.Namespace):
		val.failf(path+".namespace", ErrInvalidValue, "expected a Kubernetes namespace name")
	}

	switch {
	case k.ConfigMap == "":
		val.fail(path+".configMap", ErrMissingValue)
	case !storekit.ValidKubeName(k.ConfigMap):
		val.failf(path+".configMap", ErrInvalidValue, "expected a Kubernetes ConfigMap name")
	}

	k.validateAccess(val, path)

	if k.TLS != nil {
		val.oneOf(path+".tls.minVersion", k.TLS.MinVersion, TLSVersion12, TLSVersion13)
	}

	if k.Timeouts != nil && k.Timeouts.Request != nil &&
		*k.Timeouts.Request > Duration(storekit.MaxCloudRequestTimeout) {
		val.failf(path+".timeouts.request", ErrInvalidValue, "expected at most %s", storekit.MaxCloudRequestTimeout)
	}
}

// validateAccess checks the settings of the way to reach the cluster: a kubeconfig file, an endpoint, or the service
// account of the pod.
func (k *KubernetesConfigMapConnection) validateAccess(val *validator, path string) {
	switch {
	case k.Kubeconfig != "":
		k.withKubeconfig(val, path)
	case k.Context != "":
		val.failf(path+cmFieldContext, ErrNotAllowed, "a context belongs to a kubeconfig file: set kubeconfig")
	case k.Endpoint != "":
		err := storekit.ValidCloudEndpoint(k.Endpoint)
		if err != nil {
			// the message names the rule, never the URL
			val.failf(path+cmFieldEndpoint, ErrInvalidValue, "%s",
				strings.TrimPrefix(err.Error(), objectstore.ErrInvalidConfig.Error()+": "))
		}
	default:
		k.withoutEndpoint(val, path)
	}
}

// withoutEndpoint refuses the settings that belong to an endpoint: the service account of a pod brings its token and
// its CA.
func (k *KubernetesConfigMapConnection) withoutEndpoint(val *validator, path string) {
	if k.TokenFile != "" {
		val.failf(
			path+".tokenFile",
			ErrNotAllowed,
			"a service account brings its own token: set endpoint to use a token file",
		)
	}

	if k.TLS != nil && k.TLS.CABundleFile != "" {
		val.failf(
			path+".tls.caBundleFile",
			ErrNotAllowed,
			"a service account brings its own CA: set endpoint to use a CA bundle",
		)
	}
}

// withKubeconfig refuses the settings that the way of the kubeconfig file brings itself: its cluster entry has the
// address and the CA, its user entry the credentials, and client-go keeps TLS 1.2 as the lowest version.
func (k *KubernetesConfigMapConnection) withKubeconfig(val *validator, path string) {
	switch {
	case k.Endpoint != "":
		val.failf(
			path+cmFieldEndpoint,
			ErrNotAllowed,
			"the kubeconfig file names the API server: set endpoint or kubeconfig",
		)
	case k.TokenFile != "":
		val.failf(path+".tokenFile", ErrNotAllowed, "the kubeconfig file brings its own credentials")
	}

	if k.TLS != nil && k.TLS.CABundleFile != "" {
		val.failf(path+".tls.caBundleFile", ErrNotAllowed, "the kubeconfig file brings its own CA")
	}

	if k.TLS != nil && k.TLS.MinVersion == TLSVersion13 {
		val.failf(path+".tls.minVersion", ErrNotAllowed, "a kubeconfig client keeps the TLS 1.2 floor of client-go")
	}
}
