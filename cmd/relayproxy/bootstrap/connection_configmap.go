package bootstrap

import (
	"strings"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
)

// KubernetesConfigMapConnection is a connection of type kubernetesConfigMap: the flag set files and flag files are the
// data keys of one Kubernetes ConfigMap, read with one request for the ConfigMap. A key is the name of a data key, such
// as flags.yaml. Without an endpoint the relay reaches the API server with the service account of its pod.
type KubernetesConfigMapConnection struct {
	RequestLimit `yaml:",inline"`

	TLS      *HTTPTLS       `json:"tls,omitempty"      yaml:"tls,omitempty"`
	Timeouts *CloudTimeouts `json:"timeouts,omitempty" yaml:"timeouts,omitempty"`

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
}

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

	if k.Endpoint != "" {
		err := storekit.ValidCloudEndpoint(k.Endpoint)
		if err != nil {
			// the message names the rule, never the URL
			val.failf(path+".endpoint", ErrInvalidValue, "%s",
				strings.TrimPrefix(err.Error(), objectstore.ErrInvalidConfig.Error()+": "))
		}
	} else {
		k.withoutEndpoint(val, path)
	}

	if k.TLS != nil {
		val.oneOf(path+".tls.minVersion", k.TLS.MinVersion, TLSVersion12, TLSVersion13)
	}

	if k.Timeouts != nil && k.Timeouts.Request != nil &&
		*k.Timeouts.Request > Duration(storekit.MaxCloudRequestTimeout) {
		val.failf(path+".timeouts.request", ErrInvalidValue, "expected at most %s", storekit.MaxCloudRequestTimeout)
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
