package bootstrap

// KubernetesConfigMapConnection is a connection of type kubernetesConfigMap: the flag set files and flag files are the
// data keys of one Kubernetes ConfigMap, read with one request for the ConfigMap. A key is the name of a data key, such
// as flags.yaml. The relay reaches the API server in one of three ways: a kubeconfig file (kubeconfig), an address with
// an optional token file (endpoint), or, with neither, the service account of its pod. A watch on the ConfigMap makes a
// change count at once instead of at the next poll.
type KubernetesConfigMapConnection struct {
	RequestLimit `yaml:",inline"`

	TLS      *HTTPTLS       `json:"tls,omitzero"      validate:"omitempty" yaml:"tls,omitempty"`
	Timeouts *CloudTimeouts `json:"timeouts,omitzero" validate:"omitempty" yaml:"timeouts,omitempty"`
	// Watch turns the watch on the ConfigMap on (the default) or off. With it a change of the ConfigMap is read at
	// once; the polling of the flag sources stays the safety net either way. It needs the get and watch verbs.
	Watch *bool `json:"watch,omitempty" jsonschema:"default=true" validate:"-" yaml:"watch,omitempty"`

	Type string `json:"type" jsonschema:"enum=kubernetesConfigMap" validate:"-" yaml:"type"`
	// Namespace is the namespace of the ConfigMap.
	Namespace string `json:"namespace,omitempty" validate:"required,kubenamespace" yaml:"namespace,omitempty"`
	// ConfigMap is the name of the ConfigMap.
	ConfigMap string `json:"configMap,omitempty" validate:"required,kubename" yaml:"configMap,omitempty"`
	// Endpoint is the address of the API server, for a relay that runs outside the cluster, a proxy or a test:
	// https, or http for a loopback host. Without it the relay uses the service account of its pod.
	Endpoint string `json:"endpoint,omitempty" validate:"-" yaml:"endpoint,omitempty"`
	// TokenFile is the file with the bearer token that is sent to the endpoint. The file is read at every request,
	// so a token that is replaced is used at once. Only with endpoint.
	TokenFile string `json:"tokenFile,omitempty" validate:"-" yaml:"tokenFile,omitempty"`
	// Kubeconfig is the path of a kubeconfig file, for a relay that runs outside the cluster. Only this file is read:
	// the KUBECONFIG variable and ~/.kube/config are never consulted. The credentials of the file are used as client-go
	// uses them, including the exec plugin of a user entry (which runs a command of the host). Not with endpoint.
	Kubeconfig string `json:"kubeconfig,omitempty" validate:"-" yaml:"kubeconfig,omitempty"`
	// Context is the context of the kubeconfig file to use; empty means its current-context. Only with kubeconfig.
	Context string `json:"context,omitempty" validate:"-" yaml:"context,omitempty"`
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
