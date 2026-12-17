package k8sretriever

import (
	"context"
	"errors"
	"fmt"
	"sync"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

var (
	errKey = errors.New("key")
)

// Retriever is a configuration struct for a Kubernetes retriever.
type Retriever struct {
	ClientConfig rest.Config
	client       kubernetes.Interface
	// mu guards client; it is never held across a call to the cluster.
	mu            sync.Mutex
	Namespace     string
	ConfigMapName string
	Key           string
}

// Retrieve is the function in charge of fetching the flag configuration.
func (s *Retriever) Retrieve(ctx context.Context) ([]byte, error) {
	client, clientErr := s.ensureClient()
	if clientErr != nil {
		return nil, fmt.Errorf("unable to create client, error: %w", clientErr)
	}

	configMap, err := client.CoreV1().
		ConfigMaps(s.Namespace).
		Get(ctx, s.ConfigMapName, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf(
			"unable to read from config map %s.%s, error: %w", s.ConfigMapName, s.Namespace, err,
		)
	}

	content, ok := configMap.Data[s.Key]
	if !ok {
		return nil, fmt.Errorf("%w %s not existing in config map %s.%s", errKey,
			s.Key,
			s.ConfigMapName,
			s.Namespace,
		)
	}

	return []byte(content), nil
}

// SetClient sets the Kubernetes client to use instead of the one built from ClientConfig.
func (s *Retriever) SetClient(client kubernetes.Interface) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.client = client
}

// ensureClient returns the Kubernetes client of the retriever, creating it when it is not already set.
func (s *Retriever) ensureClient() (kubernetes.Interface, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.client != nil {
		return s.client, nil
	}

	client, err := kubernetes.NewForConfig(&s.ClientConfig)
	if err != nil {
		return nil, fmt.Errorf("create Kubernetes client: %w", err)
	}

	s.client = client

	return client, nil
}
