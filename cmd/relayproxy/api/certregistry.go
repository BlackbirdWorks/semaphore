package api

import (
	"slices"
	"strings"
	"sync"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/model"
)

// certRegistry holds what /info says of the certificate of each TLS listener. It is shared by the copies of a Server.
type certRegistry struct {
	byName map[string]model.ListenerInfo
	mu     sync.RWMutex
}

func (r *certRegistry) set(info model.ListenerInfo) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.byName == nil {
		r.byName = map[string]model.ListenerInfo{}
	}

	r.byName[info.Name] = info
}

// snapshot is the listeners by name; nil when no listener serves TLS.
func (r *certRegistry) snapshot() []model.ListenerInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var out []model.ListenerInfo
	for _, info := range r.byName {
		out = append(out, info)
	}

	slices.SortFunc(out, func(a, b model.ListenerInfo) int { return strings.Compare(a.Name, b.Name) })

	return out
}
