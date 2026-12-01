package bootstrap

// ControlPlane holds what is left of the control plane section: the optional cache directory.
//
// The cache directory is a cache. The relay writes what it serves there and reads it at start, so that a start while
// the
// store is down serves the last generation. No rule of correctness or security depends on it; a relay without it works
// the same.
type ControlPlane struct {
	CacheDir string `json:"cacheDir,omitempty" yaml:"cacheDir,omitempty"`
}
