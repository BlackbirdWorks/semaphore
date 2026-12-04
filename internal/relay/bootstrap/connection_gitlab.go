package bootstrap

import "github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"

// DefaultGitLabBranch is the branch of a gitlab connection that sets none.
const DefaultGitLabBranch = "main"

// GitLabConnection is a connection of type gitlab: the flag set files and flag files are files of one branch of a
// GitLab project, read through the repository files API. A key is the path of a file in the repository.
type GitLabConnection struct {
	RequestLimit `yaml:",inline"`

	TLS      *HTTPTLS      `json:"tls,omitzero"      yaml:"tls,omitempty"`
	Timeouts *HTTPTimeouts `json:"timeouts,omitzero" yaml:"timeouts,omitempty"`
	// Client sets the plain options of the HTTP transport of this connection (maxIdleConns, maxIdleConnsPerHost,
	// maxConnsPerHost, idleConnTimeout, expectContinueTimeout, disableKeepAlives, forceAttemptHTTP2, readBufferSize,
	// writeBufferSize). The decoding is strict and typed; a key that has a setting of its own (timeouts), the proxy,
	// the dialer, TLS and the size limits are refused. See docs/relay-proxy/connection-client-settings.md.
	Client map[string]any `json:"client,omitempty" yaml:"client,omitempty"`

	Type string `json:"type" jsonschema:"enum=gitlab" yaml:"type"`
	// RepositorySlug is the path of the project: group/project, or group/subgroup/project, or a numeric project ID.
	RepositorySlug string `json:"repositorySlug,omitempty" yaml:"repositorySlug,omitempty"`
	// Branch is the branch, tag or commit that is read. Default main.
	Branch string `json:"branch,omitempty" jsonschema:"default=main" yaml:"branch,omitempty"`
	// Endpoint is the address of GitLab without /api/v4: for a self-managed instance https://gitlab.example.com or
	// https://example.com/gitlab. Default https://gitlab.com. https, or http for a loopback host.
	Endpoint string `json:"endpoint,omitempty" yaml:"endpoint,omitempty"`
	// GitlabToken is the access token, as a secret reference: a project, group or personal access token with the
	// read_repository scope. Without it only public projects can be read.
	GitlabToken Secret `json:"gitlabToken,omitzero" yaml:"gitlabToken,omitempty"`
}

func (g *GitLabConnection) applyDefaults() {
	g.TLS, g.Branch, g.Timeouts = applyAPIDefaults(g.TLS, g.Branch, DefaultGitLabBranch, g.Timeouts)
}

// validate checks the connection at the path.
func (g *GitLabConnection) validate(val *validator, path string) {
	switch {
	case g.RepositorySlug == "":
		val.fail(path+".repositorySlug", ErrMissingValue)
	case !storekit.ValidProjectSlug(g.RepositorySlug):
		val.failf(path+".repositorySlug", ErrInvalidValue, "expected group/project or a numeric project ID")
	}

	validateAPIConnection(val, path, g.Endpoint, g.TLS, g.Timeouts)
	val.secret(path+".gitlabToken", g.GitlabToken)
}
