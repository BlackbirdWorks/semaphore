package bootstrap

import (
	"strings"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
)

// DefaultGitHubBranch is the branch of a github connection that sets none.
const DefaultGitHubBranch = "main"

// GitHubConnection is a connection of type github: the flag set files and flag files are files of one branch of a
// GitHub repository, read through the contents API with the ETag. A key is the path of a file in the repository.
type GitHubConnection struct {
	RequestLimit `yaml:",inline"`

	TLS      *HTTPTLS      `json:"tls,omitempty"      yaml:"tls,omitempty"`
	Timeouts *HTTPTimeouts `json:"timeouts,omitempty" yaml:"timeouts,omitempty"`

	Type string `json:"type" jsonschema:"enum=github" yaml:"type"`
	// RepositorySlug is the repository: owner/repo.
	RepositorySlug string `json:"repositorySlug,omitempty" yaml:"repositorySlug,omitempty"`
	// Branch is the branch, tag or commit that is read. Default main.
	Branch string `json:"branch,omitempty" jsonschema:"default=main" yaml:"branch,omitempty"`
	// Endpoint is the API address of GitHub Enterprise Server, for example https://github.example.com/api/v3. Default
	// https://api.github.com. https, or http for a loopback host.
	Endpoint string `json:"endpoint,omitempty" yaml:"endpoint,omitempty"`
	// GithubToken is the access token, as a secret reference: a fine-grained personal access token with read access
	// to Contents is enough. Without it only public repositories can be read.
	GithubToken Secret `json:"githubToken,omitzero" yaml:"githubToken,omitempty"`
}

func (g *GitHubConnection) applyDefaults() {
	if g.TLS == nil {
		g.TLS = &HTTPTLS{}
	}

	if g.TLS.MinVersion == "" {
		g.TLS.MinVersion = TLSVersion12
	}

	if g.Branch == "" {
		g.Branch = DefaultGitHubBranch
	}

	g.Timeouts = g.Timeouts.applyDefaults()
}

// validate checks the connection at the path.
func (g *GitHubConnection) validate(val *validator, path string) {
	owner, repo, ok := strings.Cut(g.RepositorySlug, "/")

	switch {
	case g.RepositorySlug == "":
		val.fail(path+".repositorySlug", ErrMissingValue)
	case !ok || owner == "" || repo == "" || strings.Contains(repo, "/") || strings.Contains(g.RepositorySlug, ".."):
		val.failf(path+".repositorySlug", ErrInvalidValue, "expected owner/repo")
	}

	if g.Endpoint != "" {
		err := storekit.ValidHTTPBaseURL(g.Endpoint, false)
		if err != nil {
			// the message names the rule, never the URL
			val.failf(path+".endpoint", ErrInvalidValue, "%s",
				strings.TrimPrefix(err.Error(), objectstore.ErrInvalidConfig.Error()+": "))
		}
	}

	val.secret(path+".githubToken", g.GithubToken)

	if g.TLS != nil {
		val.oneOf(path+".tls.minVersion", g.TLS.MinVersion, TLSVersion12, TLSVersion13)
	}

	validateHTTPTimeouts(val, path+".timeouts", g.Timeouts)
}
