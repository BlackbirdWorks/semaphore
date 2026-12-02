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
	g.TLS, g.Branch, g.Timeouts = applyAPIDefaults(g.TLS, g.Branch, DefaultGitHubBranch, g.Timeouts)
}

// applyAPIDefaults gives the settings that the API connections (github, gitlab, bitbucket) share their defaults: the
// TLS version, the branch and the timeouts.
func applyAPIDefaults(
	tlsCfg *HTTPTLS, branch, defaultBranch string, timeouts *HTTPTimeouts,
) (*HTTPTLS, string, *HTTPTimeouts) {
	if tlsCfg == nil {
		tlsCfg = &HTTPTLS{}
	}

	if tlsCfg.MinVersion == "" {
		tlsCfg.MinVersion = TLSVersion12
	}

	if branch == "" {
		branch = defaultBranch
	}

	return tlsCfg, branch, timeouts.applyDefaults()
}

// validate checks the connection at the path.
func (g *GitHubConnection) validate(val *validator, path string) {
	switch {
	case g.RepositorySlug == "":
		val.fail(path+".repositorySlug", ErrMissingValue)
	case !storekit.ValidRepositorySlug(g.RepositorySlug):
		val.failf(path+".repositorySlug", ErrInvalidValue, "expected owner/repo")
	}

	validateAPIConnection(val, path, g.Endpoint, g.TLS, g.Timeouts)
	val.secret(path+".githubToken", g.GithubToken)
}

// validateAPIConnection checks the settings that the API connections (github, gitlab, bitbucket) share: the endpoint,
// which must be an https (or loopback http) address without credentials, the TLS version and the timeouts.
func validateAPIConnection(val *validator, path, endpoint string, tlsCfg *HTTPTLS, timeouts *HTTPTimeouts) {
	if endpoint != "" {
		err := storekit.ValidHTTPBaseURL(endpoint, false)
		if err != nil {
			// the message names the rule, never the URL
			val.failf(path+".endpoint", ErrInvalidValue, "%s",
				strings.TrimPrefix(err.Error(), objectstore.ErrInvalidConfig.Error()+": "))
		}
	}

	if tlsCfg != nil {
		val.oneOf(path+".tls.minVersion", tlsCfg.MinVersion, TLSVersion12, TLSVersion13)
	}

	validateHTTPTimeouts(val, path+".timeouts", timeouts)
}
