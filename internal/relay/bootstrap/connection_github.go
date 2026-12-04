package bootstrap

import (
	"strings"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

// DefaultGitHubBranch is the branch of a github connection that sets none.
const DefaultGitHubBranch = "main"

// GitHubConnection is a connection of type github: the flag set files and flag files are files of one branch of a
// GitHub repository, read through the contents API with the ETag. A key is the path of a file in the repository.
type GitHubConnection struct {
	RequestLimit `yaml:",inline"`

	TLS      *HTTPTLS      `json:"tls,omitzero"      yaml:"tls,omitempty"`
	Timeouts *HTTPTimeouts `json:"timeouts,omitzero" yaml:"timeouts,omitempty"`
	// Client sets the plain options of the HTTP transport of this connection (maxIdleConns, maxIdleConnsPerHost,
	// maxConnsPerHost, idleConnTimeout, expectContinueTimeout, disableKeepAlives, forceAttemptHTTP2, readBufferSize,
	// writeBufferSize). The decoding is strict and typed; a key that has a setting of its own (timeouts), the proxy,
	// the dialer, TLS and the size limits are refused. See docs/relay-proxy/connection-client-settings.md.
	Client map[string]any `json:"client,omitempty" yaml:"client,omitempty"`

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
	// AppPrivateKey is the private key of the GitHub App (PEM), as a secret reference: never inline in a flag set file.
	// With AppID and InstallationID it is GitHub App authentication, instead of githubToken: set all three or none.
	// The relay signs a JWT with the key, exchanges it for an installation token with read access to Contents, and
	// renews that token in memory before it expires.
	AppPrivateKey Secret `json:"appPrivateKey,omitzero" yaml:"appPrivateKey,omitempty"`
	// AppID is the ID of the GitHub App.
	AppID int64 `json:"appId,omitempty" yaml:"appId,omitempty"`
	// InstallationID is the ID of the installation of the App on the repository.
	InstallationID int64 `json:"installationId,omitempty" yaml:"installationId,omitempty"`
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
	val.secret(path+".appPrivateKey", g.AppPrivateKey)
	g.validateAuth(val, path)
}

// validateAuth checks that the connection has the token or the App settings, never both and never a part of the App
// settings.
func (g *GitHubConnection) validateAuth(val *validator, path string) {
	set := 0

	for _, given := range []bool{g.AppID != 0, g.InstallationID != 0, g.AppPrivateKey.IsSet()} {
		if given {
			set++
		}
	}

	switch {
	case set == 0:
	case g.GithubToken.IsSet():
		val.failf(path, ErrInvalidValue,
			"githubToken and the App settings (appId, installationId, appPrivateKey) are exclusive")
	case set < 3 || g.AppID < 0 || g.InstallationID < 0:
		val.failf(path, ErrInvalidValue, "appId, installationId and appPrivateKey must all be set, with positive ids")
	}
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
