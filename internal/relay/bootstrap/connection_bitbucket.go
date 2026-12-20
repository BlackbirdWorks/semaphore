package bootstrap

import (
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

// DefaultBitbucketBranch is the branch of a bitbucket connection that sets none.
const DefaultBitbucketBranch = "main"

// BitbucketConnection is a connection of type bitbucket: the flag set files and flag files are files of one branch of
// a Bitbucket Cloud repository, read through the source API. A key is the path of a file in the repository.
type BitbucketConnection struct {
	RequestLimit      `yaml:",inline"`
	HTTPClientSection `yaml:",inline"`

	TLS      *HTTPTLS      `json:"tls,omitzero"      yaml:"tls,omitempty"`
	Timeouts *HTTPTimeouts `json:"timeouts,omitzero" yaml:"timeouts,omitempty"`

	Type string `json:"type" jsonschema:"enum=bitbucket" validate:"-" yaml:"type"`
	// RepositorySlug is the repository: workspace/repo.
	RepositorySlug string `json:"repositorySlug,omitempty" validate:"-" yaml:"repositorySlug,omitempty"`
	// Branch is the branch, tag or commit that is read. Default main.
	Branch string `json:"branch,omitempty" jsonschema:"default=main" validate:"-" yaml:"branch,omitempty"`
	// Endpoint is the API address, without /2.0. Default https://api.bitbucket.org. https, or http for a loopback host.
	Endpoint string `json:"endpoint,omitempty" validate:"-" yaml:"endpoint,omitempty"`
	// BitbucketToken is the access token, as a secret reference: a repository or workspace access token with read
	// access to the repository. Without it only public repositories can be read.
	BitbucketToken Secret `json:"bitbucketToken,omitzero" yaml:"bitbucketToken,omitempty"`
}

func (b *BitbucketConnection) applyDefaults() {
	b.TLS, b.Branch, b.Timeouts = applyAPIDefaults(b.TLS, b.Branch, DefaultBitbucketBranch, b.Timeouts)
}

// validate checks the connection at the path.
func (b *BitbucketConnection) validate(val *validator, path string) {
	switch {
	case b.RepositorySlug == "":
		val.fail(path+".repositorySlug", ErrMissingValue)
	case !storekit.ValidRepositorySlug(b.RepositorySlug):
		val.failf(path+".repositorySlug", ErrInvalidValue, "expected workspace/repo")
	}

	validateAPIConnection(val, path, b.Endpoint, b.Timeouts)
	val.tagged(path, b)
}
