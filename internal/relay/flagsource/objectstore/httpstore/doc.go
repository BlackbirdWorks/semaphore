// Package httpstore is the [objectstore.ObjectStore] on a plain HTTP server (static hosting, a CDN). It cannot list. It
// refuses a redirect to another origin, a lower scheme or an address with credentials, and holds its headers as
// secrets.
// An http connection is a flag source whose sources name their flag set files by key.
// [GitHubConfig] sets the same store up for the contents API of a GitHub repository (the address, the raw media type,
// the branch and the rate limit answers of GitHub). It cannot list either.
package httpstore
