// Package urlredact keeps a secret that a URL carries (a token in the path, credentials in the user info or the query)
// out of an error or a log line.
//
// The rule of this package: a URL in a log, an error or a status shows its scheme, host and path, never the user info,
// the query or the fragment ([WithoutSecrets], [RedactURL], [RedactURLError]). A kind whose PATH is the secret (a
// Slack, Discord or Microsoft Teams webhook, a generic webhook) shows scheme and host only
// ([RedactSecretPathError]). A secret in the path of any other kind is shown: do not put one there. The scan of a
// plain-text error finds a URL by its scheme (`https://...`): a URL written without one (`host:443/path?sig=x`) is not
// recognised, because guessing it would rewrite ordinary text.
package urlredact
