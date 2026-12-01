// Package httpstore is the [objectstore.ObjectStore] on a plain HTTP server (static hosting, a CDN). It cannot list. It
// refuses a redirect to another origin, a lower scheme or an address with credentials, and holds its headers as
// secrets.
// No connection kind wires it to a flag source yet.
package httpstore
