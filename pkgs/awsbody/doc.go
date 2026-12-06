// Package awsbody keeps the connections of the AWS SDK clients alive when the answer to a request arrives before
// the request body is done.
//
// The body of a request of smithy-go has a WriteTo method that fails with [io.EOF] once the SDK has closed the body,
// and the SDK closes it as soon as the response arrives. net/http reads the body one more time after it has sent it
// (to see that it has no more bytes); when the server has already answered, that read hits the closed body, net/http
// takes the error for a failed write and closes the connection while the SDK reads the answer: the call fails with
// "use of closed network connection", or the connection is lost for the next call. A body that only has Read
// answers [io.EOF] after it was closed, which net/http accepts.
//
// [Config] adds a build-step middleware that hides WriteTo from the request stream. Every AWS service client of the
// repository is built from a configuration that went through it (the connection factory applies it to the
// configurations it builds, and the exporters and retrievers apply it to the configuration they use); a guard in
// internal/archtest fails for a client that is not.
package awsbody
