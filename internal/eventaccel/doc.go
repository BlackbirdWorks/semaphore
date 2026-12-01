// Package eventaccel is the optional event accelerator of the polling flag source: an S3 event notification that
// names the watched object, delivered through an SQS queue, makes the reader poll now instead of at the end of its
// interval.
//
// The accelerator only asks. The reader polls on its own schedule whatever it hears, through the one loop that polls
// (the same reader, the same client of the connection); a notification that is lost, duplicated, malformed, about
// another object or another bucket, or a queue that is down, changes nothing of the polling.
package eventaccel
