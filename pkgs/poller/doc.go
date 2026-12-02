// Package poller is the one loop that the module runs on a schedule: a tick function, a wait between ticks with an
// optional spread (jitter), a longer wait after a failed tick (a [Backoff] that grows and resets on success), an
// optional wake channel that ends the wait at once, and a stop by context.
//
// [Run] blocks and owns nothing: the caller owns the goroutine. When Run returns the tick function is not running and
// will not be called again. A tick that panics is not recovered: the panic goes up through Run to the caller, which
// decides what a failed loop means. All waits go through one [Waiter], so a test that replaces it (or runs the loop in
// a testing/synctest bubble with the default one) drives the time.
package poller
