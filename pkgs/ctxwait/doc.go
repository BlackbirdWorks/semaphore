// Package ctxwait waits for a duration or for the end of a context, whichever comes first. It is the one timer wait of
// the module: the packages that need a wait they can replace in a test keep a field of this function's type and
// default it to [Sleep]. [Group] is the other wait: it joins goroutines within a context, so that a stop never waits
// for ever.
package ctxwait
