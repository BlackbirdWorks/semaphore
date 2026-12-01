// Package nilguard gives a usable value for an argument that a caller may leave nil: a context or a logger. The entry
// points of the library tolerate a nil there rather than panic, so that none of the components behind them needs to
// check.
package nilguard
