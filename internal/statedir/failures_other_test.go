//go:build !windows

package statedir_test

// platformFailures are the errors that only this system has: none on a system with the POSIX errno values only.
func platformFailures() []saveFailure { return nil }
