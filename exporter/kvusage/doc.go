// Package kvusage implements the transactional flush engine shared by KV usage exporters (Valkey and Redis).
// It folds usage events into per-flag-set transactions, tracks written records across partial failures, probes
// transaction support, settles ambiguous answers with short-lived delivery markers, and enforces bounded retry state.
package kvusage
