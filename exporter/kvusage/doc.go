// Package kvusage implements the transactional flush engine shared by KV usage exporters (Valkey and Redis).
// It folds usage events into per-flag-set transactions, tracks written records across partial failures, probes
// transaction support, settles ambiguous answers with short-lived delivery markers, and enforces bounded retry state.
//
// A flag set is cut into transactions (chunks) of [FlagsPerTransaction] flags. Every chunk of a flush ends in exactly
// one of three states, whatever happens to the other chunks of its flag set:
//
//   - applied: its counts are in the store; its records are settled and never sent again;
//   - dropped for good: the store refuses it for good; its counts are added once to [Engine.Dropped], its records are
//     settled and never sent again, in this flush or a later one;
//   - owed: the answer is not final; the chunk is sent again and its counts are not counted as dropped.
//
// What each answer of the store makes of a chunk:
//
//	answer                                        state          counted as dropped
//	EXEC answers, every command ok                applied        no
//	EXEC answers, some commands refused           applied        the refused commands, once
//	queue-time ERR, NOPERM or WRONGTYPE           dropped        the whole chunk, once
//	queue-time reply with no code word (a proxy's  owed          no (the code is UNKNOWN, never ERR)
//	  "upstream timeout")
//	MULTI refused, commands ran one by one        applied        the refused commands, once
//	MULTI refused, nothing ran                    owed           no
//	queue-time READONLY, or READONLY at EXEC      owed           no (the flush stops, see ReadOnly)
//	other queue-time refusal (LOADING, OOM, ...)  owed           no
//	only the marker command refused               owed (sent without marker)  no
//	lost answer or transport error                owed (settled by the marker, or resent)  no
//	answer count differs from the commands        owed (as a lost answer)  no
//
// Settled records of a flag set that is sent again are remembered in the written set, so a resend cuts only what is
// owed.
package kvusage
