// Package postgresstore is the flag source of a PostgreSQL database: a flag set file is one table (or the rows of one
// flag set of it), and the store answers with a virtual flag set file that it builds from the rows (one flag for each
// row, the way GO Feature Flag stores them). It is the only package of the flag sources that imports the PostgreSQL
// driver.
//
// # Reading only what changed
//
// A table opts in by having a timestamptz column updated_at ([UpdatedColumn], not a setting) and a BEFORE INSERT OR
// UPDATE row trigger that sets it and fires in normal operation for every update: enabled for the origin role (not
// ENABLE REPLICA TRIGGER), with no column list (not UPDATE OF) and no WHEN condition. The store finds out by asking the
// catalog at the first use and again every backstop interval, never by a failing statement. A table without them (every
// table made for GO Feature Flag) is read in full at every pass, exactly as before; the store logs one INFO line that
// says what is missing, and /info shows deltaUnavailable. A table that loses the trigger (dropped, disabled, changed)
// while the relay runs is found at the next check: one WARN, full reads at every pass, and deltas again when a later
// check passes.
//
// Migration, to run as the owner of the table. It can run again. The function is shared by the tables of a schema (the
// trigger names carry the table).
//
//	ALTER TABLE flags ADD COLUMN IF NOT EXISTS updated_at timestamptz NOT NULL DEFAULT clock_timestamp();
//
//	CREATE OR REPLACE FUNCTION semaphore_touch_updated_at() RETURNS trigger LANGUAGE plpgsql AS $$
//	BEGIN
//	    NEW.updated_at := clock_timestamp();
//	    RETURN NEW;
//	END $$;
//
//	DROP TRIGGER IF EXISTS flags_touch ON flags;
//	CREATE TRIGGER flags_touch BEFORE INSERT OR UPDATE ON flags
//	    FOR EACH ROW EXECUTE FUNCTION semaphore_touch_updated_at();
//
//	CREATE INDEX IF NOT EXISTS flags_changed ON flags (flagset, updated_at);
//
// ADD COLUMN with a volatile default (clock_timestamp()) rewrites the table under an ACCESS EXCLUSIVE lock, which a
// small flag table does not notice. For a large table add the column without a default, fill it in batches, then
// set the default and NOT NULL: ALTER TABLE flags ADD COLUMN updated_at timestamptz; UPDATE ... in batches; ALTER TABLE
// flags ALTER COLUMN updated_at SET DEFAULT clock_timestamp(); ALTER TABLE flags ALTER COLUMN updated_at SET NOT NULL.
// A row whose update time is NULL, infinity or -infinity is a row without an update time: once a read has seen it,
// every pass reads the whole table and one WARN says so. A held row that is changed to NULL or -infinity is not matched
// by the delta (a comparison with NULL or -infinity is not true) and does not change the count: it is served at the
// next backstop full read. A change to infinity is matched by the delta and read in full at once. CREATE INDEX is not
// CONCURRENTLY (use that for a table that is written to while it is built). The index on (flagset, updated_at) serves
// a key with a flag set (flags/one.json); a key for the whole table (flags.json) wants an index on (updated_at).
// Without an index the reads work, and a delta scans the table.
//
// The relay needs SELECT on the table, as before; the catalog statement needs nothing more.
//
// # The statement
//
// After the first full read a pass is ONE statement: a count of the distinct flag names of the file (of the flag set
// when the key has one), the rows with updated_at at or after the sync mark less the overlap, and the clock of the
// server (clock_timestamp()). Count and rows come from one snapshot, so they agree and no pass is a full read for
// nothing. A name whose config cannot be read is counted as the set counts it. The count costs one pass over the rows
// of the file; the delta uses the index. The update times are read as UTC milliseconds, the server clock goes to
// [deltaset.Read].StoreNow, and the sets run in [deltaset.CountMode]: a delete leaves no trace, so a count that
// differs from the flags held makes the next read a full one (no tombstones).
//
// # What the update time can and cannot show
//
// The trigger stamps a row with the clock at the statement that writes it (clock_timestamp(), never now(), which is the
// start of the transaction). A stamp is not in commit order, so a delta can miss a write. The store reads the whole
// table every ten minutes (the backstop; the read of every pass before this change), which bounds all of these:
//
//   - a writer transaction that stays open longer than the overlap (two minutes) after its write: an INSERT or a DELETE
//     is found at the first pass after the commit, by the count; an UPDATE of a flag the relay holds is served at the
//     next backstop full read, up to ten minutes late;
//   - a restore that brings back rows with older update times and the same number of rows: served at the next
//     backstop full read (touch the rows, or restart the relay, to have it at once);
//   - a held row whose update time is changed to NULL or -infinity (a write that bypasses the trigger): served at the
//     next backstop full read;
//   - a writer that changes a row and keeps its update time (a trigger that stamps inserts only): a backstop full read
//     that finds a held row with another definition at the same update time logs one WARN, and the file is read in
//     full at every pass until a quiet interval has passed after a later catalog attempt and no full read shows it
//     again (the attempt counts even when it failed and the held answer stood: no successful probe is required);
//   - a transaction shorter than the overlap costs nothing.
//
// The Modified time of the answer is the largest update time of the rows served now, so it can go down after a hard
// delete of the newest row. That is safe only while the store has no [objectstore.Lister] and sets no Marker: nothing
// compares one Modified with an earlier one.
//
// A hot standby is read in full at every pass (one line says why): the stamps come from the primary and the replica
// lags behind it, so they cannot mark a sync. Every snapshot carries pg_is_in_recovery(), so a connection that
// reaches a
// standby (a multi-host URI) is found at its first pass, not at the next catalog check. This is not verified against a
// real standby.
//
// A table whose trigger never moves the stamp and that is written less often than every ten minutes cycles between
// full reads and deltas (two log lines about every twenty minutes), and a write is served up to ten minutes late.
//
// Write flags in short transactions. A scheme that is commit-ordered (the transaction id horizon of the snapshot) would
// close the long-transaction window exactly and is not used here.
//
// # Rows
//
// A row whose config is not a JSON object keeps the definition held for its flag name (the flag is absent when none is
// held, as on a cold start); one ERROR line says how many rows, never which. A row without a flag name is left out.
// A flag name in several rows (a key without a flag set that spans flag sets, or a table without a unique constraint)
// takes the definition that sorts last in a full read. The snapshot also counts the rows with a name: when there are
// more rows than distinct names, a delta cannot tell the winner of a name from the rows outside its window (a change of
// the losing row, a delete of the winning one), so such a file is read in full at every pass, one WARN says so and the
// stats show deltaUnavailable until every name has one row again.
package postgresstore
