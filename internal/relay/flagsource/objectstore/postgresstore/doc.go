// Package postgresstore is the flag source of a PostgreSQL database: a flag set file is one table (or the rows of one
// flag set of it), and the store answers with a virtual flag set file that it builds from the rows (one flag for each
// row, the way GO Feature Flag stores them). It is the only package of the flag sources that imports the PostgreSQL
// driver.
//
// # Reading only what changed
//
// A table opts in by having a timestamptz column updated_at ([UpdatedColumn], not a setting) and an enabled BEFORE
// INSERT OR UPDATE row trigger that sets it. The store finds out once per table by asking the catalog (and again after
// the backstop interval while the table lacks them, or when a read fails for an undefined column), never by a failing
// statement. A table without them (every table made for GO Feature Flag) is read in full at every pass, exactly as
// before; the store logs one INFO line that says what is missing, and /info shows deltaUnavailable.
//
// Migration, to run as the owner of the table:
//
//	ALTER TABLE flags ADD COLUMN updated_at timestamptz NOT NULL DEFAULT clock_timestamp();
//
//	CREATE FUNCTION flags_touch() RETURNS trigger LANGUAGE plpgsql AS $$
//	BEGIN
//	    NEW.updated_at := clock_timestamp();
//	    RETURN NEW;
//	END $$;
//
//	CREATE TRIGGER flags_touch BEFORE INSERT OR UPDATE ON flags
//	    FOR EACH ROW EXECUTE FUNCTION flags_touch();
//
//	CREATE INDEX flags_changed ON flags (flagset, updated_at);
//
// The relay needs SELECT on the table, as before; the catalog statement needs nothing more. Without the index the
// reads work, and a delta scans the table.
//
// # The statement
//
// After the first full read a pass is ONE statement: a count of the rows of the file (count of flag names, of the
// flag set when the key has one), the rows with updated_at at or after the sync mark less the overlap, and the clock of
// the server (clock_timestamp()). Count and rows come from one snapshot, so they agree and no pass is a full read for
// nothing. The count costs one pass over the rows of the file (an index-only scan when an index covers the flag
// set and the flag name); the delta uses the index on (flagset, updated_at). The update times are read as UTC
// milliseconds, the server clock goes to [deltaset.Read].StoreNow, and the sets run in [deltaset.CountMode]: a delete
// leaves no trace, so a count that differs from the flags held makes the next read a full one (no tombstones).
//
// # What the update time can and cannot show
//
// The trigger stamps a row with the clock at the statement that writes it (clock_timestamp(), never now(), which is the
// start of the transaction). A stamp is not in commit order: a writer transaction that stays open longer than the
// overlap (two minutes) after its write, while other writers commit later rows and the relay reads, commits a row whose
// stamp is already before the sync mark less the overlap. What that costs:
//
//   - an INSERT or a DELETE is found at the first pass after the commit, by the count (one full read);
//   - an UPDATE of a flag the relay holds is found by the next backstop full read (one hour by default) and not before;
//   - a transaction shorter than the overlap costs nothing.
//
// Write flags in short transactions. Schemes that are commit-ordered (the transaction id horizon of the snapshot)
// would need a different sync mark than a time and a scan of the table, and are not used.
//
// A table that already has an updated_at timestamptz column and a BEFORE row trigger that does not keep it current
// (for instance an application that sets it on insert only) is read as if it did: its updates are found at the
// backstop. Rename that column, or have the trigger set it.
//
// # Rows
//
// A row whose config is not a JSON object keeps the definition held for its flag name (the flag is absent when none is
// held, as on a cold start); one ERROR line says how many rows, never which. A row without a flag name is left out.
// A flag name in several rows of a key without a flag set takes the definition that sorts last in a full read.
package postgresstore
