package pgfake

import (
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// kind is the shape of a statement.
type kind int

const (
	kindRows kind = iota
	kindSnapshot
)

const (
	// qualified is the number of parts of a name with a schema.
	qualified = 2
	// snapshotColumns is the number of columns of the snapshot statement; the first four carry the count, the rows,
	// the clock and the recovery state.
	snapshotColumns = 9
	// carried is the number of columns that the count, the rows, the clock and the recovery state take of each row.
	carried = 4
	oidInt8 = 20
	// int8Size is the size of a bigint on the wire.
	int8Size = 8
	// updatedColumn is the update column of the flag source.
	updatedColumn = "updated_at"
	probePrefix   = "SELECT to_regclass($1) IS NOT NULL, "
	// anyIdent is a quoted identifier that captures nothing.
	anyIdent = `"(?:[^"]|"")+"`
)

// The snapshot statement of the flag source: the count of the rows of the file and the rows changed since, in one
// statement. The where clause of the changed rows is read in a second step.
var snapshotStatement = regexp.MustCompile(
	`^SELECT s\.n, s\.r, floor\(extract\(epoch FROM clock_timestamp\(\)\) \* 1000\)::bigint, ` +
		`pg_catalog\.pg_is_in_recovery\(\), d\.c_present, ` +
		`d\.c_name, d\.c_config, d\.c_over, d\.c_upd FROM \(SELECT (count\(DISTINCT ` + ident + `\)) AS n, count\(` +
		anyIdent + `\) AS r FROM ` + rel + `(?: WHERE ` + ident + ` = \$2)?\) s LEFT JOIN \(SELECT ` + ident +
		` AS c_name, CASE WHEN octet_length\(` + ident + `::text\) > \$1::bigint THEN NULL ELSE ` + ident +
		` END AS c_config, octet_length\(` + ident + `::text\) > \$1::bigint AS c_over, CASE WHEN ` +
		`isfinite\("updated_at"\) THEN floor\(extract\(epoch FROM "updated_at"\) \* 1000\)::bigint END AS c_upd, ` +
		`true AS c_present FROM ` + rel + `( WHERE (?:` + anyIdent + ` = \$2(?: AND "updated_at" >= \$\d+)?|` +
		`"updated_at" >= \$\d+))?\) d ON true$`,
)

// isProbe tells the statement that asks the catalog what a table offers.
func isProbe(query string) bool { return strings.HasPrefix(query, probePrefix) }

// parseSnapshot reads the snapshot statement of the flag source.
func parseSnapshot(query string) (request, bool) {
	found := snapshotStatement.FindStringSubmatch(query)
	if found == nil {
		return request{}, false
	}

	// 1 count call, 2 its column, 3 4 relation, 5 flag set column, 6 name, 7..9 config, 10 11 relation, 12 where
	req := request{
		kind: kindSnapshot, guarded: true, distinct: true,
		nameCol: unquote(found[6]), configCol: unquote(found[7]),
		schema: unquote(found[3]), table: unquote(found[4]), flagsetCol: unquote(found[5]),
		delta: strings.Contains(found[12], updatedColumn),
	}

	return req, true
}

// runProbe answers the statement that asks the catalog: whether the table exists, has the update column and the
// trigger. The argument is the quoted name of the table.
func (s *Server) runProbe(args []string, fault Fault) (*request, [][][]byte, *pgproto3.ErrorResponse) {
	s.mu.Lock()
	defer s.mu.Unlock()

	req := &request{kind: kindRows}

	if problem := faulted(fault, "the catalog"); problem != nil {
		return req, nil, problem
	}

	tbl := s.probed(args)
	if tbl == nil {
		return req, [][][]byte{{[]byte("f"), []byte("f"), []byte("f"), flag(s.standby)}}, nil
	}

	return req, [][][]byte{{
		[]byte("t"), flag(tbl.stamping != StampNone), flag(tbl.stamping == StampTrigger), flag(s.standby),
	}}, nil
}

// probed is the table that the argument of a probe names, or nil.
func (s *Server) probed(args []string) *table {
	if len(args) != 1 {
		return nil
	}

	return s.tables[probeKey(args[0])]
}

// flag is a boolean as the wire carries it in text.
func flag(value bool) []byte {
	if value {
		return []byte("t")
	}

	return []byte("f")
}

// probeKey is the key of a table from the quoted name the probe carries: "schema"."table" or "table".
func probeKey(quoted string) string {
	parts := strings.SplitN(quoted, `"."`, qualified)
	if len(parts) == qualified {
		return key(unquote(strings.TrimPrefix(parts[0], `"`)), unquote(strings.TrimSuffix(parts[1], `"`)))
	}

	return key("", unquote(strings.Trim(quoted, `"`)))
}

// fields describe the columns of the answer.
func (r *request) fields() []pgproto3.FieldDescription {
	field := func(name string, oid uint32, size int16) pgproto3.FieldDescription {
		return pgproto3.FieldDescription{Name: []byte(name), DataTypeOID: oid, DataTypeSize: size, TypeModifier: -1}
	}

	switch {
	case r.kind == kindSnapshot:
		return []pgproto3.FieldDescription{
			field(
				"n",
				oidInt8,
				int8Size,
			),
			field("r", oidInt8, int8Size),
			field("now", oidInt8, int8Size),
			field("recovery", oidBool, 1),
			field("c_present", oidBool, 1),
			field("c_name", oidText, -1),
			field("c_config", oidJSONB, -1),
			field("c_over", oidBool, 1),
			field("c_upd", oidInt8, int8Size),
		}
	case r.nameCol == "":
		return []pgproto3.FieldDescription{
			field("exists", oidBool, 1), field("column", oidBool, 1), field("trigger", oidBool, 1),
			field("standby", oidBool, 1),
		}
	}

	fields := []pgproto3.FieldDescription{field("flag_name", oidText, -1), field("config", oidJSONB, -1)}
	if r.guarded {
		fields = append(fields, field("over", oidBool, 1))
	}

	return fields
}

// count adds a row that was sent to the counters: a row of the changed rows counts, the row that only carries the
// count does not.
func (s *Server) count(req *request, row [][]byte) {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch {
	case req.kind == kindSnapshot:
		if row[4] == nil {
			return
		}

		s.rowsSent++
		s.configBytes += len(row[6])
	case req.nameCol == "":
	default:
		s.rowsSent++
		s.configBytes += len(row[1])
	}
}

// snapshot answers the snapshot statement: the count, the clock, and the changed rows (all of them for a full read).
// Called with the lock held.
func (s *Server) snapshot(req *request, tbl *table, args []string) (*request, [][][]byte, *pgproto3.ErrorResponse) {
	if len(args) < 1 {
		return req, nil, failure("ERROR", stateFeature, "fake: the limit is missing")
	}

	limit, err := strconv.Atoi(args[0])
	if err != nil {
		return req, nil, failure("ERROR", stateFeature, "fake: the limit is no number")
	}

	rest := args[1:]

	var flagset *string

	if req.flagsetCol != "" {
		if len(rest) == 0 {
			return req, nil, failure("ERROR", stateFeature, "fake: the flag set is missing")
		}

		flagset, rest = &rest[0], rest[1:]
	}

	var since *int64

	if req.delta {
		if len(rest) != 1 {
			return req, nil, failure("ERROR", stateFeature, "fake: the time is missing")
		}

		at, parsed := parseTime(rest[0])
		if !parsed {
			return req, nil, failure("ERROR", stateFeature, "fake: the time cannot be read")
		}

		since = &at
	}

	return req, tbl.snapshotRows(req, limit, flagset, since, snapshotClock{now: s.now(), standby: s.standby}), nil
}

// now is the clock of the server in UTC milliseconds.
func (s *Server) now() int64 {
	if s.hasClock {
		return s.clockMs
	}

	return clock.Now().UnixMilli()
}

// parseTime reads the time a driver sends for a timestamptz parameter, in UTC milliseconds.
func parseTime(text string) (int64, bool) {
	for _, layout := range []string{
		"2006-01-02 15:04:05.999999999Z07:00:00", "2006-01-02 15:04:05.999999999Z07:00", time.RFC3339Nano,
	} {
		parsed, err := time.Parse(layout, text)
		if err == nil {
			return parsed.UnixMilli(), true
		}
	}

	return 0, false
}

// snapshotClock is the clock of the server and whether it is a hot standby, as a snapshot answers them.
type snapshotClock struct {
	now     int64
	standby bool
}

// snapshotRows is the answer: one row for each changed row, with the count and the clock; one row with no changed row
// when none changed.
func (t *table) snapshotRows(req *request, limit int, flagset *string, since *int64, clk snapshotClock) [][][]byte {
	names := map[string]bool{}
	counted := 0
	named := 0

	var changed []Row

	for _, row := range t.rows {
		if flagset != nil && row.Flagset != *flagset {
			continue
		}

		if !row.NullName {
			counted++
			named++
			names[row.Name] = true
		}

		if since == nil || row.HasUpdated && row.UpdatedMs >= *since {
			changed = append(changed, row)
		}
	}

	if req.distinct {
		counted = len(names)
	}

	head := [][]byte{
		[]byte(strconv.Itoa(counted)),
		[]byte(strconv.Itoa(named)),
		[]byte(strconv.FormatInt(clk.now, 10)),
		flag(clk.standby),
	}

	if len(changed) == 0 {
		return [][][]byte{append(slices.Clone(head), make([][]byte, snapshotColumns-carried)...)}
	}

	out := make([][][]byte, 0, len(changed))

	for _, row := range changed {
		out = append(out, append(slices.Clone(head), snapshotRow(row, limit)...))
	}

	return out
}

// snapshotRow is the columns of one changed row: present, name, config, over, update time.
func snapshotRow(row Row, limit int) [][]byte {
	var name, config, over, updated []byte

	if !row.NullName {
		name = []byte(row.Name)
	}

	if row.Config != nil {
		config, over = []byte(*row.Config), []byte("f")

		if len(config) > limit {
			config, over = nil, []byte("t")
		}
	}

	if row.HasUpdated {
		updated = []byte(strconv.FormatInt(row.UpdatedMs, 10))
	}

	return [][]byte{[]byte("t"), name, config, over, updated}
}

// SetStamping says what the table has of the update column. The default is [StampNone].
func (s *Server) SetStamping(schema, name string, stamping Stamping) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if tbl, ok := s.tables[key(schema, name)]; ok {
		tbl.stamping = stamping
	}
}

// SetStandby says that the server is a hot standby (pg_is_in_recovery() is true), what the catalog statement answers.
func (s *Server) SetStandby(standby bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.standby = standby
}

// SetClock sets the clock of the server in UTC milliseconds, what the statements of an incremental read answer. Until
// it is called the clock is clock.Now of the module.
func (s *Server) SetClock(ms int64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.clockMs, s.hasClock = ms, true
}

// Upsert writes a row: it replaces the row of the same name and flag set, or adds one. It is what a writer with the
// trigger does, apart from the update time, which the row carries.
func (s *Server) Upsert(schema, name string, row Row) {
	s.mu.Lock()
	defer s.mu.Unlock()

	tbl := s.tables[key(schema, name)]
	if tbl == nil {
		return
	}

	for i := range tbl.rows {
		if tbl.rows[i].Name == row.Name && tbl.rows[i].Flagset == row.Flagset && !row.NullName {
			tbl.rows[i] = row

			return
		}
	}

	tbl.rows = append(tbl.rows, row)
}

// Remove deletes the row of the name and flag set.
func (s *Server) Remove(schema, name, flag, flagset string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	tbl := s.tables[key(schema, name)]
	if tbl == nil {
		return
	}

	tbl.rows = slices.DeleteFunc(tbl.rows, func(row Row) bool { return row.Name == flag && row.Flagset == flagset })
}

// Probes are the catalog statements the server received so far.
func (s *Server) Probes() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Clone(s.probes)
}
