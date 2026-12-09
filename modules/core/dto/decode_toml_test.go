package dto_test

import (
	"bufio"
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
	_ "time/tzdata" // the zones below do not depend on the zone files of the machine

	"github.com/pelletier/go-toml/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

const (
	wantError = "error"
	wantNil   = "nil"
	// noonUnix is 2030-01-01T12:00:00Z, the instant whose offset in the zone of the process the helper reports.
	noonUnix      = 1893499200
	zoneHelperEnv = "SEMAPHORE_TOML_ZONE_HELPER"
	rowPrefix     = "ROW "
	localNoon     = "2030-01-01T12:00:00"
	timeOfDay     = "0000-01-01T12:00:00Z"
	noonUTC       = "2030-01-01T12:00:00Z"
)

// dateSite is a place of a flag file that holds a date: the file that has the literal there, and the date as decoded.
type dateSite struct {
	doc  func(literal string) string
	get  func(dto.DTO) *time.Time
	name string
}

func dateSites() []dateSite {
	progressive := func(path string) func(string) string {
		return func(literal string) string { return "[f." + path + "]\ndate = " + literal + "\n" }
	}

	return []dateSite{
		{
			name: "scheduled step",
			doc:  func(literal string) string { return "[[f.scheduledRollout]]\ndate = " + literal + "\n" },
			get:  func(flag dto.DTO) *time.Time { return (*flag.Scheduled)[0].Date },
		},
		{
			name: "experimentation start",
			doc:  func(literal string) string { return "[f.experimentation]\nstart = " + literal + "\n" },
			get:  func(flag dto.DTO) *time.Time { return flag.Experimentation.Start },
		},
		{
			name: "experimentation end",
			doc:  func(literal string) string { return "[f.experimentation]\nend = " + literal + "\n" },
			get:  func(flag dto.DTO) *time.Time { return flag.Experimentation.End },
		},
		{
			name: "progressive rollout initial",
			doc:  progressive("defaultRule.progressiveRollout.initial"),
			get:  func(flag dto.DTO) *time.Time { return flag.DefaultRule.ProgressiveRollout.Initial.Date },
		},
		{
			name: "progressive rollout end of a targeting rule",
			doc: func(literal string) string {
				return "[[f.targeting]]\n[f.targeting.progressiveRollout.end]\ndate = " + literal + "\n"
			},
			get: func(flag dto.DTO) *time.Time { return (*flag.Rules)[0].ProgressiveRollout.End.Date },
		},
		{
			name: "progressive rollout inside a scheduled step",
			doc: func(literal string) string {
				return "[[f.scheduledRollout]]\ndate = 2031-01-01\n" +
					"[f.scheduledRollout.defaultRule.progressiveRollout.end]\ndate = " + literal + "\n"
			},
			get: func(flag dto.DTO) *time.Time {
				return (*flag.Scheduled)[0].DefaultRule.ProgressiveRollout.End.Date
			},
		},
		{
			name: "inline tables and arrays",
			doc:  func(literal string) string { return "f = {scheduledRollout = [{date = " + literal + "}]}\n" },
			get:  func(flag dto.DTO) *time.Time { return (*flag.Scheduled)[0].Date },
		},
	}
}

// dateRow is a way to write a date in a TOML file, and the instant (in UTC) or the text that it must be read as.
type dateRow struct {
	name    string
	literal string
	want    string
}

func dateRows() []dateRow {
	return []dateRow{
		{name: "local date-time", literal: localNoon, want: noonUTC},
		{
			name:    "local date-time, fraction",
			literal: "2030-01-01T12:00:00.123456789",
			want:    "2030-01-01T12:00:00.123456789Z",
		},
		{name: "local date-time, a space", literal: "2030-01-01 12:00:00", want: noonUTC},
		{name: "local date-time in a gap of Chicago", literal: "2030-03-10T02:30:00", want: "2030-03-10T02:30:00Z"},
		{name: "local date-time in a fold of Chicago", literal: "2030-11-03T01:30:00", want: "2030-11-03T01:30:00Z"},
		{name: "local date", literal: "2030-01-01", want: "2030-01-01T00:00:00Z"},
		{name: "offset +02:00", literal: "2030-01-01T12:00:00+02:00", want: "2030-01-01T10:00:00Z"},
		{name: "offset -05:30", literal: "2030-01-01T12:00:00-05:30", want: "2030-01-01T17:30:00Z"},
		{name: "offset Z", literal: "2030-01-01T12:00:00Z", want: noonUTC},
		{name: "string", literal: `"2030-01-01T12:00:00Z"`, want: noonUTC},
		{name: "local time of day", literal: "12:00:00", want: timeOfDay},
	}
}

// render is the date as the helper process reports it: its instant in UTC.
func render(date *time.Time) string {
	if date == nil {
		return "nil"
	}

	return date.UTC().Format(time.RFC3339Nano)
}

func decodeSite(site dateSite, literal string) (dto.DTO, error) {
	flags, err := dto.ConvertToFlagStruct([]byte(site.doc(literal)), formatTOML)
	if err != nil {
		return dto.DTO{}, fmt.Errorf("%w", err)
	}

	return flags["f"], nil
}

// outcomeRow is a file that the conversion to UTC cannot read, or can read only in one way, and the outcome that it
// must have in every zone: "error", or the experimentation start and the disable setting that the file gives.
type outcomeRow struct {
	name string
	body string
	want string
}

func outcomeRows() []outcomeRow {
	return []outcomeRow{
		{
			// valid for the decoder (the key is unknown), and a failure of the tree: never a date in the zone of the machine
			name: "a value that the tree cannot hold",
			body: "[f.experimentation]\nstart = 2030-01-01T12:00:00\nextra = 9223372036854775808\n",
			want: wantError,
		},
		{
			name: "the same file with a date only in an unknown key",
			body: "[f.experimentation]\nextra = 2030-01-01T12:00:00\nbig = 9223372036854775808\n",
			want: wantError,
		},
		{
			name: "keys that differ in case, dates with no offset",
			body: "[f.experimentation]\nStart = 2030-01-01T12:00:00\nSTART = 2030-01-01T13:00:00\n",
			want: wantError,
		},
		{
			name: "keys that differ in case, dates with an offset: the last one wins",
			body: "[f.experimentation]\nStart = 2030-01-01T12:00:00Z\nSTART = 2030-01-01T13:00:00Z\n",
			want: "2030-01-01T13:00:00Z;disable=" + wantNil,
		},
		{
			name: "keys that differ in case, a date elsewhere in the file",
			body: "[f]\ndisable = false\nDisable = true\n[f.metadata]\nwhen = 2030-01-01\n",
			want: wantError,
		},
		{
			name: "keys that differ in case, no date in the file: the last one wins",
			body: "[f]\ndisable = false\nDisable = true\n[f.metadata]\nwhen = \"2030-01-01\"\n",
			want: wantNil + ";disable=true",
		},
		{
			name: "no case variant, a date",
			body: "[f]\ndisable = true\n[f.experimentation]\nstart = 2030-01-01T12:00:00\n",
			want: "2030-01-01T12:00:00Z;disable=true",
		},
	}
}

// outcomeOf decodes the file and gives its outcome: "error", or the experimentation start and the disable setting.
func outcomeOf(body string) string {
	flags, err := dto.ConvertToFlagStruct([]byte(body), formatTOML)
	if err != nil {
		return wantError
	}

	flag := flags["f"]
	start := wantNil

	if flag.Experimentation != nil {
		start = render(flag.Experimentation.Start)
	}

	disable := wantNil
	if flag.Disable != nil {
		disable = strconv.FormatBool(*flag.Disable)
	}

	return start + ";disable=" + disable
}

// evalFlags is a flag with a scheduled step at an offset-less time: a, then b from 12:00:00 UTC.
const evalFlags = `
[f]
[f.variations]
a = "A"
b = "B"
[f.defaultRule]
variation = "a"
[[f.scheduledRollout]]
date = ` + localNoon + `
[f.scheduledRollout.defaultRule]
variation = "b"
`

// evalAt is the value of the flag of evalFlags when the clock of the evaluation reads now.
func evalAt(now time.Time) string {
	flags, err := dto.ConvertToFlagStruct([]byte(evalFlags), formatTOML)
	if err != nil {
		return "error: " + err.Error()
	}

	flag := flags["f"]
	internal := dto.ConvertDtoToInternalFlag(&flag)

	svc := flagdef.NewService()
	defer svc.Close()

	evalCtx := ffcontext.NewEvaluationContext("user")
	evalCtx.AddCustomAttribute(ffcontext.ReservedKey, map[string]any{"currentDateTime": now})

	value, details := internal.Value("f", evalCtx, flagdef.Context{Service: svc})
	if details.ErrorCode != "" {
		return "error: " + details.ErrorMessage
	}

	return fmt.Sprint(value)
}

// evalRows are the evaluations of evalFlags that the helper process reports: the instant, and the value of the flag.
func evalRows() map[string]string {
	instant := time.Date(2030, time.January, 1, 12, 0, 0, 0, time.UTC)
	rows := map[string]string{}

	for name, now := range map[string]time.Time{
		"1ns before":                        instant.Add(-time.Nanosecond),
		"at":                                instant,
		"1ns after":                         instant.Add(time.Nanosecond),
		"same wall time in UTC-6 (18:00Z)":  instant.Add(6 * time.Hour),
		"same wall time in +05:30 (06:30Z)": instant.Add(-5*time.Hour - 30*time.Minute),
	} {
		rows["eval/"+name] = evalAt(now)
	}

	return rows
}

// TestZoneHelper is the process of TestConvertToFlagStruct_TOMLDatesAreUTC: run with TZ set, it decodes every row and
// prints the result. Run on its own, it does nothing.
func TestZoneHelper(t *testing.T) {
	if os.Getenv(zoneHelperEnv) == "" {
		return
	}

	t.Parallel()

	_, offset := time.Unix(noonUnix, 0).Zone()
	_, _ = fmt.Fprintf(os.Stdout, "%szone=%d\n", rowPrefix, offset)

	for _, site := range dateSites() {
		for _, row := range dateRows() {
			flag, err := decodeSite(site, row.literal)
			require.NoError(t, err, site.name, row.name)

			_, _ = fmt.Fprintf(os.Stdout, "%s%s / %s=%s\n", rowPrefix, site.name, row.name, render(site.get(flag)))
		}
	}

	for name, value := range evalRows() {
		_, _ = fmt.Fprintf(os.Stdout, "%s%s=%s\n", rowPrefix, name, value)
	}

	for _, row := range outcomeRows() {
		_, _ = fmt.Fprintf(os.Stdout, "%soutcome / %s=%s\n", rowPrefix, row.name, outcomeOf(row.body))
	}
}

// runZoneHelper runs this test binary with the zone of the process set, and gives what it reported.
func runZoneHelper(t *testing.T, zone string) map[string]string {
	t.Helper()

	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestZoneHelper$")
	cmd.Env = append(os.Environ(), "TZ="+zone, zoneHelperEnv+"=1", "GOCOVERDIR="+t.TempDir())

	var stdout, stderr bytes.Buffer

	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	require.NoError(t, cmd.Run(), stderr.String()+stdout.String())

	rows := map[string]string{}
	scanner := bufio.NewScanner(&stdout)

	for scanner.Scan() {
		line, found := strings.CutPrefix(scanner.Text(), rowPrefix)
		if !found {
			continue
		}

		key, value, _ := strings.Cut(line, "=")
		rows[key] = value
	}

	require.NoError(t, scanner.Err())

	return rows
}

// A TOML date, date-time or time of day with no offset is UTC, whatever the zone of the server: the file means one
// instant on all of them. A date with an offset keeps its instant, and a string is no TOML date.
func TestConvertToFlagStruct_TOMLDatesAreUTC(t *testing.T) {
	t.Parallel()

	zones := []struct {
		name       string
		wantOffset string // of 2030-01-01 12:00 in the zone
	}{
		{name: "UTC", wantOffset: "0"},
		{name: "America/Chicago", wantOffset: "-21600"},
		{name: "Asia/Kolkata", wantOffset: "19800"},
		{name: "Pacific/Auckland", wantOffset: "46800"},
	}

	for _, zone := range zones {
		t.Run(zone.name, func(t *testing.T) {
			t.Parallel()

			got := runZoneHelper(t, zone.name)
			require.Equal(t, zone.wantOffset, got["zone"], "the helper process runs in the zone")

			for _, site := range dateSites() {
				for _, row := range dateRows() {
					assert.Equal(t, row.want, got[site.name+" / "+row.name], site.name+" / "+row.name)
				}
			}

			// the scheduled step at 12:00:00 with no offset takes effect at 12:00:00 UTC, in every zone
			assert.Equal(t, "A", got["eval/1ns before"])
			assert.Equal(t, "B", got["eval/at"])
			assert.Equal(t, "B", got["eval/1ns after"])
			assert.Equal(t, "B", got["eval/same wall time in UTC-6 (18:00Z)"])
			assert.Equal(t, "A", got["eval/same wall time in +05:30 (06:30Z)"])

			for _, row := range outcomeRows() {
				assert.Equal(t, row.want, got["outcome / "+row.name], row.name)
			}
		})
	}
}

// A file that cannot be read with its dates as UTC is an error, never a decode in the zone of the machine, and the keys
// that differ only in case do not let a date elsewhere in the file change an unrelated setting: the file is an error,
// and the same file with no date gives what the plain decoder gives.
func TestConvertToFlagStruct_TOMLOutcomes(t *testing.T) {
	t.Parallel()

	for _, row := range outcomeRows() {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, row.want, outcomeOf(row.body))
		})
	}
}

// The same file read in this process (in whatever zone the machine has) gives the same instants.
func TestConvertToFlagStruct_TOMLDatesInProcess(t *testing.T) {
	t.Parallel()

	for _, site := range dateSites() {
		for _, row := range dateRows() {
			t.Run(site.name+" / "+row.name, func(t *testing.T) {
				t.Parallel()

				flag, err := decodeSite(site, row.literal)
				require.NoError(t, err)
				assert.Equal(t, row.want, render(site.get(flag)))
			})
		}
	}
}

// A file with a date of no offset is read as a file with no such date, apart from the date: every other value keeps
// its type and its place, and a date in a place that is not a time (a variation, the metadata) keeps its form.
func TestConvertToFlagStruct_TOMLOtherValuesKeepTheirForm(t *testing.T) {
	t.Parallel()

	const (
		body = `
[f]
version = "1.0"
trackEvents = true
[f.variations]
int = 1
float = 3.0
big = 1e20
text = "x"
list = [1, 2.0, "a", {k = 1}]
table = {n = 1}
[f.metadata]
count = 7
ratio = 0.5
nested = {deep = [1, 2]}
when = %s
day = %s
[[f.targeting]]
name = "one"
query = "key eq \"a\""
variation = "int"
[[f.targeting]]
name = "two"
query = "key eq \"b\""
variation = "text"
[f.defaultRule]
variation = "int"
[[f.scheduledRollout]]
date = %s
[f.scheduledRollout.variations]
int = 2
`
		local = "2030-01-01T12:00:00"
		day   = "2030-01-01"
	)

	withLocal, err := dto.ConvertToFlagStruct([]byte(fmt.Sprintf(body, local, day, local)), formatTOML)
	require.NoError(t, err)

	// the same file with every date written with an offset
	withOffset, err := dto.ConvertToFlagStruct(
		[]byte(fmt.Sprintf(body, local+"Z", day+"T00:00:00Z", local+"Z")), formatTOML,
	)
	require.NoError(t, err)

	flag := withLocal["f"]
	meta := *flag.Metadata
	assert.IsType(t, toml.LocalDateTime{}, meta["when"], "a date in the metadata is not a time field")
	assert.Equal(t, local, fmt.Sprint(meta["when"]))
	assert.IsType(t, toml.LocalDate{}, meta["day"])
	assert.Equal(t, day, fmt.Sprint(meta["day"]))

	// the dates apart, the flag is the one that the file with offsets gives
	other := withOffset["f"]
	delete(*other.Metadata, "when")
	delete(*other.Metadata, "day")
	delete(meta, "when")
	delete(meta, "day")

	assert.Equal(t, other, flag)
	assert.InDelta(t, 3.0, *(*flag.Variations)["float"], 0)
}

// The error of a file with a date of no offset has the position of the fault in the file that the author wrote.
func TestConvertToFlagStruct_TOMLErrorPosition(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		body     string
		wantLine int
	}{
		{
			name:     "type error before the date",
			body:     "[f]\nvariations = [1]\n[[f.scheduledRollout]]\ndate = 2030-01-01\n",
			wantLine: 2,
		},
		{
			name:     "type error after the date",
			body:     "[[f.scheduledRollout]]\ndate = 2030-01-01\n[f]\nvariations = [1]\n",
			wantLine: 4,
		},
		{name: "syntax error after the date", body: "[[f.scheduledRollout]]\ndate = 2030-01-01\n[f\n", wantLine: 3},
		{name: "date of the wrong type", body: "[f]\nversion = 2030-01-01\n", wantLine: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := dto.ConvertToFlagStruct([]byte(tt.body), formatTOML)
			require.Error(t, err)

			var decodeErr *toml.DecodeError

			require.ErrorAs(t, err, &decodeErr)

			line, _ := decodeErr.Position()
			assert.Equal(t, tt.wantLine, line)
		})
	}
}
