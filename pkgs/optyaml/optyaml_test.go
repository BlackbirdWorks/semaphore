package optyaml_test

import (
	"crypto/tls"
	"net"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/optyaml"
)

const (
	msgNonNegative = "expected a non-negative integer"
	keyCount       = "count"
	goCount        = "Count"
	goDelay        = "Delay"
	keyDelay       = "delay"
	keyNested      = "nested"
	keyPlain       = "plain"
	keySize        = "size"
	keyNames       = "names"
	keyLimits      = "limits"
	keyEnabled     = "enabled"
	valKept        = "kept"
	valNew         = "new"
)

type inner struct {
	Label   string
	Depth   int
	Timeout time.Duration
}

type options struct {
	Hook     func()
	Config   *tls.Config
	Nested   *inner
	Port     *int
	Flag     *bool
	Limits   map[string]int
	Password string
	Name     string
	Names    []string
	Plain    inner
	Ratio    float64
	Delay    time.Duration
	DB       int
	SelectDB int
	Count    int8
	Enabled  bool
	Size     uint16
}

type listed struct {
	ByName  map[string]*inner
	Items   []inner
	Counter int
}

func TestDecode(t *testing.T) {
	t.Parallel()

	policy := optyaml.Policy{Refused: map[string]string{keyPassword(): "use password", "Plain.Label": "use label"}}

	tests := []struct {
		raw     map[string]any
		name    string
		wantErr string
		want    options
	}{
		{name: "empty", raw: nil},
		{
			name: "both spellings",
			raw:  map[string]any{goCount: 3, keyEnabled: true, "db": 2, "selectDB": 5, "Name": "n", "ratio": 1},
			want: options{Count: 3, Enabled: true, DB: 2, SelectDB: 5, Name: "n", Ratio: 1},
		},
		{
			name: "durations, lists, maps, pointers and nested structs",
			raw: map[string]any{
				keyDelay: "1m30s", keyNames: []any{"a", "b"}, keyLimits: map[string]any{"x": 1}, keySize: 65535,
				"port": 6379, "flag": false, keyNested: map[string]any{"depth": 4, "timeout": "5s"},
				keyPlain: map[string]any{"Depth": 1},
			},
			want: options{
				Delay: 90 * time.Second, Names: []string{"a", "b"}, Limits: map[string]int{"x": 1}, Size: 65535,
				Port: new(6379), Flag: new(false), Nested: &inner{Depth: 4, Timeout: 5 * time.Second},
				Plain: inner{Depth: 1},
			},
		},
		{
			name: "unknown key names the nearest", raw: map[string]any{"selectdb2": 1},
			wantErr: "client.selectdb2: invalid client setting: unknown key; the nearest names are selectDB",
		},
		{
			name: "nested unknown key", raw: map[string]any{keyNested: map[string]any{"deph": 1}},
			wantErr: "client.nested.deph: invalid client setting: unknown key; the nearest names are depth",
		},
		{
			name:    "refused",
			raw:     map[string]any{keyPassword(): "x"},
			wantErr: "client.Password: invalid client setting: refused: use password",
		},
		{
			name: "refused nested", raw: map[string]any{keyPlain: map[string]any{"label": "x"}},
			wantErr: "client.plain.label: invalid client setting: refused: use label",
		},
		{
			name:    "func",
			raw:     map[string]any{"hook": "x"},
			wantErr: "client.hook: invalid client setting: cannot be set from YAML (func)",
		},
		{
			name:    "tls",
			raw:     map[string]any{"config": map[string]any{}},
			wantErr: "cannot be set from YAML (TLS material: use the tls section)",
		},
		{
			name:    "string for int",
			raw:     map[string]any{"db": "2"},
			wantErr: "client.db: invalid client setting: expected an integer",
		},
		{
			name:    "int for bool",
			raw:     map[string]any{keyEnabled: 1},
			wantErr: "client.enabled: invalid client setting: expected a boolean",
		},
		{
			name:    "int for string",
			raw:     map[string]any{"name": 3},
			wantErr: "client.name: invalid client setting: expected a string",
		},
		{
			name:    "overflow",
			raw:     map[string]any{keyCount: 300},
			wantErr: "client.count: invalid client setting: expected an integer",
		},
		{name: "negative unsigned", raw: map[string]any{keySize: -1}, wantErr: msgNonNegative},
		{
			name:    "huge unsigned",
			raw:     map[string]any{keySize: uint64(1 << 40)},
			wantErr: msgNonNegative,
		},
		{name: "float for int", raw: map[string]any{"db": 1.5}, wantErr: "expected an integer"},
		{name: "string for float", raw: map[string]any{"ratio": "1"}, wantErr: "expected a number"},
		{
			name:    "bare number duration",
			raw:     map[string]any{keyDelay: 5},
			wantErr: "expected a duration written as a string such as 5s",
		},
		{name: "bad duration", raw: map[string]any{keyDelay: "soon"}, wantErr: "expected a duration such as 5s"},
		{name: "null", raw: map[string]any{"db": nil}, wantErr: "expected an integer, got null"},
		{name: "scalar for list", raw: map[string]any{keyNames: "a"}, wantErr: "expected a list"},
		{
			name:    "bad list item",
			raw:     map[string]any{keyNames: []any{1}},
			wantErr: "client.names[0]: invalid client setting: expected a string",
		},
		{name: "scalar for map", raw: map[string]any{keyLimits: 1}, wantErr: "expected a mapping with string keys"},
		{
			name:    "bad map value",
			raw:     map[string]any{keyLimits: map[string]any{"x": "y"}},
			wantErr: "client.limits.x: invalid client setting: expected an integer",
		},
		{
			name:    "scalar for struct",
			raw:     map[string]any{keyPlain: 1},
			wantErr: "client.plain: invalid client setting: expected a mapping",
		},
		{name: "scalar for struct pointer", raw: map[string]any{keyNested: 1}, wantErr: "expected a mapping"},
		{name: "scalar for bool pointer", raw: map[string]any{"flag": "no"}, wantErr: "expected a boolean"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var got options

			err := optyaml.Decode(&got, tt.raw, policy)
			if tt.wantErr != "" {
				require.ErrorIs(t, err, optyaml.ErrSetting)
				require.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

// Every problem is reported, in the order of the keys, and the message never holds the value.
func TestDecode_AllErrorsNoValues(t *testing.T) {
	t.Parallel()

	var got options

	err := optyaml.Decode(
		&got,
		map[string]any{
			"db":       "hunter2",
			"password": testsecret.Decode("aHVudGVyMg=="),
			"zzz":      1,
		},
		optyaml.Policy{
			Refused: map[string]string{keyPassword(): "use password"},
		},
	)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "hunter2")
	assert.Regexp(t, `(?s)client\.db.*client\.password.*client\.zzz`, err.Error())
}

func TestDecode_Target(t *testing.T) {
	t.Parallel()

	var notStruct int

	tests := []struct {
		dst  any
		name string
	}{
		{name: "nil", dst: nil},
		{name: "value", dst: options{}},
		{name: "pointer to int", dst: &notStruct},
		{name: "nil pointer", dst: (*options)(nil)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.ErrorIs(t, optyaml.Decode(tt.dst, nil, optyaml.Policy{}), optyaml.ErrSetting)
		})
	}
}

// The standard library [net.Dialer] is a struct that the libraries embed: its funcs and interfaces are refused, its
// plain fields are set.
func TestDecode_Dialer(t *testing.T) {
	t.Parallel()

	var got struct{ Dialer net.Dialer }

	require.NoError(
		t,
		optyaml.Decode(&got, map[string]any{"dialer": map[string]any{"keepAlive": "7s"}}, optyaml.Policy{}),
	)
	assert.Equal(t, 7*time.Second, got.Dialer.KeepAlive)

	err := optyaml.Decode(
		&got,
		map[string]any{"dialer": map[string]any{"control": "x", "deadline": "x", "localAddr": "x"}},
		optyaml.Policy{},
	)
	require.ErrorIs(t, err, optyaml.ErrSetting)
	require.ErrorContains(t, err, "client.dialer.control: invalid client setting: cannot be set from YAML (func)")
	require.ErrorContains(
		t,
		err,
		"client.dialer.deadline: invalid client setting: cannot be set from YAML (a point in time)",
	)
	require.ErrorContains(
		t,
		err,
		"client.dialer.localAddr: invalid client setting: cannot be set from YAML (interface)",
	)
}

func TestSettable(t *testing.T) {
	t.Parallel()

	want := []string{
		goCount, "DB", goDelay, "Enabled", "Flag", "Limits", "Name", "Names", "Nested", "Nested.Depth", "Nested.Label",
		"Nested.Timeout", keyPassword(), "Plain", "Plain.Depth", "Plain.Label", "Plain.Timeout", "Port", "Ratio",
		"SelectDB", "Size",
	}

	assert.Equal(t, want, optyaml.Settable(reflect.TypeFor[options](), optyaml.Policy{}))
}

func TestUnclassified(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name             string
		policy           optyaml.Policy
		wantUnclassified []string
		wantStale        []string
	}{
		{name: "password not classified", policy: optyaml.Policy{}, wantUnclassified: []string{keyPassword()}},
		{name: "refused", policy: optyaml.Policy{Refused: map[string]string{keyPassword(): "x"}}},
		{name: "reviewed", policy: optyaml.Policy{ReviewedSafe: map[string]string{keyPassword(): "x"}}},
		{
			name: "stale entries",
			policy: optyaml.Policy{
				Refused:      map[string]string{keyPassword(): "x", "Gone": "x", "Plain.Gone": "x"},
				ReviewedSafe: map[string]string{"Hook": "a func is still a field", "Missing": "x"},
			},
			wantStale: []string{"Gone", "Missing", "Plain.Gone"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			unclassified, stale := optyaml.Unclassified(reflect.TypeFor[options](), tt.policy)

			assert.Equal(t, tt.wantUnclassified, unclassified)
			assert.Equal(t, tt.wantStale, stale)
		})
	}
}

// A number outside its range is an error that names the range and never the value; a number inside it is set.
func TestDecode_Bounds(t *testing.T) {
	t.Parallel()

	policy := optyaml.Policy{Bounds: map[string]optyaml.Range{
		goCount: {
			Min: 1,
			Max: 10,
		},
		"Size":  {Min: 2, Max: 4},
		goDelay: {Min: int64(time.Second), Max: int64(time.Minute)},
	}}

	tests := []struct {
		raw     map[string]any
		name    string
		wantErr string
		want    options
	}{
		{name: "minimum", raw: map[string]any{keyCount: 1, keySize: 2, keyDelay: "1s"},
			want: options{Count: 1, Size: 2, Delay: time.Second}},
		{name: "maximum", raw: map[string]any{keyCount: 10, keySize: 4, keyDelay: "1m"},
			want: options{Count: 10, Size: 4, Delay: time.Minute}},
		{
			name:    "integer below",
			raw:     map[string]any{keyCount: 0},
			wantErr: "client.count: invalid client setting: expected an integer from 1 to 10",
		},
		{name: "integer above", raw: map[string]any{keyCount: 11}, wantErr: "expected an integer from 1 to 10"},
		{
			name:    "unsigned below",
			raw:     map[string]any{keySize: 1},
			wantErr: "client.size: invalid client setting: expected an integer from 2 to 4",
		},
		{name: "unsigned huge", raw: map[string]any{keySize: uint64(1) << 63}, wantErr: msgNonNegative},
		{
			name:    "duration below",
			raw:     map[string]any{keyDelay: "1ms"},
			wantErr: "client.delay: invalid client setting: expected a duration from 1s to 1m0s",
		},
		{name: "duration above", raw: map[string]any{keyDelay: "2m"}, wantErr: "expected a duration from 1s to 1m0s"},
		{name: "unbounded keys are free", raw: map[string]any{"db": 1 << 30}, want: options{DB: 1 << 30}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var got options

			err := optyaml.Decode(&got, tt.raw, policy)
			if tt.wantErr != "" {
				require.ErrorIs(t, err, optyaml.ErrSetting)
				require.ErrorContains(t, err, tt.wantErr)
				assert.NotContains(t, err.Error(), "1099511627776")

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

// Two keys that differ only by form name one field: an error that names both.
func TestDecode_DuplicateField(t *testing.T) {
	t.Parallel()

	var got options

	err := optyaml.Decode(&got, map[string]any{keyDelay: "1s", goDelay: "2s"}, optyaml.Policy{})
	require.ErrorIs(t, err, optyaml.ErrSetting)
	require.ErrorContains(t, err, `client.delay: invalid client setting: names the same field as "Delay"`)
	assert.Zero(t, got.Delay)
}

// Decode changes the target only when every key is good, and a suggestion is a field that can be set.
func TestDecode_AllOrNothingAndSuggestions(t *testing.T) {
	t.Parallel()

	got := options{Name: valKept}

	err := optyaml.Decode(&got, map[string]any{"name": valNew, keyCount: 300}, optyaml.Policy{})
	require.Error(t, err)
	assert.Equal(t, options{Name: valKept}, got, "an error leaves the target as it was")

	err = optyaml.Decode(&got, map[string]any{"hok": 1}, optyaml.Policy{})
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "hook", "a func cannot be set, so it is not offered")

	err = optyaml.Decode(
		&got,
		map[string]any{"passwor": 1},
		optyaml.Policy{Refused: map[string]string{keyPassword(): "x"}},
	)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "password", "a refused field is not offered")
}

// The walk follows the structs inside slices and maps, and Unbounded tells the numeric fields that have no range.
func TestUnbounded_AndSliceDescent(t *testing.T) {
	t.Parallel()

	typ := reflect.TypeFor[listed]()

	assert.Equal(t, []string{
		"ByName", "ByName.Depth", "ByName.Label", "ByName.Timeout", "Counter", "Items", "Items.Depth", "Items.Label",
		"Items.Timeout",
	}, optyaml.Settable(typ, optyaml.Policy{}))

	unbounded, stale := optyaml.Unbounded(typ, optyaml.Policy{Bounds: map[string]optyaml.Range{
		"Counter": {Min: 0, Max: 1}, "Items.Depth": {Min: 0, Max: 1}, "Nope": {Min: 0, Max: 1},
	}})

	assert.Equal(t, []string{"ByName.Depth", "ByName.Timeout", "Items.Timeout"}, unbounded)
	assert.Equal(t, []string{"Nope"}, stale)

	unclassified, _ := optyaml.Unclassified(
		reflect.TypeFor[struct{ BearerToken, Principal, X string }](),
		optyaml.Policy{},
	)
	assert.Equal(t, []string{"BearerToken", "Principal"}, unclassified)
}

func TestDecode_PreservesExistingPointerDefaults(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		init options
		raw  map[string]any
		want options
	}{
		{
			name: "nested pointer struct keeps unset fields",
			init: options{Nested: &inner{Label: valKept, Depth: 7, Timeout: 3 * time.Second}},
			raw:  map[string]any{keyNested: map[string]any{"depth": 9}},
			want: options{Nested: &inner{Label: valKept, Depth: 9, Timeout: 3 * time.Second}},
		},
		{
			name: "nested pointer struct untouched when omitted",
			init: options{Nested: &inner{Label: valKept, Depth: 7}},
			raw:  map[string]any{keyEnabled: true},
			want: options{Enabled: true, Nested: &inner{Label: valKept, Depth: 7}},
		},
		{
			name: "nil nested pointer allocates when set",
			init: options{},
			raw:  map[string]any{keyNested: map[string]any{"label": valNew}},
			want: options{Nested: &inner{Label: valNew}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := tt.init
			err := optyaml.Decode(&got, tt.raw, optyaml.Policy{})
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func keyPassword() string {
	return testsecret.Decode("UGFzc3dvcmQ=")
}
