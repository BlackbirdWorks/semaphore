package soakapp_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/loadtest/cmd/soak/soakapp"
)

const (
	singleTarget   = "-target"
	singleNopeFlag = "-nope"
	dashCPUProfile = "-cpu.pprof"
	flagLongFlag   = "--flag"
	flagLongWorker = "--workers"
	flagLongWarmup = "--warmup"
)

func defaultCLI() soakapp.Command {
	return soakapp.Command{
		Target:        library,
		Endpoint:      "semaphore-eval",
		Protocol:      "http1",
		Exporter:      "discard",
		FlagKey:       "rule-bool-track",
		Duration:      60 * time.Second,
		Interval:      5 * time.Second,
		FlushMs:       100,
		MaxEvents:     10000,
		HeapTolerance: 0.25,
	}
}

func withCLIFields(fn func(*soakapp.Command)) soakapp.Command {
	c := defaultCLI()
	fn(&c)

	return c
}

func TestParseCommandLine(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		args    []string
		want    soakapp.Command
		wantErr bool
	}{
		{
			name: "defaults",
			want: defaultCLI(),
		},
		{
			name: "all flags with double dash",
			args: []string{
				"--target=relay",
				endpointFlag, ofrepBulkEndpoint,
				"--protocol=h2c",
				exporterFlag, slowExporter,
				"--flag=custom-flag",
				"--cpuprofile=/tmp/cpu.pprof",
				"--duration=30s",
				"--interval=2s",
				"--flush-ms=50",
				"--max-events=500",
				"--heap-tolerance=0.5",
				"--workers=4",
				"--warmup=3",
			},
			want: soakapp.Command{
				Target:        relayName,
				Endpoint:      ofrepBulkEndpoint,
				Protocol:      "h2c",
				Exporter:      slowExporter,
				FlagKey:       "custom-flag",
				CPUProfile:    "/tmp/cpu.pprof",
				Duration:      30 * time.Second,
				Interval:      2 * time.Second,
				FlushMs:       50,
				MaxEvents:     500,
				HeapTolerance: 0.5,
				Workers:       4,
				Warmup:        3,
			},
		},
		{
			name: "legacy single-dash flags",
			args: []string{
				singleTarget, relayName,
				"-endpoint=ofrep-eval",
				"-duration", "10s",
				"-heap-tolerance=0.1",
				"-workers", "2",
			},
			want: withCLIFields(func(c *soakapp.Command) {
				c.Target = relayName
				c.Endpoint = "ofrep-eval"
				c.Duration = 10 * time.Second
				c.HeapTolerance = 0.1
				c.Workers = 2
			}),
		},
		{
			name: "help long and short",
			args: []string{"-h"},
			want: withCLIFields(func(c *soakapp.Command) { c.Help = true }),
		},
		{
			name: "help=false",
			args: []string{"--help=false"},
			want: defaultCLI(),
		},
		{
			name: "dash-prefixed profile filename and negative workers",
			args: []string{"-cpuprofile", dashCPUProfile, flagLongFlag, singleTarget, "-workers", "-1"},
			want: withCLIFields(func(c *soakapp.Command) {
				c.CPUProfile = dashCPUProfile
				c.FlagKey = singleTarget
				c.Workers = -1
			}),
		},
		{
			name: "single-dash value flags and help",
			args: []string{singleTarget, relayName, "-help"},
			want: withCLIFields(func(c *soakapp.Command) {
				c.Target = relayName
				c.Help = true
			}),
		},
		{
			name:    "single-dash unknown flag after a value flag",
			args:    []string{singleTarget, relayName, singleNopeFlag},
			wantErr: true,
		},
		{
			name:    "a terminator stops the rewriting",
			args:    []string{singleTarget, library, "--", "-endpoint", "x"},
			wantErr: true,
		},
		{name: "unknown flag", args: []string{flagNope}, wantErr: true},
		{name: "unknown single-dash flag", args: []string{singleNopeFlag}, wantErr: true},
		{name: "unknown flag after help", args: []string{"--help", flagNope}, wantErr: true},
		{name: "invalid duration", args: []string{durationFlag, "abc"}, wantErr: true},
		{name: "invalid workers", args: []string{flagLongWorker, "abc"}, wantErr: true},
		{name: "unexpected positional arg after --", args: []string{"--", singleTarget}, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := soakapp.ParseCommandLine(tt.args)
			if tt.wantErr {
				require.ErrorIs(t, err, soakapp.ErrUsage)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
