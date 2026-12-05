package logctx_test

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

type otherKey struct{}

func TestWithAndFrom(t *testing.T) {
	t.Parallel()

	first := slog.New(slog.DiscardHandler)
	second := slog.New(slog.DiscardHandler)

	tests := []struct {
		build func() context.Context
		want  *slog.Logger
		name  string
	}{
		{
			name:  "the stored pointer comes back",
			build: func() context.Context { return logctx.With(context.Background(), first) },
			want:  first,
		},
		{
			name:  "the nearest With wins",
			build: func() context.Context { return logctx.With(logctx.With(context.Background(), first), second) },
			want:  second,
		},
		{
			name: "a derived context keeps it",
			build: func() context.Context {
				ctx, cancel := context.WithCancel(logctx.With(context.Background(), first))
				cancel()

				return context.WithoutCancel(context.WithValue(ctx, otherKey{}, 1))
			},
			want: first,
		},
		{
			name:  "no logger gives the default",
			build: context.Background,
			want:  slog.Default(),
		},
		{
			name:  "a nil logger leaves the context as it was",
			build: func() context.Context { return logctx.With(logctx.With(context.Background(), first), nil) },
			want:  first,
		},
		{
			name:  "a nil logger on a bare context gives the default",
			build: func() context.Context { return logctx.With(context.Background(), nil) },
			want:  slog.Default(),
		},
		{
			name:  "a fresh context loses it",
			build: func() context.Context { return context.WithoutCancel(context.Background()) },
			want:  slog.Default(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Same(t, tt.want, logctx.From(tt.build()))
		})
	}
}

func TestLookup(t *testing.T) {
	t.Parallel()

	logger := slog.New(slog.DiscardHandler)

	tests := []struct {
		build      func() context.Context
		want       *slog.Logger
		name       string
		wantCarrys bool
	}{
		{
			name:  "a logger is found",
			build: func() context.Context { return logctx.With(context.Background(), logger) },
			want:  logger, wantCarrys: true,
		},
		{name: "a bare context carries none", build: context.Background},
		{
			name:  "a nil logger carries none",
			build: func() context.Context { return logctx.With(context.Background(), nil) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, ok := logctx.Lookup(tt.build())
			assert.Equal(t, tt.wantCarrys, ok)
			assert.Same(t, tt.want, got)
		})
	}
}

func TestWith_NilLoggerIsTheSameContext(t *testing.T) {
	t.Parallel()

	ctx := context.WithValue(context.Background(), otherKey{}, 1)

	assert.Equal(t, ctx, logctx.With(ctx, nil))
}

func TestComponent(t *testing.T) {
	t.Parallel()

	var out strings.Builder

	service := slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{
		ReplaceAttr: func(_ []string, attr slog.Attr) slog.Attr {
			if attr.Key == slog.TimeKey {
				return slog.Attr{}
			}

			return attr
		},
	}))

	child := logctx.Component(service, "poller")
	child.Info("from the child")
	service.Info("from the service")

	assert.NotSame(t, service, child)
	assert.Equal(
		t,
		"level=INFO msg=\"from the child\" component=poller\nlevel=INFO msg=\"from the service\"\n",
		out.String(),
	)
}
