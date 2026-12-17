package evalcore_test

import (
	"hash/fnv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

func TestHash(t *testing.T) {
	t.Parallel()

	type args struct {
		s string
	}

	tests := []struct {
		name string
		args args
		want uint32
	}{
		{
			name: "standard hash",
			args: args{s: "flagNameUserKey"},
			want: 3946001934,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, evalcore.Hash(tt.args.s), "Hash()")
		})
	}
}

func TestBuildHash(t *testing.T) {
	t.Parallel()

	type args struct {
		flagKey       string
		bucketingKey  string
		maxPercentage uint32
	}

	tests := []struct {
		name string
		args args
		want uint32
	}{
		{
			name: "all fields",
			args: args{
				flagKey:       fixtures.FlagKeyMy,
				bucketingKey:  userUUID,
				maxPercentage: 100000,
			},
			want: 70272,
		},
		{
			name: "empty flag key",
			args: args{
				flagKey:       "",
				bucketingKey:  userUUID,
				maxPercentage: 100000,
			},
			want: 74237,
		},
		{
			name: "empty flag key and bucketing key",
			args: args{
				flagKey:       "",
				bucketingKey:  "",
				maxPercentage: 100000,
			},
			want: 36261,
		},
		{
			name: "empty flag key and bucketing key",
			args: args{
				flagKey:       "",
				bucketingKey:  "",
				maxPercentage: 0,
			},
			want: 0,
		},
		{
			name: "multibyte flag key and bucketing key",
			args: args{
				flagKey:       "flàg",
				bucketingKey:  "ключ",
				maxPercentage: 1000,
			},
			want: 605,
		},
		{
			name: "max percentage is the largest uint32",
			args: args{
				flagKey:       "flag",
				bucketingKey:  fixtures.ContextKindUser,
				maxPercentage: 4294967295,
			},
			want: 3459711972,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := evalcore.BuildHash(tt.args.flagKey, tt.args.bucketingKey, tt.args.maxPercentage)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestHashBytes_MatchesFNV1a(t *testing.T) {
	t.Parallel()

	inputs := []string{"", "a", "flagNameUserKey", "héllo wörld", strings.Repeat(`{"k":"v"}`, 100)}
	for _, input := range inputs {
		t.Run(input[:min(len(input), 8)], func(t *testing.T) {
			t.Parallel()

			oracle := fnv.New32a()
			_, _ = oracle.Write([]byte(input))

			assert.Equal(t, oracle.Sum32(), evalcore.Hash(input))
			assert.Equal(t, oracle.Sum32(), evalcore.HashBytes([]byte(input)))
		})
	}
}
