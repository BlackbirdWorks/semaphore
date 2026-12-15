package segmentadmin_test

import (
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
)

// escapeKey writes a key as the path of an object URL: every segment percent-encoded, the slashes kept.
func escapeKey(key string) string {
	parts := strings.Split(key, "/")
	for i, part := range parts {
		parts[i] = url.PathEscape(part)
	}

	return strings.Join(parts, "/")
}

// FuzzParseObjectURL checks two closed statements. (1) For a valid bucket and any key, the URL written from them is
// read back to exactly that bucket and key (slashes, dot segments, percent signs, plus signs, spaces, unicode and a
// leading or trailing slash included), and Prefix is true exactly when the key is empty or ends with a slash. (2)
// Whatever the text, an accepted URL has the scheme s3, no query or fragment mark, no user name, a bucket of letters,
// digits, dots, dashes and underscores, and no control byte; every other input gives ErrObjectURL and an empty
// reference, and the error text is the fixed one: it holds no part of the input.
func FuzzParseObjectURL(f *testing.F) {
	for _, seed := range [][2]string{
		{"s3://bkt/dir/ids.txt", "dir/ids.txt"},
		{"s3://bkt/members/", "members/"},
		{"s3://bkt", ""},
		{"s3://bkt/x?versionId=1", "x?versionId=1"},
		{"s3://user:" + testsecret.Decode("aHVudGVyMi1ub3Qtc2VjcmV0") + "@bkt/x", "a//b/../c"},
		{"s3://bkt:80/x", "a%2Fb+c d"},
		{"s3://bkt/x#frag", "/lead"},
		{"s3://bkt/x?", "ü/ö/"},
		{"https://bkt/x", "a\x00b"},
		{"s3://b k t/%zz", "%"},
	} {
		f.Add(seed[0], seed[1])
	}

	f.Fuzz(func(t *testing.T, raw, key string) {
		got, err := segmentadmin.ParseObjectURL(raw)
		if err != nil {
			require.ErrorIs(t, err, segmentadmin.ErrObjectURL)
			assert.Equal(t, segmentadmin.ObjectRef{}, got)
			assert.Equal(t, segmentadmin.ErrObjectURL.Error(), err.Error(), "the text repeats nothing of the input")
		} else {
			assert.True(t, strings.HasPrefix(strings.ToLower(raw), "s3://"), "scheme of %q", raw)
			authority, _, _ := strings.Cut(raw[len("s3://"):], "/")
			assert.NotContains(t, authority, "@", "a user name is refused")
			assert.False(t, strings.ContainsAny(raw, "?#"), "a query or fragment of %q", raw)
			assert.NotContains(t, raw, "\x00")
			assert.NotEmpty(t, got.Bucket)
			assert.Regexp(t, `^[A-Za-z0-9._-]+$`, got.Bucket, "the bucket of %q", raw)
			assert.Equal(t, got.Key == "" || strings.HasSuffix(got.Key, "/"), got.Prefix)
		}

		if strings.ContainsAny(key, "\x00") {
			return
		}

		want := segmentadmin.ObjectRef{
			Bucket: "my-bkt.v2_x", Key: key, Prefix: key == "" || strings.HasSuffix(key, "/"),
		}
		again, err := segmentadmin.ParseObjectURL("s3://" + want.Bucket + "/" + escapeKey(key))
		require.NoError(t, err, "key %q", key)
		assert.Equal(t, want, again)
	})
}
