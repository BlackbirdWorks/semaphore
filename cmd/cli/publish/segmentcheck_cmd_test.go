package publish_test

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	segsFile        = "segments/segs.yaml"
	flagsFile       = "flags/flags.yaml"
	setsFile        = "flagsets/sets.yaml"
	flagsUsingGhost = "f:\n  variations: {\"on\": true, \"off\": false}\n  targeting:\n" +
		"    - name: r\n      query: targetingKey in segment(\"ghost\")\n      variation: \"on\"\n" +
		"  defaultRule: {variation: \"off\"}\n"
	flagsWithoutSegment = "f:\n  variations: {\"on\": true, \"off\": false}\n  defaultRule: {variation: \"off\"}\n"
	segmentsWithGhost   = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: ghost\n    members: []\n"
	segmentsWithOther   = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: other\n    members: []\n"
	setHead             = "apiVersion: semaphore/v1\nkind: FlagSet\nflagSets:\n  - name: s\n"
	setKeys             = "    segmentSources: [segs]\n    apiKeys: [k]\n"
	setOfFlags          = setHead + "    sources: [flags]\n" + setKeys
	setOfFlagsAndShadow = setHead + "    sources: [flags, shadow]\n" + setKeys
	setOfShadowAndFlags = setHead + "    sources: [shadow, flags]\n" + setKeys
)

// TestPublishChecksSegmentReferences: every segment a flag of a flag set uses must be defined in the segment sources
// of the set; a source that does not resolve or does not decode is left to the validation of the documents.
func TestPublishChecksSegmentReferences(t *testing.T) {
	t.Parallel()

	tests := []struct {
		files   map[string]string
		name    string
		wantErr string
	}{
		{
			name: "everything is defined",
			files: map[string]string{
				flagsFile: flagsUsingGhost, segsFile: segmentsWithGhost,
				setsFile: setOfFlags,
			},
		},
		{
			name: "a segment that is defined nowhere",
			files: map[string]string{
				flagsFile: flagsUsingGhost, segsFile: segmentsWithOther,
				setsFile: setOfFlags,
			},
			wantErr: "segment ghost: is not defined",
		},
		{
			name: "the shadowed flag uses the missing segment, the winner does not",
			files: map[string]string{
				flagsFile: flagsUsingGhost, "flags/shadow.yaml": flagsWithoutSegment,
				segsFile: segmentsWithOther, setsFile: setOfFlagsAndShadow,
			},
		},
		{
			name: "the winner uses the missing segment",
			files: map[string]string{
				flagsFile: flagsUsingGhost, "flags/shadow.yaml": flagsWithoutSegment,
				segsFile: segmentsWithOther, setsFile: setOfShadowAndFlags,
			},
			wantErr: "flag f, rule 0: segment ghost: is not defined",
		},
		{
			name: "a segment source that does not decode",
			files: map[string]string{
				flagsFile: flagsUsingGhost, segsFile: "segments: [",
				setsFile: setOfFlags,
			},
			wantErr: "decode segments",
		},
		{
			name: "a flag-set document that does not decode",
			files: map[string]string{
				flagsFile: flagsUsingGhost, segsFile: segmentsWithGhost,
				setsFile: "flagSets: [",
			},
			wantErr: setsFile,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newHarness(t, treeOf(tt.files))

			_, _, err := rig.run(t, withTarget(srcDir, "--dry-run")...)
			if tt.wantErr == "" {
				require.NoError(t, err)

				return
			}

			require.Error(t, err)
			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}

// TestVerifyChecksSegmentReferences: a segment source that verify cannot read leaves the names it defines unknown, so
// the flags that use them are not reported as missing a segment: the problem is the object itself.
func TestVerifyChecksSegmentReferences(t *testing.T) {
	t.Parallel()

	sum := sha256.Sum256([]byte(segmentsWithGhost))
	segmentsKey := "objects/sha256/" + hex.EncodeToString(sum[:1]) + "/" + hex.EncodeToString(sum[:]) + ".yaml"

	tests := []struct {
		damage  func(rig *harness)
		name    string
		wantErr string
	}{
		{name: "healthy", damage: func(*harness) {}},
		{
			name: "the segment source is missing", wantErr: oneProblem,
			damage: func(rig *harness) { rig.fake.Remove(segmentsKey) },
		},
		{
			name: "the segment source is corrupted", wantErr: oneProblem,
			damage: func(rig *harness) {
				body, _ := rig.fake.Body(segmentsKey)
				body[0] ^= 0x01
				rig.fake.Seed(segmentsKey, body)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newHarness(t, treeOf(map[string]string{
				flagsFile: flagsUsingGhost, segsFile: segmentsWithGhost,
				setsFile: setOfFlags,
			}))
			rig.publishOnce(t)
			tt.damage(rig)

			_, _, err := rig.run(t, withTarget(verifyWord)...)
			if tt.wantErr == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}
