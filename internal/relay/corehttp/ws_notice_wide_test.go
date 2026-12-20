package corehttp_test

import (
	"cmp"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

const (
	wideOn3          = `variation \"on\"`
	noticeWideReason = "the flag holds an integer outside the 32-bit range"
	noticeWideRule   = `age gt 3000000000`
	noticeWideUpdate = "updated"
)

// noticeWideFlag is a flag document whose variation "on" is the number; the other variation is a small number too, as
// the variations of a flag have one type.
func noticeWideFlag(key, number string) string {
	return key + ":\n  variations: {on: " + number + ", off: 7}\n  defaultRule: {name: default, variation: on}\n"
}

// A flag that holds an integer outside the 32-bit range is refused by the configuration route, so the websocket change
// notice shows it in the same refused form on every side (added, deleted, both sides of an update): the flag is
// disabled and its rules, experimentation and schedule are cleared, as for a segment refusal; the frame still carries
// the variations and the default rule (flag-file data, as for a segment), and the reason names the variation or the
// rule but not the number; a flag that stops or starts to hold one is shown refused on the side that has it
// and in full on the other. The answers of the relay (OFREP, single and bulk) do not change.
func TestE2E_WebsocketNoticeRefusesWideNumberFlags(t *testing.T) {
	t.Parallel()

	plain := noticeFlag(noticePlainKey, "v1", `tier eq "vip"`)

	tests := []struct {
		name          string
		before, after string
		// wantIn is the part of the frame that holds the flag: added, deleted or updated
		wantIn string
		// wantReason is the part of the reason of the refused side that says where the number is
		wantReason string
		// wantOldReason is the reason of the old side when it differs
		wantOldReason string
		// wantOldRefused and wantNewRefused say that a side is in the refused form; a side that the part has and is
		// not refused is shown in full
		wantOldRefused, wantNewRefused bool
		// wantOldFull and wantNewFull say that the side is shown in full
		wantOldFull, wantNewFull bool
	}{
		{
			name:           "a flag that becomes wide is refused on the new side only",
			before:         plain + noticeWideFlag(noticeSegKey, "1"),
			after:          plain + noticeWideFlag(noticeSegKey, "3000000000"),
			wantIn:         noticeWideUpdate,
			wantOldFull:    true,
			wantNewRefused: true,
			wantReason:     wideOn3,
		},
		{
			name:           "a flag that becomes narrow again is refused on the old side only",
			before:         plain + noticeWideFlag(noticeSegKey, "3000000000"),
			after:          plain + noticeWideFlag(noticeSegKey, "1"),
			wantIn:         noticeWideUpdate,
			wantOldRefused: true,
			wantNewFull:    true,
			wantReason:     wideOn3,
		},
		{
			name:           "a flag that stays wide is refused on both sides",
			before:         plain + noticeWideFlag(noticeSegKey, "3000000000"),
			after:          plain + noticeWideFlag(noticeSegKey, "4000000000"),
			wantIn:         noticeWideUpdate,
			wantOldRefused: true,
			wantNewRefused: true,
			wantReason:     `variation \"on\"`,
			wantOldReason:  wideOn3,
		},
		{
			name:           "a rule that gets a wide literal refuses the new side",
			before:         plain + noticeFlag(noticeSegKey, "v1", `age gt 30`),
			after:          plain + noticeFlag(noticeSegKey, "v1", noticeWideRule),
			wantIn:         noticeWideUpdate,
			wantOldFull:    true,
			wantNewRefused: true,
			wantReason:     whereRule0,
		},
		{
			name:           "a wide flag that is added is refused",
			before:         plain,
			after:          plain + noticeWideFlag(noticeSegKey, "3000000000"),
			wantIn:         noticeAdded,
			wantNewRefused: true,
			wantReason:     wideOn3,
		},
		{
			name:           "a wide flag that is deleted is refused",
			before:         plain + noticeWideFlag(noticeSegKey, "3000000000"),
			after:          plain,
			wantIn:         noticeDeleted,
			wantOldRefused: true,
			wantReason:     wideOn3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2With(t, &v2Options{
				connections: deadConnection(t), cold: true, streamOpts: []stream.Option{stream.WithFlagDetails(true)},
			})
			rig.flags[compatFlagsObject] = []byte(tt.before)
			rig.sets = []flagspec.FlagSet{{
				Name: setName, Sources: []string{compatFlagsObject}, APIKeys: []string{tenantKey},
			}}

			rig.publish(t)
			rig.poll(t)

			frames := dialNotice(t, rig)

			rig.flags[compatFlagsObject] = []byte(tt.after)
			rig.publish(t)
			rig.poll(t)

			_, oldSide, newSide := awaitNoticeSides(t, frames, tt.wantIn)

			if tt.wantOldRefused {
				assert.Contains(t, string(oldSide), noticeRefused)
				assert.Contains(t, string(oldSide), noticeWideReason)
				assert.Contains(t, string(oldSide), cmp.Or(tt.wantOldReason, tt.wantReason))
				assert.Contains(t, string(oldSide), `"disable":true`)
				assert.NotContains(t, string(oldSide), noticeRuleField)
			}

			if tt.wantNewRefused {
				assert.Contains(t, string(newSide), noticeRefused)
				assert.Contains(t, string(newSide), noticeWideReason)
				assert.Contains(t, string(newSide), tt.wantReason)
				assert.Contains(t, string(newSide), `"disable":true`)
				assert.NotContains(t, string(newSide), noticeRuleField)
				assertNoticeMatchesConfiguration(t, rig, noticeSegKey, newSide)
			}

			if tt.wantOldFull {
				assert.NotContains(t, string(oldSide), noticeRefused)
				assert.Contains(t, string(oldSide), `"variations"`)
			}

			if tt.wantNewFull {
				assert.NotContains(t, string(newSide), noticeRefused)
				assert.Contains(t, string(newSide), `"variations"`)
			}
		})
	}
}

// The refusal is for in-process clients only: the evaluation of the relay for a wide flag, one flag and in bulk, gives
// the variation and the value that the flag holds, as it did before.
func TestE2E_OFREPAnswersForWideNumberFlags(t *testing.T) {
	t.Parallel()

	const (
		wideValueFlag = "widevalue"
		wideRuleFlag  = "widerule"
	)

	tests := []struct {
		name        string
		flag        string
		context     string
		wantVariant string
		wantValue   string
	}{
		{
			name: "a wide variation is the answer", flag: wideValueFlag, context: plainBody,
			wantVariant: `"variant":"on"`, wantValue: `"value":3000000000`,
		},
		{
			name: "a wide literal of a rule matches", flag: wideRuleFlag,
			context:     `{"context":{"targetingKey":"u","age":4000000000}}`,
			wantVariant: `"variant":"on"`, wantValue: `"value":"v1"`,
		},
		{
			name: "a wide literal of a rule does not match below it", flag: wideRuleFlag,
			context:     `{"context":{"targetingKey":"u","age":5}}`,
			wantVariant: `"variant":"off"`, wantValue: `"value":"other"`,
		},
	}

	rig := newV2With(t, &v2Options{connections: deadConnection(t), cold: true})
	rig.flags[compatFlagsObject] = []byte(
		noticeWideFlag(wideValueFlag, "3000000000") + noticeFlag(wideRuleFlag, "v1", noticeWideRule),
	)
	rig.sets = []flagspec.FlagSet{{Name: setName, Sources: []string{compatFlagsObject}, APIKeys: []string{tenantKey}}}

	rig.publish(t)
	rig.poll(t)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			status, _, body := do(t, http.MethodPost, rig.url+pathOFREPOne+tt.flag, tt.context, keyHeader(tenantKey))
			require.Equal(t, http.StatusOK, status, string(body))
			assert.Contains(t, string(body), tt.wantVariant)
			assert.Contains(t, string(body), tt.wantValue)
			assert.NotContains(t, string(body), noticeRefused)

			status, _, bulk := do(t, http.MethodPost, rig.url+pathOFREPBulk, tt.context, keyHeader(tenantKey))
			require.Equal(t, http.StatusOK, status, string(bulk))
			assert.Contains(t, string(bulk), tt.wantValue)
			assert.NotContains(t, string(bulk), noticeRefused)
		})
	}
}
