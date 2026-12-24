package flagdata_test

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

const (
	msgWithheld = "flag data: the flag set is public now: content it read while it had API keys is not served " +
		"without a key, its files are read again"
	fileSeg    = "segments/s.yaml"
	segKeyed   = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, members: [alice]}\n"
	setName    = "one"
	namedFiles = "flags:\n  - {key: " + fileA + "}\n"
	namedTwo   = "flags:\n  - {key: " + fileA + "}\n  - {key: " + fileB + "}\n"
	namedSeg   = namedFiles + "segments:\n  - {key: " + fileSeg + "}\n"
	missing    = "flags src/flags/a.yaml: the object does not exist"
)

// keyedBody and publicBody are one flag set file before and after its API keys are removed.
func keyedBody(files string) string {
	return "name: " + setName + "\napiKeys: [" + testsecret.Decode("a2V5LWE=") + "]\n" + files
}

func publicBody(files string) string { return "name: " + setName + "\npublic: true\n" + files }

// otherKeyedBody is the flag set file with another API key than [keyedBody].
func otherKeyedBody(files string) string {
	return "name: " + setName + "\napiKeys: [" + testsecret.Decode("a2V5LWI=") + "]\n" + files
}

func bootstrap(source *flagsource.Event) flagsource.Event {
	event := *source
	event.Set = flagsource.BootstrapRef()

	return event
}

// noFiles is the event of a definition that was read while none of its files could be.
func noFiles(body, detail string) flagsource.Event {
	return flagsource.Event{
		Kind: flagsource.KindUnreadable, Set: ref(setOne), Marker: detail + body,
		Reason: flagsource.ReasonNotFound, Detail: detail, Bytes: []byte(body),
	}
}

// failedFile is the event of a definition whose file fileA could not be read, with the other files as given.
func failedFile(body string, others map[string]string) flagsource.Event {
	event := setEvent(setOne, body, others)
	event.Failed = []flagsource.FileFailure{{
		Ref: ref(fileA), Kind: flagsource.FileFlags, Reason: flagsource.ReasonUnavailable, Detail: missing,
	}}

	return event
}

func withSegments(source *flagsource.Event, body string) flagsource.Event {
	event := *source
	event.Marker += body
	event.Files = append(event.Files, flagsource.File{
		Ref: ref(fileSeg), Kind: flagsource.FileSegments, Marker: body, Bytes: []byte(body),
	})

	return event
}

func oneFile(body string) flagsource.Event {
	return setEvent(setOne, body, map[string]string{fileA: flagFile(1)})
}

func twoFiles(body string) flagsource.Event {
	return setEvent(setOne, body, map[string]string{fileA: flagFile(1), fileB: flagFile(2)})
}

// servedContent lists the bodies of the flags and segments objects of the last generation, sorted.
func servedContent(rec *recorder) []string {
	all := rec.all()
	out := []string{}

	if len(all) == 0 {
		return out
	}

	objects := all[len(all)-1].Objects
	for name := range objects {
		if obj := objects[name]; obj.Kind != flagspec.KindFlagSets {
			out = append(out, string(obj.Bytes))
		}
	}

	slices.Sort(out)

	return out
}

// Content that was read while a flag set had API keys is never served without a key; content of a public flag set
// still goes behind new keys, and a flag set that stays public keeps it through a failed read.
func TestConsumer_Handle_KeysRemoved(t *testing.T) {
	t.Parallel()

	key := testsecret.Decode("a2V5LWE=")
	public := map[string][]string{setName: nil}
	keyed := map[string][]string{setName: {key}}
	none := map[string][]string{}
	booted := map[string][]string{flagsource.DefaultFlagSetName: nil}
	bootKeys := "name: " + flagsource.DefaultFlagSetName + "\napiKeys: [" + key + "]\n"
	bootNone := "name: " + flagsource.DefaultFlagSetName + "\n"

	tests := []struct {
		wantSets    map[string][]string
		name        string
		events      []flagsource.Event
		wantContent []string
		wantWarns   int
	}{
		{
			name:      "keys removed, files missing",
			events:    []flagsource.Event{oneFile(keyedBody(namedFiles)), noFiles(publicBody(namedFiles), missing)},
			wantSets:  none,
			wantWarns: 1,
		},
		{
			name: "keys removed, listing refused",
			events: []flagsource.Event{
				oneFile(keyedBody(namedFiles)),
				noFiles(publicBody(namedFiles), "flags: the store refuses to list a prefix (forbidden)"),
			},
			wantSets: none, wantWarns: 1,
		},
		{
			name:     "keys removed, prefix matches nothing",
			events:   []flagsource.Event{oneFile(keyedBody(namedFiles)), setEvent(setOne, publicBody(namedFiles), nil)},
			wantSets: none, wantWarns: 1,
		},
		{
			name: "keys removed, one of several files broken",
			events: []flagsource.Event{
				twoFiles(keyedBody(namedTwo)),
				failedFile(publicBody(namedTwo), map[string]string{fileB: flagFile(2)}),
			},
			wantSets: public, wantContent: []string{flagFile(2)}, wantWarns: 1,
		},
		{
			name: "keys removed, segments file broken",
			events: []flagsource.Event{
				withSegments(new(oneFile(keyedBody(namedSeg))), segKeyed),
				withSegments(new(oneFile(publicBody(namedSeg))), "segments: {"),
			},
			wantSets: none, wantWarns: 1,
		},
		{
			name: "bootstrap section, files missing",
			events: []flagsource.Event{
				bootstrap(new(oneFile(bootKeys + namedFiles))), bootstrap(new(noFiles(bootNone+namedFiles, missing))),
			},
			wantSets: none, wantWarns: 1,
		},
		{
			name: "bootstrap section, one of several files broken",
			events: []flagsource.Event{
				bootstrap(new(twoFiles(bootKeys + namedTwo))),
				bootstrap(new(failedFile(bootNone+namedTwo, map[string]string{fileB: flagFile(2)}))),
			},
			wantSets: booted, wantContent: []string{flagFile(2)}, wantWarns: 1,
		},
		{
			name: "keys removed, files read again",
			events: []flagsource.Event{
				oneFile(keyedBody(namedFiles)), noFiles(publicBody(namedFiles), missing),
				oneFile(publicBody(namedFiles)),
			},
			wantSets: public, wantContent: []string{flagFile(1)}, wantWarns: 1,
		},
		{
			name: "keys removed and restored, one file broken throughout",
			events: []flagsource.Event{
				twoFiles(keyedBody(namedTwo)),
				failedFile(publicBody(namedTwo), map[string]string{fileB: flagFile(2)}),
				failedFile(publicBody(namedTwo), map[string]string{fileB: flagFile(3)}),
				failedFile(keyedBody(namedTwo), map[string]string{fileB: flagFile(3)}),
			},
			wantSets: keyed, wantContent: []string{flagFile(3)}, wantWarns: 1,
		},
		{
			name: "keys removed and restored, files missing throughout",
			events: []flagsource.Event{
				oneFile(keyedBody(namedFiles)), noFiles(publicBody(namedFiles), missing),
				noFiles(keyedBody(namedFiles), missing),
			},
			wantSets: none, wantWarns: 1,
		},
		{
			name: "newer public content, keys back with the file missing",
			events: []flagsource.Event{
				oneFile(keyedBody(namedFiles)),
				setEvent(setOne, publicBody(namedFiles), map[string]string{fileA: flagFile(2)}),
				noFiles(keyedBody(namedFiles), missing),
			},
			wantSets: keyed, wantContent: []string{flagFile(2)}, wantWarns: 1,
		},
		{
			name: "a file left while public, keys back with the other missing",
			events: []flagsource.Event{
				twoFiles(keyedBody(namedTwo)),
				setEvent(setOne, publicBody(namedFiles), map[string]string{fileA: flagFile(3)}),
				noFiles(keyedBody(namedFiles), missing),
			},
			wantSets: keyed, wantContent: []string{flagFile(3)}, wantWarns: 1,
		},
		{
			name: "keys removed, another key with the file still broken",
			events: []flagsource.Event{
				twoFiles(keyedBody(namedTwo)),
				failedFile(publicBody(namedTwo), map[string]string{fileB: flagFile(2)}),
				failedFile(otherKeyedBody(namedTwo), map[string]string{fileB: flagFile(2)}),
			},
			wantSets:    map[string][]string{setName: {testsecret.Decode("a2V5LWI=")}},
			wantContent: []string{flagFile(2)}, wantWarns: 1,
		},
		{
			name:     "public goes behind keys, files missing",
			events:   []flagsource.Event{oneFile(publicBody(namedFiles)), noFiles(keyedBody(namedFiles), missing)},
			wantSets: keyed, wantContent: []string{flagFile(1)},
		},
		{
			name: "public goes behind keys, one file broken",
			events: []flagsource.Event{
				twoFiles(publicBody(namedTwo)),
				failedFile(keyedBody(namedTwo), map[string]string{fileB: flagFile(2)}),
			},
			wantSets: keyed, wantContent: []string{flagFile(1), flagFile(2)},
		},
		{
			name:     "public stays public, files missing",
			events:   []flagsource.Event{oneFile(publicBody(namedFiles)), noFiles(publicBody(namedFiles), missing)},
			wantSets: public, wantContent: []string{flagFile(1)},
		},
		{
			name: "public stays public, one file broken",
			events: []flagsource.Event{
				twoFiles(publicBody(namedTwo)),
				failedFile(publicBody(namedTwo), map[string]string{fileB: flagFile(2)}),
			},
			wantSets: public, wantContent: []string{flagFile(1), flagFile(2)},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig, logs := newLoggedRig(t)

			for _, event := range tt.events {
				rig.feed(event, passWithBootstrap(setOne))
			}

			rig.feed(passWithBootstrap(setOne))

			assert.Equal(t, tt.wantSets, owners(t, rig.rec))
			assert.ElementsMatch(t, tt.wantContent, servedContent(rig.rec))
			assert.Len(t, logs.lines(msgWithheld), tt.wantWarns)
			assert.NotContains(t, logs.buf.String(), key)
		})
	}
}

// A restart from the cache directory serves the keyed flag set under its keys only; the definition without keys never
// takes its content, not after the restart and not after a second restart from the record saved then.
func TestConsumer_Seed_KeysRemoved(t *testing.T) {
	t.Parallel()

	key := testsecret.Decode("a2V5LWE=")
	gen := generationOf(t, twoFiles(keyedBody(namedTwo)), pass(setOne))

	tests := []struct {
		wantSets    map[string][]string
		name        string
		wantContent []string
		event       flagsource.Event
	}{
		{name: "store down", event: noFiles(publicBody(namedTwo), missing), wantSets: map[string][]string{}},
		{
			name:     "one of several files broken",
			event:    failedFile(publicBody(namedTwo), map[string]string{fileB: flagFile(2)}),
			wantSets: map[string][]string{setName: nil}, wantContent: []string{flagFile(2)},
		},
		{
			name: "keys kept", event: noFiles(keyedBody(namedTwo), missing),
			wantSets: map[string][]string{setName: {key}}, wantContent: []string{flagFile(1), flagFile(2)},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			saved := restoredOf(gen)

			for restart := range 2 {
				var next *flagdata.Generation

				rec := &recorder{}
				cons := flagdata.New(&flagdata.Config{
					Applier: rec, Now: newFakeClock().Now,
					OnGeneration: func(got *flagdata.Generation) { next = got },
				})
				cons.Seed(saved)

				for _, event := range []flagsource.Event{tt.event, pass(setOne)} {
					cons.Handle(t.Context(), &event)
				}

				assert.Equal(t, tt.wantSets, owners(t, rec), "restart %d", restart)
				assert.ElementsMatch(t, tt.wantContent, servedContent(rec), "restart %d", restart)

				if next != nil {
					saved = restoredOf(next)
				}

				require.NotEmpty(t, rec.all(), "restart %d", restart)
			}
		})
	}
}
