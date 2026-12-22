package flagspec_test

import (
	"time"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

const (
	fileManifestYAML  = "manifest.yaml"
	fileFlagSetYAML   = "flagset.yaml"
	fileFlagFileYAML  = "flagfile.yaml"
	nameCheckoutFlags = "checkout-flags"
	nameFlagSets      = "flagsets"
	channelStable     = "stable"
	variationOff      = "off"
	queryBeta         = "beta eq true"
	queryXEq1         = "x eq 1"
	keyOwner          = "owner"
	textABC           = "abc"
	textYes           = "yes"
	textNull          = "null"
	algoMD5           = "md5"
	extJSON           = ".json"
	extYAML           = ".yaml"
	pathObject0Name   = "objects[0].name"
	connFlagsEU       = "flags-eu"
	connControl       = "control"
	textExp           = "1e3"
	textTrue          = "true"
	nameANumber       = "a number"
	nameEmpty         = "empty"
	textDate          = "2026-01-01"
	keyFloat          = "float"
	resultOK          = "ok 2"
	reasonSyntax      = "syntax error"
	keyInt            = "int"
	keyHuge           = "huge"
	keyList           = "list"
)

// fixtureTime is a fixed instant: the tests never read the wall clock.
func fixtureTime(day int) *time.Time {
	t := time.Date(2026, time.January, day, 3, 4, 5, 0, time.UTC)

	return &t
}

// fixtureFlags covers every flag type; its values survive a JSON round trip (no integers in any values).
func fixtureFlags() flagspec.Flags {
	return flagspec.Flags{
		"new-checkout": {
			TrackEvents: new(false),
			Disable:     new(false),
			Version:     new("1.2"),
			Variations:  map[string]any{"on": true, variationOff: false},
			Targeting: []flagspec.Rule{
				{
					Name: new("beta"), Query: new(queryBeta), OnError: new("match"),
					Percentage: map[string]float64{"on": 100, variationOff: 0},
				},
				{
					Name:  new("ramp"),
					Query: new(`country eq "FR"`),
					ProgressiveRollout: &flagspec.ProgressiveRollout{
						Initial: &flagspec.ProgressiveRolloutStep{
							Variation:  new(variationOff),
							Percentage: new(0.0),
							Date:       flagspec.UTCPtr(*fixtureTime(1)),
						},
						End: &flagspec.ProgressiveRolloutStep{
							Variation:  new("on"),
							Percentage: new(100.0),
							Date:       flagspec.UTCPtr(*fixtureTime(2)),
						},
					},
				},
			},
			BucketingKey: new("targetingKey"),
			DefaultRule:  &flagspec.Rule{Variation: new(variationOff)},
			ScheduledRollout: []flagspec.ScheduledStep{{
				Date:        flagspec.UTCPtr(*fixtureTime(3)),
				DefaultRule: &flagspec.Rule{Variation: new("on")},
				Metadata:    map[string]any{"step": "full"},
			}},
			Experimentation: &flagspec.Experimentation{
				Start: flagspec.UTCPtr(*fixtureTime(4)),
				End:   flagspec.UTCPtr(*fixtureTime(5)),
			},
			Metadata: map[string]any{keyOwner: "payments", "ratio": 1.5, "tags": []any{textYes, "007"}},
		},
		"banner": {
			Variations:  map[string]any{"a": textYes, "b": "no", "c": 0.5, "d": textDate},
			DefaultRule: &flagspec.Rule{Variation: new("a")},
		},
	}
}

func fixtureDocument() *flagspec.Document {
	flags := flagspec.ChecksumOf([]byte("flags"))
	sets := flagspec.ChecksumOf([]byte("flag sets"))

	return &flagspec.Document{
		Channel:    channelStable,
		Generation: 7,
		CreatedAt:  fixtureTime(2),
		Objects: []flagspec.Object{
			{
				Name:       nameCheckoutFlags,
				Kind:       flagspec.KindFlags,
				Connection: connFlagsEU,
				Key:        keyOf(flags),
				Checksum:   flags,
				Size:       5,
				Format:     flagspec.FormatYAML,
				VersionID:  "v1",
			},
			{
				Name:       nameFlagSets,
				Kind:       flagspec.KindFlagSets,
				Connection: connControl,
				Version:    1,
				Key:        keyOf(sets),
				Checksum:   sets,
				Size:       9,
				Format:     flagspec.FormatYAML,
			},
		},
	}
}

func fixtureFlagSet() *flagspec.FlagSetFile {
	return &flagspec.FlagSetFile{FlagSets: []flagspec.FlagSet{
		{
			Name:    "checkout",
			Sources: []string{nameCheckoutFlags},
			APIKeys: []string{apiKeyOne()},
		},
		{Name: "no-keys-yet", Sources: []string{nameCheckoutFlags}},
	}}
}

// keyOf is the key of an object of that checksum in a store: objects/sha256/<2 hex>/<hex>.yaml.
func keyOf(sum flagspec.Checksum) string {
	return "objects/" + sum.Algorithm + "/" + sum.Value[:2] + "/" + sum.Value + "." + flagspec.FormatYAML
}

// apiKeyOne returns the fake value that the tests use.
func apiKeyOne() string {
	return testsecret.Decode("a2V5LWNoZWNrb3V0LW9uZQ==")
}
