package events

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/notifier/discordnotifier"
	"github.com/blackbirdworks/semaphore/notifier/microsoftteamsnotifier"
	"github.com/blackbirdworks/semaphore/notifier/slacknotifier"
	"github.com/blackbirdworks/semaphore/notifier/webhooknotifier"
	"github.com/blackbirdworks/semaphore/pkgs/secret"
)

// builtNotifier is the notifier a builder made: a struct, so that the builders return a concrete type.
type builtNotifier struct {
	notifier.Notifier
}

// NotifierDef is a notifier built from its spec, not started yet.
type NotifierDef struct {
	// Notifier is the engine notifier. It is sealed: it holds the secrets of the entry in clear.
	Notifier secret.Of[notifier.Notifier]
	// built are the secret values the definition was built from.
	built *secretValues
	// Name is the name of the entry in the notifiers section.
	Name string
	// Kind is the kind of the notifier.
	Kind string
	// Identity changes when the settings of the notifier change. It holds nothing of the secrets: a definition the
	// builder made keeps them apart. A reload keeps a notifier whose identity and secrets did not change.
	Identity string
}

// Notifiers builds the notifiers of the specs, sorted by name. It returns every failing entry, each as an
// [EntryError], and no notifier when one failed.
func (b Builder) Notifiers(_ context.Context, specs Specs) ([]NotifierDef, error) {
	names := slices.Sorted(maps.Keys(specs.Notifiers))
	defs := make([]NotifierDef, 0, len(names))

	var errs []error

	for i, name := range names {
		def, err := b.notifier(name, new(specs.Notifiers[name]), specs.Hostname)
		if err != nil {
			errs = append(errs, &EntryError{Resource: "notifiers", Index: i, Name: name, Err: err})

			continue
		}

		defs = append(defs, def)
	}

	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}

	return defs, nil
}

func (b Builder) notifier(
	name string, spec *bootstrap.Notifier, hostname string,
) (NotifierDef, error) {
	id, err := newIdentity(spec.Kind, *spec)
	if err != nil {
		return NotifierDef{}, err
	}

	var built builtNotifier

	switch spec.Kind {
	case bootstrap.NotifierSlack, bootstrap.NotifierMicrosoftTeams, bootstrap.NotifierDiscord:
		built, err = b.chatNotifier(id, spec, hostname)
	case bootstrap.NotifierWebhook:
		built, err = b.webhookNotifier(id, spec, hostname)
	default:
		return NotifierDef{}, fmt.Errorf("%w: %q", ErrUnknownKind, spec.Kind)
	}

	if err != nil {
		return NotifierDef{}, err
	}

	def := NewNotifierDef(name, spec.Kind, id.String(), built.Notifier)
	def.built = &id.compared

	return def, nil
}

func (b Builder) chatNotifier(id *identity, spec *bootstrap.Notifier, hostname string) (builtNotifier, error) {
	if !spec.WebhookURL.IsSet() {
		return builtNotifier{}, settingsError("webhookUrl", "is required")
	}

	url, err := b.secret(id, "webhookUrl", spec.WebhookURL)
	if err != nil {
		return builtNotifier{}, err
	}

	client := b.webhookClient()

	switch spec.Kind {
	case bootstrap.NotifierSlack:
		slack := &slacknotifier.Notifier{SlackWebhookURL: url, Hostname: hostname}
		if client != nil {
			slack.HTTPClient = client
		}

		return builtNotifier{Notifier: slack}, nil
	case bootstrap.NotifierMicrosoftTeams:
		return builtNotifier{Notifier: &microsoftteamsnotifier.Notifier{
			MicrosoftTeamsWebhookURL: url, HTTPClient: client, Hostname: hostname,
		}}, nil
	default: // bootstrap.NotifierDiscord
		discord := &discordnotifier.Notifier{DiscordWebhookURL: url, Hostname: hostname}
		if client != nil {
			discord.HTTPClient = client
		}

		return builtNotifier{Notifier: discord}, nil
	}
}

func (b Builder) webhookNotifier(id *identity, spec *bootstrap.Notifier, hostname string) (builtNotifier, error) {
	if !spec.EndpointURL.IsSet() {
		return builtNotifier{}, settingsError("endpointUrl", "is required")
	}

	endpoint, err := b.secret(id, "endpointUrl", spec.EndpointURL)
	if err != nil {
		return builtNotifier{}, err
	}

	signingKey, err := b.secret(id, "secret", spec.Secret)
	if err != nil {
		return builtNotifier{}, err
	}

	var headers map[string][]string

	if len(spec.Headers) > 0 {
		headers, err = b.headers(id, spec.Headers)
		if err != nil {
			return builtNotifier{}, err
		}
	}

	hook := &webhooknotifier.Notifier{
		EndpointURL: endpoint,
		Secret:      signingKey,
		Meta:        spec.Meta,
		Headers:     headers,
		Hostname:    hostname,
	}
	if client := b.webhookClient(); client != nil {
		hook.HTTPClient = client
	}

	return builtNotifier{Notifier: hook}, nil
}

// NewNotifierDef wraps an engine notifier in a definition [Notifications] can run.
func NewNotifierDef(name, kind, identity string, notif notifier.Notifier) NotifierDef {
	return NotifierDef{Name: name, Kind: kind, Identity: identity, Notifier: secret.Seal(notif)}
}

// String implements [fmt.Stringer]: the name and the kind, never the notifier or its identity hash.
func (d NotifierDef) String() string {
	return fmt.Sprintf("NotifierDef{name=%s kind=%s}", d.Name, d.Kind)
}

// GoString implements [fmt.GoStringer].
func (d NotifierDef) GoString() string { return d.String() }

// Format implements [fmt.Formatter] so that no verb prints the notifier.
func (d NotifierDef) Format(f fmt.State, _ rune) {
	//nolint:errcheck // fmt.State.Write errors cannot be returned from Format
	_, _ = f.Write([]byte(d.String()))
}

// LogValue implements [slog.LogValuer].
func (d NotifierDef) LogValue() slog.Value {
	return slog.StringValue(d.String())
}

// sameBuild tells whether a reload can keep what was built from d for other.
func (d NotifierDef) sameBuild(other NotifierDef) bool {
	return d.Identity == other.Identity && d.built.equal(other.built)
}
