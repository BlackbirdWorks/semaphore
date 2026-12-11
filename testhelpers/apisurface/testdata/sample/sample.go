package sample

import (
	"net/http"

	"gopkg.in/yaml.v3"
)

// Limit is exported.
const Limit = 3

const hidden = 1

type Public struct {
	Client *http.Client
	Node   yaml.Node
	secret int
}

type private struct{}

func (p *Public) Do(x int) error { return nil }

func (private) Skipped() {}

func (*private) AlsoSkipped() {}

func Generic[T any](v T) T { return v }

type Box[T any] struct{ V T }

func (b *Box[T]) Get() T { return b.V }
