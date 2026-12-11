package sample

import (
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"github.com/valkey-io/valkey-go"
	renamed "gopkg.in/yaml.v3"
)

// Clients holds a type of a path with a version, of a path with a "go-" prefix, of a package whose name is not the last
// element of the path, and of an import that the file renames.
type Clients struct {
	Rows   pgx.Rows
	Redis  redis.UniversalClient
	Valkey valkey.Client
	Doc    renamed.Node
}

type session struct{}

// Open returns a type that is not exported: its exported methods can be called, so they are part of the API.
func Open() *session { return nil }

func (*session) Close() error { return nil }

func (*session) closed() bool { return false }

func (*session) Handle() *handle { return nil }

type handle struct{}

func (handle) Read() {}
