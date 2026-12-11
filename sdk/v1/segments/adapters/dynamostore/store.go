// Package dynamostore is the store adapter of the segment writer over a DynamoDB client that the caller owns: the
// table of the relay (the one of the flags, see the user guide) with the layouts "set" and "keys". The writer never
// closes the client. Give it a client that is instrumented and every request is a client span.
//
// Resend safety of the requests, for the retryer that the caller configured on the client (the adapter adds no retry of
// its own, except for the unprocessed items of a batch):
//
//	conditional lock update (take, renew, release)  safe: the owner token makes it idempotent
//	UpdateItem ADD ids / DELETE ids, BatchWriteItem puts and deletes, TransactWriteItems of a replacement  safe
//	UpdateItem ADD version 1 (the signal)  NOT idempotent: a resend after a lost answer raises the version twice, which
//	  is one extra, harmless signal
//	SetPending, ClearPending  safe
//
// The IAM actions that the adapter needs on the table are listed by [RequiredActions]; Query is also needed on the
// index members_idx.
package dynamostore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

var (
	// ErrBadOptions is returned by [New] for a nil client, a missing table name or an option out of its bounds.
	ErrBadOptions = errors.New("segments: invalid dynamodb store options")
	// ErrUnsupported is returned for a call that the layout of the segment cannot do: a whole replacement of the keys
	// layout.
	ErrUnsupported = errors.New("segments: the keys layout cannot be replaced whole")
	// ErrEmptyReplacement is returned for a replacement without a member that did not allow it.
	ErrEmptyReplacement = errors.New("segments: the replacement has no member")
	// ErrLockHeld is returned by a replacement when the token does not hold a live lock of the segment (another writer
	// holds it, or it ended: a swap never takes a lock).
	ErrLockHeld = errors.New("segments: the lock of the segment is held by another writer")
	// ErrUnprocessed is returned when a batch request left items unprocessed after the bounded number of tries.
	ErrUnprocessed = errors.New("segments: the table left items unprocessed")
	// ErrBadMetaName is returned for a metadata key from which no segment name can be read.
	ErrBadMetaName = errors.New("segments: not a metadata key of a segment")
)

const (
	maxUnprocessedTries = 6
	unprocessedDelay    = 50 * time.Millisecond
	batchGetLimit       = 100
	batchWriteLimit     = 25
	setPageSize         = 1000
	// itemHeadroom is the room that a set item keeps for the attributes the adapter does not count.
	itemHeadroom = 1024
)

// RequiredActions lists the IAM actions that a writer needs on the table (and Query also on its index members_idx):
// the user guide shows them as a policy, and the tests refuse every call outside this list. PutItem and DeleteItem are
// there because BatchWriteItem and TransactWriteItems are authorised by the action of each item that they write.
func RequiredActions() []string {
	return []string{
		"dynamodb:GetItem", "dynamodb:BatchGetItem", "dynamodb:Query", "dynamodb:UpdateItem",
		"dynamodb:PutItem", "dynamodb:DeleteItem", "dynamodb:BatchWriteItem", "dynamodb:TransactWriteItems",
	}
}

// API is the part of the DynamoDB client that the adapter uses; *dynamodb.Client implements it.
type API interface {
	GetItem(
		ctx context.Context, in *dynamodb.GetItemInput, opts ...func(*dynamodb.Options),
	) (*dynamodb.GetItemOutput, error)
	BatchGetItem(
		ctx context.Context, in *dynamodb.BatchGetItemInput, opts ...func(*dynamodb.Options),
	) (*dynamodb.BatchGetItemOutput, error)
	Query(
		ctx context.Context, in *dynamodb.QueryInput, opts ...func(*dynamodb.Options),
	) (*dynamodb.QueryOutput, error)
	UpdateItem(
		ctx context.Context, in *dynamodb.UpdateItemInput, opts ...func(*dynamodb.Options),
	) (*dynamodb.UpdateItemOutput, error)
	DeleteItem(
		ctx context.Context, in *dynamodb.DeleteItemInput, opts ...func(*dynamodb.Options),
	) (*dynamodb.DeleteItemOutput, error)
	BatchWriteItem(
		ctx context.Context, in *dynamodb.BatchWriteItemInput, opts ...func(*dynamodb.Options),
	) (*dynamodb.BatchWriteItemOutput, error)
	TransactWriteItems(
		ctx context.Context, in *dynamodb.TransactWriteItemsInput, opts ...func(*dynamodb.Options),
	) (*dynamodb.TransactWriteItemsOutput, error)
}

// Store is a [store.Store] over a DynamoDB client.
type Store struct {
	api   API
	wait  func(ctx context.Context, delay time.Duration) error
	table string
}

var _ store.Store = (*Store)(nil)

// Option changes a [Store].
type Option func(*Store)

// WithWait sets the pause of the adapter (the pause before a batch is asked again). A test passes one
// that returns at once.
func WithWait(wait func(ctx context.Context, delay time.Duration) error) Option {
	return func(s *Store) { s.wait = wait }
}

// New returns a store over the client and the table of the relay. The client is the caller's: the store builds no
// client, reads no AWS configuration or environment and never closes it. A nil client is refused with [ErrBadOptions].
func New(client API, table string, opts ...Option) (*Store, error) {
	if client == nil {
		return nil, fmt.Errorf("%w: the client is nil", ErrBadOptions)
	}

	if table == "" {
		return nil, fmt.Errorf("%w: the table name is empty", ErrBadOptions)
	}

	out := &Store{api: client, table: table, wait: ctxwait.Sleep}

	for _, opt := range opts {
		if opt != nil {
			opt(out)
		}
	}

	return out, nil
}
