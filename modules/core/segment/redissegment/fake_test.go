package redissegment_test

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
)

// fakeReply is the scripted reply of one command: an error or a value.
type fakeReply struct {
	value any
	err   error
}

// fakeStore is an in-memory stand-in for the client: it answers SMISMEMBER and EXISTS from its data and records the
// commands of every pipeline.
type fakeStore struct {
	late      map[string][]string // sets that appear when a command names their key, see arrive
	values    map[string]string   // string keys: the version keys
	reply     func(args []any) *fakeReply
	unknown   map[string]bool
	exec      func(ctx context.Context) error
	keys      map[string]bool
	scripts   map[string]bool
	sets      map[string]map[string]bool
	pipelines [][]string
	txs       int // pipelines played as a transaction
	pageSize  int // the most members of an SSCAN page, zero means one page with every member
	completed int // when exec fails, this many commands (from the first) got their reply before the failure
	mu        sync.Mutex
	honourCtx bool // Exec fails when its context has ended, as a client does
	noTx      bool // the store refuses MULTI, as an ACL user without +multi does
	unstamped bool // a failed exec leaves the completed commands without the error, as a cluster client does
}

type fakePipe struct {
	redis.Pipeliner

	store *fakeStore
	cmds  []*redis.Cmd
	tx    bool
}

func (f *fakeStore) Pipeline() redis.Pipeliner { //nolint:ireturn // implements redissegment.Client
	return &fakePipe{store: f}
}

// TxPipelined runs fn on a pipeline that the store plays as one transaction: see fakePipe.Exec.
func (f *fakeStore) TxPipelined(ctx context.Context, fn func(redis.Pipeliner) error) ([]redis.Cmder, error) {
	pipe := &fakePipe{store: f, tx: true}

	err := fn(pipe)
	if err != nil {
		return nil, err
	}

	return pipe.Exec(ctx)
}

// commands returns the commands of each pipeline, each as "name arg arg".
func (f *fakeStore) commands() [][]string {
	f.mu.Lock()
	defer f.mu.Unlock()

	out := make([][]string, len(f.pipelines))
	for i := range f.pipelines {
		out[i] = append([]string{}, f.pipelines[i]...)
	}

	return out
}

func (p *fakePipe) Process(_ context.Context, cmd redis.Cmder) error {
	if rc, ok := cmd.(*redis.Cmd); ok {
		p.cmds = append(p.cmds, rc)
	}

	return nil
}

func (p *fakePipe) Len() int { return len(p.cmds) }

func (p *fakePipe) Do(ctx context.Context, args ...any) *redis.Cmd {
	cmd := redis.NewCmd(ctx, args...)
	p.cmds = append(p.cmds, cmd)

	return cmd
}

func render(args []any) string {
	parts := make([]string, len(args))
	for i, a := range args {
		parts[i] = fmt.Sprint(a)
	}

	return strings.Join(parts, " ")
}

func (p *fakePipe) Exec(ctx context.Context) ([]redis.Cmder, error) {
	store := p.store

	ctxErr := ctx.Err()
	if ctxErr != nil && store.honourCtx {
		p.fail(ctxErr)

		return nil, fmt.Errorf("context: %w", ctxErr)
	}

	rendered := make([]string, len(p.cmds))
	for i, cmd := range p.cmds {
		rendered[i] = render(cmd.Args())
	}

	store.mu.Lock()
	store.pipelines = append(store.pipelines, rendered)
	store.mu.Unlock()

	if store.exec != nil {
		execErr := store.exec(ctx)
		if execErr != nil {
			p.fail(execErr)

			return nil, execErr
		}
	}

	if p.tx {
		store.mu.Lock()
		store.txs++
		store.mu.Unlock()

		if store.noTx {
			refused := serverError{msg: "ERR unknown command 'MULTI'"}

			p.fail(refused)

			return nil, refused
		}

		// a transaction runs its commands with nothing in between: a set that is created while they are queued is
		// there for all of them
		for _, cmd := range p.cmds {
			store.arrive(cmd)
		}

		for _, cmd := range p.cmds {
			store.play(cmd)
		}

		return nil, nil
	}

	for _, cmd := range p.cmds {
		store.play(cmd)
		store.arrive(cmd)
	}

	return nil, nil
}

// arrive creates the set that a test arranged to appear when a command names its key: the commands after it see
// the set. Each set is created once.
func (f *fakeStore) arrive(cmd *redis.Cmd) {
	key := keyOf(cmd.Args())

	f.mu.Lock()
	defer f.mu.Unlock()

	members, ok := f.late[key]
	if !ok {
		return
	}

	delete(f.late, key)

	f.sets[key] = map[string]bool{}
	for _, id := range members {
		f.sets[key][id] = true
	}
}

// txCount is the number of pipelines that the store played as a transaction.
func (f *fakeStore) txCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.txs
}

// fail plays what a client does when the pipeline fails: it reads the replies in order, and at the end stamps the
// error on every command that has none.
func (p *fakePipe) fail(execErr error) {
	for i, cmd := range p.cmds {
		if i < p.store.completed {
			p.store.play(cmd)

			if p.store.unstamped {
				continue
			}
		}

		cmd.SetErr(execErr)
	}
}

// cached tells whether the store has the script of the SHA in its cache.
func (f *fakeStore) cached(sha any) bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	//nolint:errcheck // optional type assertion in test fake or helper
	name, _ := sha.(string)

	return f.scripts[name]
}

// cache keeps the script of an EVAL, as a store does.
func (f *fakeStore) cache(name string, args []any) {
	if name != "eval" && name != cmdEvalRO {
		return
	}

	//nolint:errcheck // optional type assertion in test fake or helper
	if text, _ := args[1].(string); text == redissegment.Script {
		f.mu.Lock()
		defer f.mu.Unlock()

		if f.scripts == nil {
			f.scripts = map[string]bool{}
		}

		f.scripts[redissegment.ScriptSHA] = true
	}
}

// evalAnswer plays Script: the existence of the key, then the answer for each id.
func (f *fakeStore) evalAnswer(args []any) any {
	//nolint:errcheck // optional type assertion in test fake or helper
	key, _ := args[3].(string)
	out := []any{int64(0)}

	if _, ok := f.sets[key]; ok {
		out[0] = int64(1)
	}

	for _, id := range args[4:] {
		//nolint:errcheck // optional type assertion in test fake or helper
		s, _ := id.(string)
		if f.sets[key][s] {
			out = append(out, int64(1))
		} else {
			out = append(out, int64(0))
		}
	}

	return out
}

func (f *fakeStore) answer(args []any) any {
	//nolint:errcheck // optional type assertion in test fake or helper
	name, _ := args[0].(string)
	if len(args) < 2 {
		return "PONG"
	}

	if strings.HasPrefix(name, "eval") {
		if len(args) == 3 {
			return int64(1) // the probe of Init: return 1
		}

		return f.evalAnswer(args)
	}

	//nolint:errcheck // optional type assertion in test fake or helper
	key, _ := args[1].(string)

	switch strings.ToLower(name) {
	case cmdSScan:
		return f.sscan(key, args)
	case "get":
		return nil
	case cmdSMIsMember:
		set := f.sets[key]
		out := make([]any, 0, len(args)-2)

		for _, id := range args[2:] {
			//nolint:errcheck // optional type assertion in test fake or helper
			s, _ := id.(string)
			if set[s] {
				out = append(out, int64(1))
			} else {
				out = append(out, int64(0))
			}
		}

		return out
	case cmdPing:
		return "PONG"
	case cmdExists:
		if _, ok := f.sets[key]; ok || f.keys[key] {
			return int64(1)
		}

		return int64(0)
	}

	return nil
}

// play sets the reply of one command: the scripted one, a refusal, or what the data say.
func (f *fakeStore) play(cmd *redis.Cmd) {
	args := cmd.Args()
	//nolint:errcheck // optional type assertion in test fake or helper
	name, _ := args[0].(string)

	scripted := (*fakeReply)(nil)
	if f.reply != nil {
		scripted = f.reply(args)
	}

	switch {
	case scripted == nil && f.unknown[name]:
		cmd.SetErr(serverError{msg: "ERR unknown command '" + name + "'"})
	case scripted == nil && strings.HasPrefix(name, "evalsha") && !f.cached(args[1]):
		cmd.SetErr(serverError{msg: "NOSCRIPT No matching script. Please use EVAL."})
	case scripted == nil && strings.EqualFold(name, "get"):
		//nolint:errcheck // optional type assertion in test fake or helper
		key, _ := args[1].(string)

		f.mu.Lock()
		val, ok := f.values[key]
		f.mu.Unlock()

		if !ok {
			cmd.SetErr(redis.Nil)

			break
		}

		cmd.SetVal(val)
	case scripted == nil:
		f.cache(name, args)
		cmd.SetVal(f.answer(args))
	case scripted.err != nil:
		cmd.SetErr(scripted.err)
	default:
		cmd.SetVal(scripted.value)
	}
}

// sscan plays one SSCAN page over the sorted members of the set: the cursor is an index.
func (f *fakeStore) sscan(key string, args []any) any {
	members := slices.Sorted(maps.Keys(f.sets[key]))

	page := f.pageSize
	if page == 0 {
		page = len(members) + 1 // one page with every member
	}

	//nolint:errcheck // test fake parses controlled numeric arg
	start, _ := strconv.Atoi(fmt.Sprint(args[2]))
	end := min(start+page, len(members))
	next := "0"

	if end < len(members) {
		next = strconv.Itoa(end)
	}

	items := make([]any, 0, end-start)
	for _, member := range members[start:end] {
		items = append(items, member)
	}

	return []any{next, items}
}

// socketsOf reports the timeouts of a go-redis client, as the caller that made the client does: nil for a double.
func socketsOf(client redissegment.Client) *redissegment.SocketTimeouts {
	switch typed := client.(type) {
	case *redis.Client:
		opts := typed.Options()

		return &redissegment.SocketTimeouts{
			ContextTimeoutEnabled: opts.ContextTimeoutEnabled, Read: opts.ReadTimeout, Write: opts.WriteTimeout,
			Dial: opts.DialTimeout,
		}
	case *redis.ClusterClient:
		opts := typed.Options()

		return &redissegment.SocketTimeouts{
			ContextTimeoutEnabled: opts.ContextTimeoutEnabled, Read: opts.ReadTimeout, Write: opts.WriteTimeout,
			Dial: opts.DialTimeout,
		}
	}

	return nil
}
