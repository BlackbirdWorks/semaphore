package kvusage

import (
	"context"
	"errors"
)

const (
	codeExecAbort = "EXECABORT"
	codeNoPerm    = "NOPERM"
	codeReadOnly  = "READONLY"
)

// verdict is what the replies of one transaction say.
type verdict struct {
	err           error
	code          string
	command       string
	lost          int64
	refused       int
	retry         bool
	ambiguous     bool
	committed     bool
	markerRefused bool
	markerDenied  bool
	readOnly      bool
	applied       bool
}

type replyError struct {
	prefix string
	code   string
}

func (e *replyError) Error() string { return e.prefix + e.code }

func judge(cfg *Config, res *TxResult, ops []Op, marked bool) verdict {
	if res.MultiErr != nil {
		return judgeMultiRefused(cfg, res, ops)
	}

	if marked && markerRefusedOnly(res.QueueErrs, len(ops)) {
		return verdict{retry: true, markerRefused: true, err: &replyError{prefix: cfg.ReplyPrefix, code: codeNoPerm}}
	}

	if res.ExecErr == nil {
		return judgeCommitted(cfg, res.ExecElems, ops, marked)
	}

	queued, refused := judgeQueue(cfg, res, ops)
	if refused {
		return queued
	}

	if code, ok := replyCodeOf(res.ExecErr); ok && code == codeReadOnly {
		return readOnlyVerdict(cfg, res.ExecErr)
	}

	return verdict{retry: true, err: execCause(cfg, res.ExecErr), ambiguous: !replied(res.ExecErr)}
}

// readOnlyVerdict is the verdict of a reply of READONLY: the store is a replica; the flush stops and tries again later.
func readOnlyVerdict(cfg *Config, err error) verdict {
	return verdict{retry: true, readOnly: true, err: replyOnly(cfg, err)}
}

// judgeQueue is the verdict of a command that the server refused when it was queued, if one was.
func judgeQueue(cfg *Config, res *TxResult, ops []Op) (verdict, bool) {
	for i, err := range res.QueueErrs {
		if i >= len(ops) {
			break
		}

		code, replied := replyCodeOf(err)
		if !replied || code == codeExecAbort {
			continue
		}

		if code == codeReadOnly {
			return readOnlyVerdict(cfg, err), true
		}

		if refusedForGood(code) {
			return verdict{
				code:    code,
				command: ops[i].Verb(),
				lost:    lostUses(ops, func(int) bool { return true }),
				refused: len(ops),
			}, true
		}

		return verdict{retry: true, err: replyOnly(cfg, err)}, true
	}

	return verdict{}, false
}

func markerRefusedOnly(queueErrs []error, opCount int) bool {
	if opCount == 0 || len(queueErrs) < opCount {
		return false
	}

	for _, err := range queueErrs[:opCount-1] {
		if err != nil {
			return false
		}
	}

	code, ok := replyCodeOf(queueErrs[opCount-1])

	return ok && code == codeNoPerm
}

func replied(err error) bool {
	_, ok := errors.AsType[*serverError](err)

	return ok
}

func execCause(cfg *Config, err error) error {
	srv, ok := errors.AsType[*serverError](err)
	if ok && srv.execAbortACL() {
		return &replyError{prefix: cfg.ReplyPrefix, code: codeNoPerm}
	}

	return replyOnly(cfg, err)
}

func judgeMultiRefused(cfg *Config, res *TxResult, ops []Op) verdict {
	out := verdict{err: replyOnly(cfg, res.MultiErr)}

	for i := range ops {
		if i < len(res.QueueErrs) && res.QueueErrs[i] != nil {
			continue
		}

		if i < len(res.QueueReplies) && res.QueueReplies[i] != "QUEUED" {
			out.applied = true
		}
	}

	if !out.applied {
		return verdict{retry: true, err: out.err, ambiguous: !replied(res.MultiErr)}
	}

	refused := func(i int) bool { return i < len(res.QueueErrs) && res.QueueErrs[i] != nil }

	for i := range ops {
		if !refused(i) {
			continue
		}

		if out.refused == 0 {
			out.code = failureCode(res.QueueErrs[i])
			out.command = ops[i].Verb()
		}

		out.refused++
	}

	out.lost = lostUses(ops, refused)

	return out
}

func failureCode(err error) string {
	if code, ok := replyCodeOf(err); ok {
		return code
	}

	return "UNAVAILABLE"
}

func judgeCommitted(cfg *Config, elems []error, ops []Op, marked bool) verdict {
	if len(elems) != len(ops) {
		return verdict{retry: true, err: cfg.ErrUnavailable, ambiguous: true}
	}

	out := verdict{committed: true}
	counted := make([]bool, len(elems))

	for i, err := range elems {
		code, ok := replyCodeOf(err)
		if !ok {
			continue
		}

		if marked && i == len(elems)-1 && code == codeNoPerm {
			out.markerDenied = true

			continue
		}

		if out.refused == 0 {
			out.code = code
			out.command = ops[i].Verb()
		}

		counted[i] = true
		out.refused++
	}

	out.lost = lostUses(ops, func(i int) bool { return counted[i] })

	return out
}

// lostUses is the number of uses that the store refused in the commands of ops that refused tells, each use once: a use
// is counted in an hourly and in a daily counter, so when both refused it, or the daily one alone, the daily count
// is what is lost; when only hourly counters refused, the sum of those is.
func lostUses(ops []Op, refused func(i int) bool) int64 {
	type group struct{ daily, hourly int64 }

	groups := map[string]*group{}

	for i := range ops {
		if ops[i].Kind != OpHIncrBy || ops[i].Weight == 0 || !refused(i) {
			continue
		}

		id := ops[i].Rollup + "\x00" + ops[i].Field

		held := groups[id]
		if held == nil {
			held = &group{}
			groups[id] = held
		}

		if ops[i].Key == ops[i].Rollup {
			held.daily += ops[i].Weight
		} else {
			held.hourly += ops[i].Weight
		}
	}

	var total int64
	for _, held := range groups {
		total += max(held.daily, held.hourly)
	}

	return total
}

func replyCodeOf(err error) (string, bool) {
	if srv, ok := errors.AsType[*serverError](err); ok {
		return srv.code, true
	}

	return "", false
}

func replyOnly(cfg *Config, err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	}

	if srv, ok := errors.AsType[*serverError](err); ok {
		return &replyError{prefix: cfg.ReplyPrefix, code: srv.code}
	}

	return &unavailable{base: cfg.ErrUnavailable, cause: err}
}

// unavailable is [Config.ErrUnavailable] with the error that caused it kept for [errors.Is] and [errors.As] only: its
// text is the text of the base, so no address or message of the client reaches a log or a reply, and a caller that reads
// the class of the failure (refused, dns, tls, timeout) still can.
type unavailable struct {
	base  error
	cause error
}

func (u *unavailable) Error() string { return u.base.Error() }

func (u *unavailable) Unwrap() []error { return []error{u.base, u.cause} }

func refusedForGood(code string) bool {
	switch code {
	case codeNoPerm, "WRONGTYPE", "ERR":
		return true
	}

	return false
}

func causeOf(code string) string {
	switch code {
	case codeNoPerm:
		return "a missing permission"
	case "WRONGTYPE":
		return "a key of another type"
	}

	return "a command the server refuses"
}

type lossTally struct {
	code    string
	command string
	lost    int64
	cmds    int
}

func (t *lossTally) add(res verdict) {
	if res.refused == 0 {
		return
	}

	if t.cmds == 0 {
		t.code = res.code
		t.command = res.command
	}

	t.lost += res.lost
	t.cmds += res.refused
}
