package segmentadmin

// The scripts of the lock and of the conditional swap. Each runs on the node of one slot, with every key it touches
// declared in KEYS, so they work on a cluster. The batch of a stage and the swap are the only scripts; none of them
// walks a set.
const (
	// extendLua is the Lua function that every script uses to push the life of the lock: it moves the expiry of a key
	// only when the new life is longer than what is left, so a renewal never shortens a lock. A key without an expiry
	// (PTTL -1) is shorter than any life and gets one. A missing key (-2) never reaches it: every caller checks the
	// token first.
	extendLua = `local function extend(key, ms)
  local left = redis.call('PTTL', key)
  if left >= tonumber(ms) then return end
  redis.call('PEXPIRE', key, ms)
end
`

	// LockScript: KEYS lock. ARGV token, ttl in ms. Takes the lock when it is free, and again when it holds the token
	// (a call sent twice). Returns 1 when the lock is the run's, else 0.
	LockScript = `-- lock
local current = redis.call('GET', KEYS[1])
if current == false then
  redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
  return 1
end
if current == ARGV[1] then
  redis.call('PEXPIRE', KEYS[1], ARGV[2])
  return 1
end
return 0
`

	// RenewScript: KEYS lock. ARGV token, ttl in ms. Pushes the expiry of the lock forward only when the key still
	// holds the token: a key that expired is gone, so it is not taken again. Returns 1 when the lock is the run's, else
	// 0.
	RenewScript = `-- renew
` + extendLua + `if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
extend(KEYS[1], ARGV[2])
return 1
`

	// ClaimScript: KEYS lock, last, stale. ARGV token, tmp, stale ("1" when KEYS[3] is a key to remove). Does nothing
	// and returns 0 unless the lock holds the token.
	ClaimScript = `-- claim
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
if ARGV[3] == '1' and not pcall(redis.call, 'UNLINK', KEYS[3]) then redis.call('DEL', KEYS[3]) end
redis.call('SET', KEYS[2], ARGV[2])
return 1
`

	// StageScript: KEYS lock, tmp. ARGV token, ttl of the temporary key in ms, first ("1" for the first batch), ttl of
	// the lock in ms, members. Returns -1 when the lock is not the run's, -2 when a batch after the first finds no
	// temporary key, else the members that were new. The lock gets its own life, so a run that dies holds it for that
	// life and not for the one of the temporary key.
	StageScript = `
` + extendLua + `if redis.call('GET', KEYS[1]) ~= ARGV[1] then return -1 end
if ARGV[3] ~= '1' and redis.call('EXISTS', KEYS[2]) == 0 then return -2 end
local added = 0
local first = 5
while first <= #ARGV do
  local last = math.min(first + 999, #ARGV)
  added = added + redis.call('SADD', KEYS[2], unpack(ARGV, first, last))
  first = last + 1
end
redis.call('PEXPIRE', KEYS[2], ARGV[2])
extend(KEYS[1], ARGV[4])
return added
`

	// CommitScript: KEYS lock, tmp, live, old, committed, source. ARGV token, want, ttl in ms, empty ("1" for the
	// explicit empty import), source (the fingerprint of the input, empty for an input that has none). Returns the
	// codes below. A run that was swapped in once is answered 5 when it asks again. The swap, the mark of the run and
	// the record of the source are one step: a source fingerprint is stored exactly when the set it describes is live,
	// and a swap without one removes the old fingerprint, which no longer describes the set.
	CommitScript = `
local function record()
  redis.call('SET', KEYS[5], ARGV[1], 'PX', ARGV[3])
  if ARGV[5] == '' then return redis.call('DEL', KEYS[6]) end
  return redis.call('SET', KEYS[6], ARGV[5])
end
if redis.call('GET', KEYS[5]) == ARGV[1] then return 5 end
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 1 end
local want = tonumber(ARGV[2])
if ARGV[4] == '1' then
  local code = 0
  if ARGV[5] == '' then redis.call('DEL', KEYS[6]) end
  if not pcall(redis.call, 'UNLINK', KEYS[3]) then
    redis.call('DEL', KEYS[3])
    code = 4
  end
  record()
  return code
end
if redis.call('EXISTS', KEYS[2]) == 0 then return 2 end
if redis.call('SCARD', KEYS[2]) < want then return 3 end
-- A script is not rolled back when a command stops it (an ACL refuses it): the commands that can be refused run
-- before the first change to the live key. PERSIST of the temporary key comes before the rename, which keeps the
-- TTL of its source: after the rename a refused PERSIST would leave the live segment with the TTL of the staging
-- and it would expire. PEXPIRE of the old key (a no-op on a key that is absent) is refused here too, not after the
-- live key moved. The record of the source then ends the script; its DEL of the old fingerprint is refused here.
redis.call('PERSIST', KEYS[2])
redis.call('PEXPIRE', KEYS[4], ARGV[3])
if ARGV[5] == '' then redis.call('DEL', KEYS[6]) end
if redis.call('EXISTS', KEYS[3]) == 1 then
  redis.call('RENAME', KEYS[3], KEYS[4])
  redis.call('PEXPIRE', KEYS[4], ARGV[3])
end
redis.call('RENAME', KEYS[2], KEYS[3])
record()
return 0
`

	// ApplyScript: KEYS lock, key. ARGV token, ttl in ms, "add" or "rem", members. Returns -1 when the lock does not
	// hold the token, else the members that changed. It refreshes the lock.
	ApplyScript = `-- apply
` + extendLua + `if redis.call('GET', KEYS[1]) ~= ARGV[1] then return -1 end
local changed = 0
local first = 4
while first <= #ARGV do
  local last = math.min(first + 999, #ARGV)
  if ARGV[3] == 'add' then
    changed = changed + redis.call('SADD', KEYS[2], unpack(ARGV, first, last))
  else
    changed = changed + redis.call('SREM', KEYS[2], unpack(ARGV, first, last))
  end
  first = last + 1
end
extend(KEYS[1], ARGV[2])
return changed
`

	// MetaScript: KEYS lock, meta, and optionally set (a set in the slot of the metadata). ARGV token, updatedAt,
	// layout, mode, members, known ("1" when members is the count; else the field is removed), clear (a pending id, or
	// empty), versionOnly ("1" when the writer cannot prove its lock: only the version and the time are set; the
	// layout, mode, count, format, normalize, maxIdBytes and writer are left as the holder wrote them, except that a
	// layout and a mode that are missing are set, so the record always decodes), epoch (the identity of the record: set
	// only when the record has none, by an HGET and then an HSET in this step, so that the writer needs no command
	// outside its ACL, and writers that create it at once end with one; empty sets nothing), format ("1"), normalize,
	// maxIdBytes, writer (each written when non-empty and versionOnly is not "1"). The step begins with the lock: a
	// lock key that does not hold the token returns -1 and writes nothing (an empty token skips the check: the adapter
	// has renewed the lock before, for a lock key that lies in another slot than the metadata). Next it checks any
	// existing format field: a value other than "1" returns -2 and writes nothing. Grows the version by one, sets the
	// fields, removes the pending field when it holds the clear id, and returns the version. A version field that is
	// not a plain non-negative integer of at most 15 digits (a damaged record; a longer number is not exact in a Lua
	// double) counts as zero and is overwritten, so one write leaves a valid record. A key of another type than a hash
	// is an error of the server, and nothing is written. With a set key the members are counted (SCARD) in the same
	// step and the given count is not used.
	MetaScript = `-- meta
if ARGV[1] ~= '' and redis.call('GET', KEYS[1]) ~= ARGV[1] then return -1 end
local fmt = redis.call('HGET', KEYS[2], 'format')
if fmt and fmt ~= '1' then return -2 end
local raw = redis.call('HGET', KEYS[2], 'version')
local version = 1
if raw and string.match(raw, '^%d+$') and #raw <= 15 then version = tonumber(raw) + 1 end
redis.call('HSET', KEYS[2], 'version', version, 'updatedAt', ARGV[2])
if ARGV[9] ~= nil and ARGV[9] ~= '' and not redis.call('HGET', KEYS[2], 'epoch') then
  redis.call('HSET', KEYS[2], 'epoch', ARGV[9])
end
local only = ARGV[8] == '1'
if only then
  -- the writer cannot prove its lock: the layout, mode, count, format and writer hints of the holder stay; a record
  -- that has no layout and mode yet (a first write, or one that holds only a pending mark) gets the writer's, so that
  -- it always decodes
  if not redis.call('HGET', KEYS[2], 'layout') then redis.call('HSET', KEYS[2], 'layout', ARGV[3]) end
  if not redis.call('HGET', KEYS[2], 'mode') then redis.call('HSET', KEYS[2], 'mode', ARGV[4]) end
else
  redis.call('HSET', KEYS[2], 'layout', ARGV[3], 'mode', ARGV[4])
  if ARGV[10] ~= nil and ARGV[10] ~= '' then redis.call('HSET', KEYS[2], 'format', ARGV[10]) end
  if ARGV[11] ~= nil and ARGV[11] ~= '' then redis.call('HSET', KEYS[2], 'normalize', ARGV[11]) end
  if ARGV[12] ~= nil and ARGV[12] ~= '' then redis.call('HSET', KEYS[2], 'maxIdBytes', ARGV[12]) end
  if ARGV[13] ~= nil and ARGV[13] ~= '' then redis.call('HSET', KEYS[2], 'writer', ARGV[13]) end
  -- done updating hints
end
if only then
  -- the count of the holder stays
elseif KEYS[3] then
  redis.call('HSET', KEYS[2], 'members', redis.call('SCARD', KEYS[3]))
elseif ARGV[6] == '1' then
  redis.call('HSET', KEYS[2], 'members', ARGV[5])
else
  redis.call('HDEL', KEYS[2], 'members')
end
if ARGV[7] ~= '' and redis.call('HGET', KEYS[2], 'pending') == ARGV[7] then
  redis.call('HDEL', KEYS[2], 'pending')
end
return version
`

	// SetPendingScript: KEYS lock, meta. ARGV token, id. Sets the pending field in one step with the check of the lock,
	// and returns {1, the value that it replaced (empty when there was none)}: no other writer's mark can fall between
	// the read and the write. A lock that does not hold the token returns {0, ''} and writes nothing. An existing
	// format field other than "1" returns {-2, ''} and writes nothing.
	SetPendingScript = `-- set pending
if ARGV[1] ~= '' and redis.call('GET', KEYS[1]) ~= ARGV[1] then return {0, ''} end
local fmt = redis.call('HGET', KEYS[2], 'format')
if fmt and fmt ~= '1' then return {-2, ''} end
local old = redis.call('HGET', KEYS[2], 'pending')
redis.call('HSET', KEYS[2], 'pending', ARGV[2])
if old then return {1, old} end
return {1, ''}
`

	// ClearPendingScript: KEYS lock, meta. ARGV token, id. Removes the pending field when it holds the id. Returns -1
	// when the lock does not hold the token (nothing is written).
	ClearPendingScript = `-- clear pending
if ARGV[1] ~= '' and redis.call('GET', KEYS[1]) ~= ARGV[1] then return -1 end
if redis.call('HGET', KEYS[2], 'pending') == ARGV[2] then return redis.call('HDEL', KEYS[2], 'pending') end
return 0
`

	// AnnounceScript: KEYS lock, version key. ARGV token, value. Sets the version key when the lock holds the token and
	// returns 1; else returns -1 and writes nothing.
	AnnounceScript = `-- announce
if ARGV[1] ~= '' and redis.call('GET', KEYS[1]) ~= ARGV[1] then return -1 end
redis.call('SET', KEYS[2], ARGV[2])
return 1
`

	// UnlockScript: KEYS lock, last, committed. ARGV token. Removes the lock and the last key when the lock is the
	// run's, and the committed key when it is.
	UnlockScript = `
local removed = 0
if redis.call('GET', KEYS[1]) == ARGV[1] then removed = redis.call('DEL', KEYS[1], KEYS[2]) end
if redis.call('GET', KEYS[3]) == ARGV[1] then removed = removed + redis.call('DEL', KEYS[3]) end
return removed
`

	codeCommitted    = 0
	codeLockLost     = 1
	codeTempGone     = 2
	codeCountOff     = 3
	codeAlready      = 5
	codeCommittedDel = 4
)

// CommitOf reads the code that CommitScript returns.
func CommitOf(code int64) (CommitResult, bool) {
	switch code {
	case codeLockLost:
		return LockLost, false
	case codeTempGone:
		return TempGone, false
	case codeCountOff:
		return CountMismatch, false
	case codeAlready:
		return AlreadyCommitted, false
	case codeCommittedDel:
		return Committed, true
	}

	return Committed, false
}
