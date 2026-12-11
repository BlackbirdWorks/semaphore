package segmentadmin

// The scripts of the lock and of the conditional swap. Each runs on the node of one slot, with every key it touches
// declared in KEYS, so they work on a cluster. The batch of a stage and the swap are the only scripts; none of them
// walks a set.
const (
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
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
redis.call('PEXPIRE', KEYS[1], ARGV[2])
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

	// StageScript: KEYS lock, tmp. ARGV token, ttl in ms, first ("1" for the first batch), members. Returns -1 when the
	// lock is not the run's, -2 when a batch after the first finds no temporary key, else the members that were new.
	StageScript = `
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return -1 end
if ARGV[3] ~= '1' and redis.call('EXISTS', KEYS[2]) == 0 then return -2 end
local added = 0
local first = 4
while first <= #ARGV do
  local last = math.min(first + 999, #ARGV)
  added = added + redis.call('SADD', KEYS[2], unpack(ARGV, first, last))
  first = last + 1
end
redis.call('PEXPIRE', KEYS[2], ARGV[2])
redis.call('PEXPIRE', KEYS[1], ARGV[2])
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
  if not pcall(redis.call, 'UNLINK', KEYS[3]) then
    redis.call('DEL', KEYS[3])
    code = 4
  end
  record()
  return code
end
if redis.call('EXISTS', KEYS[2]) == 0 then return 2 end
if redis.call('SCARD', KEYS[2]) < want then return 3 end
if redis.call('EXISTS', KEYS[3]) == 1 then
  redis.call('RENAME', KEYS[3], KEYS[4])
  redis.call('PEXPIRE', KEYS[4], ARGV[3])
end
redis.call('RENAME', KEYS[2], KEYS[3])
redis.call('PERSIST', KEYS[3])
record()
return 0
`

	// EditScript: KEYS lock, key. ARGV "add" or "rem", members. Returns -1 when an import holds the lock.
	EditScript = `
if redis.call('EXISTS', KEYS[1]) == 1 then return -1 end
local changed = 0
local first = 2
while first <= #ARGV do
  local last = math.min(first + 999, #ARGV)
  if ARGV[1] == 'add' then
    changed = changed + redis.call('SADD', KEYS[2], unpack(ARGV, first, last))
  else
    changed = changed + redis.call('SREM', KEYS[2], unpack(ARGV, first, last))
  end
  first = last + 1
end
return changed
`

	// ApplyScript: KEYS lock, key. ARGV token, ttl in ms, "add" or "rem", members. Returns -1 when the lock does not
	// hold the token, else the members that changed. It refreshes the lock.
	ApplyScript = `-- apply
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return -1 end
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
redis.call('PEXPIRE', KEYS[1], ARGV[2])
return changed
`

	// MetaScript: KEYS meta, and optionally set (a set in the slot of the metadata). ARGV updatedAt, layout, mode,
	// members, known ("1" when members is the count; else the field is removed), clear (a pending id, or empty),
	// versionOnly ("1" when the writer lost the lock: only the version and the time are set; the layout, the mode and
	// the count are left as the new holder wrote them, except that a layout and a mode that are missing are set, so
	// the record always decodes). Grows
	// the version by one, sets the fields, removes the pending field when it holds the clear id, and returns the
	// version. A version field that is not a plain non-negative integer of at most 15 digits (a damaged record; a
	// longer number is not exact in a Lua double) counts as zero and is overwritten, so one write leaves a valid record.
	// A key of another type than a hash is an error of the server, and nothing is written.
	// With a set key the members are counted (SCARD) in the same step and the given count is not used.
	MetaScript = `-- meta
local raw = redis.call('HGET', KEYS[1], 'version')
local version = 1
if raw and string.match(raw, '^%d+$') and #raw <= 15 then version = tonumber(raw) + 1 end
redis.call('HSET', KEYS[1], 'version', version, 'updatedAt', ARGV[1])
local only = ARGV[7] == '1'
if only then
  -- the writer lost its lock: the layout, mode and count of the holder stay; a record that has no layout and mode
  -- yet (a first write, or one that holds only a pending mark) gets the writer's, so that it always decodes
  redis.call('HSETNX', KEYS[1], 'layout', ARGV[2])
  redis.call('HSETNX', KEYS[1], 'mode', ARGV[3])
else
  redis.call('HSET', KEYS[1], 'layout', ARGV[2], 'mode', ARGV[3])
end
if only then
  -- the count of the holder stays
elseif KEYS[2] then
  redis.call('HSET', KEYS[1], 'members', redis.call('SCARD', KEYS[2]))
elseif ARGV[5] == '1' then
  redis.call('HSET', KEYS[1], 'members', ARGV[4])
else
  redis.call('HDEL', KEYS[1], 'members')
end
if ARGV[6] ~= '' and redis.call('HGET', KEYS[1], 'pending') == ARGV[6] then
  redis.call('HDEL', KEYS[1], 'pending')
end
return version
`

	// SetPendingScript: KEYS meta. ARGV id. Sets the pending field and returns the value that it replaced (empty when
	// there was none), in one step: no other writer's mark can fall between the read and the write.
	SetPendingScript = `-- set pending
local old = redis.call('HGET', KEYS[1], 'pending')
redis.call('HSET', KEYS[1], 'pending', ARGV[1])
if old then return old end
return ''
`

	// ClearPendingScript: KEYS meta. ARGV id. Removes the pending field when it holds the id.
	ClearPendingScript = `-- clear pending
if redis.call('HGET', KEYS[1], 'pending') == ARGV[1] then return redis.call('HDEL', KEYS[1], 'pending') end
return 0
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
