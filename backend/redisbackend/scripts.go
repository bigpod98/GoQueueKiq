package redisbackend

// Every script receives the key prefix as ARGV[1] and builds keys from it.
// KEYS[1] is only a routing hint: the default prefix is a hash tag, so all
// keys share one cluster slot. Times are Unix milliseconds. Script errors
// are "KIQ <code>" replies.

// prelude is prepended to every script.
const prelude = `
local p = ARGV[1]
local luaLimit = 65536
local function jobkey(id) return p .. 'job:' .. id end

local function fail(code) return redis.error_reply('KIQ ' .. code) end

-- Receipts contain immutable RESP snapshots, not references to mutable jobs.
local function operationReplay(key, at)
  local floor = redis.call('GET', p .. 'replay:before')
  if floor and tonumber(at) < tonumber(floor) then return nil, 'operation_expired', false end
  local data = redis.call('GET', p .. 'receipt:' .. key)
  if data then return cjson.decode(data), nil, true end
  return nil, nil, false
end
local function remember(key, at, reply)
  redis.call('SET', p .. 'receipt:' .. key, cjson.encode(reply))
  redis.call('ZADD', p .. 'receipts', at, key)
  return reply
end

local function terminal(state)
  return state == 'completed' or state == 'dead' or state == 'cancelled'
end

-- Every job is indexed in state:<state> and in its queue's index for that
-- state: queue:<name> when pending, qstate:<state>:<name> otherwise.
local function queuekey(state, queue)
  if state == 'pending' then return p .. 'queue:' .. queue end
  return p .. 'qstate:' .. state .. ':' .. queue
end

-- Pending jobs are also indexed by requirement set: ready:<sig>:<queue>
-- holds the jobs whose requires JSON hashes to sig, and heads:<queue> holds
-- one entry per set, "<encoded runAt>:<id>:<sig>" for its oldest job, all
-- scored 0 so they sort lexicographically by (runAt, id). A claim then
-- inspects one entry per distinct requirement set instead of every job.
local function sigOf(requires)
  if not requires or requires == '' then return '-' end
  return redis.sha1hex(requires)
end

-- Exact integer Redis scores are supported through +/- (2^53 - 1).
-- The sign digit sorts negatives first; complementing their magnitude
-- preserves time order without adding an offset that would lose precision.
local function headtime(score)
  local n = tonumber(score)
  if n < 0 then return '0' .. string.format('%016d', 9007199254740991 + n) end
  return '1' .. string.format('%016d', n)
end

local function head(rk, sig)
  local h = redis.call('ZRANGE', rk, 0, 0, 'WITHSCORES')
  if #h == 0 then return nil end
  local suffix = ':' .. h[1] .. ':' .. sig
  return headtime(h[2]) .. suffix, string.format('%016d', tonumber(h[2])) .. suffix
end

-- ready adds a pending job to its requirement set at score, or removes it
-- when score is nil, and keeps the set's entry in heads:<queue> current. It
-- returns that entry if heads:<queue> did not list it yet.
local function ready(id, queue, sig, score)
  local rk = p .. 'ready:' .. sig .. ':' .. queue
  local old, legacy = head(rk, sig)
  -- Layout 2 used signed decimal formatting, which misordered negative
  -- times. Remove that representation while rebuilding or updating a set.
  local hk = p .. 'heads:' .. queue
  if legacy then redis.call('ZREM', hk, legacy) end
  if score then redis.call('ZADD', rk, score, id) else redis.call('ZREM', rk, id) end
  local new = head(rk, sig)
  if old and old ~= new then redis.call('ZREM', hk, old) end
  -- Also repairs a missing head when the ready set was already complete.
  if new and redis.call('ZADD', hk, 0, new) == 1 then return new end
end

-- Index provenance is separate from the mutable job hash. Queue and
-- requirements are immutable for a job; never overwrite an existing snapshot.
local function provenance(id, removing)
  local f = redis.call('HMGET', p .. 'indexmeta:' .. id, 'queue', 'sig')
  if f[1] then return f[1], f[2] end
  local jk = jobkey(id)
  -- A claim can detach a legacy ready entry by its actual head signature.
  if removing and redis.call('HSTRLEN', jk, 'requires') > luaLimit then
    return redis.call('HGET', jk, 'queue'), nil
  end
  local job = redis.call('HMGET', jk, 'queue', 'requires')
  return job[1], sigOf(job[2])
end

local function index(id, state, score)
  local queue, sig = provenance(id)
  redis.call('ZADD', p .. 'state:' .. state, score, id)
  if not queue then return end
  redis.call('HSETNX', p .. 'indexmeta:' .. id, 'queue', queue)
  redis.call('HSETNX', p .. 'indexmeta:' .. id, 'sig', sig)
  redis.call('ZADD', queuekey(state, queue), score, id)
  if state == 'pending' then ready(id, queue, sig, score) end
end

-- unindex returns the head that ready exposed, if any.
local function unindex(id, state)
  local queue, sig = provenance(id, true)
  redis.call('ZREM', p .. 'state:' .. state, id)
  if not queue then return end
  redis.call('ZREM', queuekey(state, queue), id)
  if state == 'pending' and sig then return ready(id, queue, sig, nil) end
end

local function pend(id, runAt)
  local jk = jobkey(id)
  index(id, 'pending', runAt)
  redis.call('HSET', jk, 'state', 'pending', 'runAt', runAt, 'leaseDeadline', '')
end

-- finish moves a job from its state to a terminal one, releasing its key.
local function finish(id, from, state, now)
  local jk = jobkey(id)
  unindex(id, from)
  index(id, state, now)
  redis.call('HSET', jk, 'state', state, 'finishedAt', now, 'leaseDeadline', '')
  local key = redis.call('HGET', jk, 'uniqueKey')
  if key and key ~= '' then
    local uk = p .. 'unique:' .. key
    if redis.call('GET', uk) == id then redis.call('DEL', uk) end
  end
end

-- Damaged hashes are retained for operator inspection but detached from work
-- indexes. Validation must precede transition writes: Lua errors do not roll back.
local function integer(value, minimum)
  if not value or #value > 17 or not string.match(value, '^%-?%d+$') then return false end
  -- Lua can round-trip negative zero, but Redis HINCRBY rejects it.
  if minimum >= 0 and value == '-0' then return false end
  local n = tonumber(value)
  return n and n >= minimum and n <= 9007199254740991 and string.format('%0.f', n) == value
end

-- Redis cjson accepts raw control bytes inside strings. Check every string
-- in the original JSON, including names and nested args, before decoding.
-- Escapes are consumed as units so an escaped backslash cannot hide a raw
-- control byte and an escaped quote cannot change the string boundary.
local function jsonStrings(source)
  local i, quoted = 1, false
  while i <= #source do
    local c = string.sub(source, i, i)
    local byte = string.byte(c)
    if quoted then
      if byte < 32 then return false end
      if c == '\\' then
        local escape = string.sub(source, i + 1, i + 1)
        if escape == 'u' then
          local hex = string.sub(source, i + 2, i + 5)
          if #hex ~= 4 or string.find(hex, '[^0-9a-fA-F]') then return false end
          i = i + 6
        elseif #escape == 1 and string.find('"\\/bfnrt', escape, 1, true) then
          i = i + 2
        else return false end
      else
        if c == '"' then quoted = false end
        i = i + 1
      end
    else
      if byte < 32 and byte ~= 9 and byte ~= 10 and byte ~= 13 then return false end
      if c == '"' then quoted = true end
      i = i + 1
    end
  end
  return not quoted
end

-- cjson discards number spelling and duplicate keys. Stored metadata is
-- flat: inspect every original token, decoding escaped names before schema
-- lookup. Reject duplicates (including case-folded struct field aliases) and
-- unknown fields conservatively. No integer passes through a float round-trip.
local function flatObject(source, types)
  if not jsonStrings(source) then return false end
  local ok, decoded = pcall(cjson.decode, source)
  if not ok then return false end
  if types and decoded == cjson.null then return true end
  local i, seen = 1, {}
  local function space()
    while string.match(string.sub(source, i, i), '%s') do i = i + 1 end
  end
  local function quoted()
    if string.sub(source, i, i) ~= '"' then return nil end
    local start = i
    i = i + 1
    while i <= #source do
      local c = string.sub(source, i, i)
      if string.byte(c) < 32 then return nil end
      i = i + 1
      if c == '\\' then i = i + 1
      elseif c == '"' then return string.sub(source, start, i - 1) end
    end
  end
  space()
  if string.sub(source, i, i) ~= '{' then return false end
  i = i + 1
  space()
  if string.sub(source, i, i) == '}' then return true end
  while i <= #source do
    local token = quoted()
    if not token then return false end
    local key = cjson.decode(token)
    if types then key = string.lower(key) end
    if seen[key] then return false end
    seen[key] = true
    local kind = 'string'
    if types then kind = types[key]; if not kind then return false end end
    space()
    if string.sub(source, i, i) ~= ':' then return false end
    i = i + 1
    space()
    if string.sub(source, i, i) == '"' then token = quoted()
    else
      local start = i
      while i <= #source and not string.find(',}', string.sub(source, i, i), 1, true) do i = i + 1 end
      token = string.match(string.sub(source, start, i - 1), '^%s*(.-)%s*$')
    end
    if not token then return false end
    local valid, value = pcall(cjson.decode, token)
    if not valid then return false end
    if types and value == cjson.null then
      -- Go's struct decoder accepts null as the zero value.
    elseif kind == 'integer' then
      -- Signed exact range is narrower than int64 and avoids cjson precision
      -- rounding; exponent/decimal forms are never accepted by Go's int decoder.
      if not integer(token, -9007199254740991) then return false end
    elseif kind == 'number' then
      if type(value) ~= 'number' or value ~= value or math.abs(value) == math.huge then return false end
      -- Enforce JSON's numeric grammar even if cjson accepts extensions.
      local whole, rest = string.match(token, '^(%-?%d+)(.*)$')
      if not whole or string.match(whole, '^%-?0%d') then return false end
      if string.sub(rest, 1, 1) == '.' then
        rest = string.match(rest, '^%.%d+(.*)$')
        if not rest then return false end
      end
      if rest ~= '' and not string.match(rest, '^[eE][+-]?%d+$') then return false end
    elseif type(value) ~= kind then return false end
    space()
    local delimiter = string.sub(source, i, i)
    if delimiter == '}' then return true end
    if delimiter ~= ',' then return false end
    i = i + 1
    space()
  end
  return false
end

local function quarantined(id)
  return redis.call('HEXISTS', p .. 'quarantine', id) == 1
end

-- A partial restore can leave a head even when the job has disappeared
-- from ready or is no longer first. Use all surviving pending scores to
-- locate it before removing the entries, without scanning other heads.
local function detachReady(id, queue, sig)
  if not queue or not sig then return end
  local rk = p .. 'ready:' .. sig .. ':' .. queue
  local found, seen = false, {}
  for _, key in ipairs({rk, queuekey('pending', queue), p .. 'state:pending'}) do
    local score = redis.call('ZSCORE', key, id)
    if score and not seen[score] then
      seen[score] = true
      local suffix = ':' .. id .. ':' .. sig
      redis.call('ZREM', p .. 'heads:' .. queue, headtime(score) .. suffix,
        string.format('%016d', tonumber(score)) .. suffix)
      found = true
    end
  end
  if found then return ready(id, queue, sig, nil) end
end

-- detach repairs a job found in an index that does not match its hash. It
-- removes the job from the indexes of every state except current, the state
-- in its hash now (false or nil without one). A quarantined job belongs in
-- none. The queue comes from the job's provenance, or from the caller when
-- that is lost too. Like unindex, it returns the head it exposed, if any.
local allStates = {'scheduled', 'pending', 'active', 'retrying', 'deferred', 'completed', 'dead', 'cancelled'}
local function detach(id, current, fallbackQueue, fallbackSig)
  if quarantined(id) then current = nil end
  local queue, sig = provenance(id, true)
  if not queue then queue, sig = fallbackQueue, fallbackSig end
  local exposed
  if current ~= 'pending' then exposed = detachReady(id, queue, sig) end
  for _, state in ipairs(allStates) do
    if state ~= current then
      redis.call('ZREM', p .. 'state:' .. state, id)
      if queue then redis.call('ZREM', queuekey(state, queue), id) end
    end
  end
  -- Provenance locates the entries above; drop it only once they are gone.
  if redis.call('EXISTS', jobkey(id)) == 0 then redis.call('DEL', p .. 'indexmeta:' .. id) end
  return exposed
end

-- erase deletes jobs with their provenance, without which a leftover entry
-- in a queue's index could not be located any more. It therefore clears the
-- indexes of every state, not just the jobs' own, in one command per index.
local function erase(ids)
  if #ids == 0 then return end
  local queues = {}
  for _, id in ipairs(ids) do
    local queue, sig = provenance(id, true)
    if queue then
      queues[queue] = queues[queue] or {}
      table.insert(queues[queue], id)
      detachReady(id, queue, sig)
    end
  end
  local function remove(key, members)
    -- Stay below Lua's limit on unpacked values.
    for i = 1, #members, 1000 do
      redis.call('ZREM', key, unpack(members, i, math.min(i + 999, #members)))
    end
  end
  for _, state in ipairs(allStates) do
    remove(p .. 'state:' .. state, ids)
    for queue, members in pairs(queues) do
      remove(queuekey(state, queue), members)
    end
  end
  for _, id in ipairs(ids) do redis.call('DEL', jobkey(id), p .. 'indexmeta:' .. id) end
end

-- Charge the stored sizes before copying JSON into Lua. A single larger
-- record gets an invocation to itself, so continuations always make progress.
local digestLimit = 4 * 1024 * 1024
local luaLeft, digestLeft = luaLimit, digestLimit
local usedVerdict = false
local function admit(bytes, digestBytes)
  digestBytes = digestBytes or 0
  if (bytes > luaLeft or digestBytes > digestLeft) and
    (luaLeft < luaLimit or digestLeft < digestLimit) then return false end
  luaLeft = luaLeft - bytes
  digestLeft = digestLeft - digestBytes
  return true
end

-- nil suspends before this job. An empty string means the byte budget ran
-- out; a nonempty string requests Go validation of unstamped large args.
local function validJob(id, state)
  local jk = jobkey(id)
  -- Even fully escaped engine messages (1000 runes) and all 16 labels
  -- together fit in 64 KiB. Reject oversized metadata before loading it.
  local bytes, digestBytes = 0, 0
  for _, field in ipairs({'requires', 'progress', 'lastError', 'lastDeferral'}) do
    bytes = bytes + redis.call('HSTRLEN', jk, field)
  end
  if bytes > luaLimit then return false end
  local argsBytes = redis.call('HSTRLEN', jk, 'args')
  -- Stamped args use the native budget even when one job would fit in
  -- Lua. Otherwise a single 40 KiB payload could monopolize an entire tick.
  local stamped = redis.call('HSTRLEN', jk, 'argsSHA1') == 40
  if stamped or bytes + argsBytes > luaLimit then digestBytes = argsBytes else bytes = bytes + argsBytes end
  if not admit(bytes, digestBytes) then return nil, '' end
  -- HSTRLEN returns zero for both an empty field and a missing one.
  -- A stamped payload was never empty, so neither is a legacy omission.
  if stamped and argsBytes == 0 then return false end
  if quarantined(id) then return false end
  local f = redis.call('HMGET', jobkey(id), 'id', 'queue', 'attempt', 'maxAttempts',
    'requires', 'runAt', 'createdAt', 'deferrals', 'maxDeferrals', 'timeoutSeconds',
    'args', 'progress', 'lastError', 'lastDeferral', 'startedAt', 'finishedAt', 'leaseDeadline')
  -- Active jobs have already consumed an attempt. A job being claimed
  -- or promoted must still have room for the next increment.
  if f[1] ~= id or not f[2] or f[2] == '' or not integer(f[3], state == 'active' and 1 or 0) or
    not integer(f[4], 1) then return false end
  if state ~= 'active' and tonumber(f[3]) >= tonumber(f[4]) then return false end
  for _, i in ipairs({8, 9, 10}) do
    if not integer(f[i], 0) then return false end
  end
  for _, i in ipairs({6, 7, 15, 16, 17}) do
    if (i <= 7 or (f[i] and f[i] ~= '')) and not integer(f[i], -9007199254740991) then return false end
  end
  local queue, sig = provenance(id)
  if queue ~= f[2] or sig ~= sigOf(f[5]) then return false end
  if f[5] and f[5] ~= '' and not flatObject(f[5], nil) then return false end
  if digestBytes > 0 then
    -- Redis hashes the bytes natively. Legacy/edited args get a verdict in
    -- Go. A concurrent edit invalidates the continuation before any writes.
    local digest = redis.sha1hex(f[11])
    if not stamped or redis.call('HGET', jk, 'argsSHA1') ~= digest then
      if ARGV[#ARGV-1] ~= digest then
        -- Complete the verified work before requesting a different verdict.
        if usedVerdict then return nil, '' end
        return nil, f[11]
      end
      usedVerdict = true
      if ARGV[#ARGV] ~= '1' then return false end
    end
  elseif f[11] and not jsonStrings(f[11]) then
    return false
  end
  for _, i in ipairs({12, 13, 14}) do
    if f[i] and f[i] ~= '' then
      local types = {message='string'}
      if i == 12 then types.fraction = 'number'; types.updatedatms = 'integer'
      else types.code = 'string'; types.atms = 'integer' end
      if i == 13 then types.attempt = 'integer' end
      if not flatObject(f[i], types) then return false end
    end
  end
  return true
end

local function quarantine(id, state)
  local exposed = unindex(id, state)
  redis.call('HSETNX', p .. 'quarantine', id, 'invalid job fields')
  local key = redis.call('HGET', jobkey(id), 'uniqueKey')
  if key and key ~= '' and redis.call('GET', p .. 'unique:' .. key) == id then
    redis.call('DEL', p .. 'unique:' .. key)
  end
  return exposed
end

-- holder returns the ID of the unfinished job holding a unique key, or nil.
-- A mapping to a missing, finished, or differently keyed job is stale; only
-- out-of-band changes leave one, and writers overwrite it.
local function holder(key)
  local id = redis.call('GET', p .. 'unique:' .. key)
  if not id then return nil end
  local h = redis.call('HMGET', jobkey(id), 'state', 'uniqueKey')
  if h[1] and not terminal(h[1]) and h[2] == key and redis.call('HEXISTS', p .. 'quarantine', id) == 0 then return id end
  return nil
end

-- lease returns state, leaseId, workerId, leaseDeadline, report, and
-- reportState, and an error code unless the lease is live at now: the job
-- is active under it and now is before the deadline.
local function lease(id, leaseId, workerId, now)
  local f = redis.call('HMGET', jobkey(id), 'state', 'leaseId', 'workerId', 'leaseDeadline', 'report', 'reportState')
  if not f[1] then return f, 'not_found' end
  local deadline = tonumber(f[4])
  if f[1] ~= 'active' or f[2] ~= leaseId or (workerId ~= '' and f[3] ~= workerId) or
    not deadline or deadline <= tonumber(now) then
    return f, 'lease_lost'
  end
  if quarantined(id) then return f, 'quarantined' end
  return f, nil
end

-- replay returns the state recorded when the same operation under the same
-- lease and holder moved the job out of active, or nil.
local function replay(f, op, leaseId, workerId)
  if f[1] and f[1] ~= 'active' and f[2] == leaseId and (workerId == '' or f[3] == workerId) and f[5] == op then
    return f[6]
  end
  return nil
end

-- report records the operation that moved a job out of active.
local function report(id, op, state)
  redis.call('HSET', jobkey(id), 'report', op, 'reportState', state)
end

-- The paused hash maps each paused queue to the time it was paused.
-- queuestats returns a queue's pending count, the score of its oldest
-- pending job or false, and pausedAt, its pause time or false.
local function queuestats(queue, pausedAt)
  local qk = p .. 'queue:' .. queue
  local pending, oldest = redis.call('ZCARD', qk), false
  if pending > 0 then oldest = redis.call('ZRANGE', qk, 0, 0, 'WITHSCORES')[2] end
  return {pending, oldest, pausedAt}
end
local function queuesummary(queue)
  return queuestats(queue, redis.call('HGET', p .. 'paused', queue))
end
`

// Both producer enqueues and schedule occurrences insert the same hash
// and indexes after checking their respective operation identities.
const insertJob = `
local function insertJob(id, state, queue, runAt, first)
  redis.call('HSET', jobkey(id), unpack(ARGV, first))
  redis.call('SADD', p .. 'queues', queue)
  index(id, state, runAt)
end
`

// ARGV: prefix, id, uniqueKey, state, queue, runAt, createdAt, field/value pairs...
const enqueueScript = insertJob + `
local id, key, state, queue, runAt = ARGV[2], ARGV[3], ARGV[4], ARGV[5], ARGV[6]
local op, at = 'enqueue:' .. id, ARGV[7]
local cached, err, hit = operationReplay(op, at)
if err then return fail(err) end
if hit then return cached end
if redis.call('EXISTS', jobkey(id)) == 1 then
  return remember(op, at, {0, redis.call('HGETALL', jobkey(id))})
end
if key ~= '' then
  local held = holder(key)
  if held then return remember(op, at, {0, redis.call('HGETALL', jobkey(held))}) end
  redis.call('SET', p .. 'unique:' .. key, id)
end
insertJob(id, state, queue, runAt, 8)
return remember(op, at, {1, redis.call('HGETALL', jobkey(id))})
`

// ARGV: prefix, now, deadline, leaseId, workerId, instance, labels JSON,
// budget, first queue index, exclusive heads cursor or empty, call number
// within this claim, queues..., checked digest, verdict
//
// The claim walks each queue's heads oldest first and takes the first job
// whose requirements the labels satisfy, which is the queue's oldest
// matching job. It inspects at most budget heads; when they run out first
// it returns {0, queue index, last head} and the caller continues from
// there in a new call. A claim returns {1, job} or false.
//
// Repairing a stale or damaged head can expose an older job that sorts before
// the cursor, because the requirement set was represented by the wrong job.
// The claim then moves the cursor back to just before the exposed head. A
// repeat of the call after a lost reply no longer finds the repaired head, so
// a continuation that moved behind the cursor it started from is recorded as
// a receipt. Every other continuation finds the same heads when repeated.
//
// Every call skips paused queues, including the queue a continuation
// resumes, so a lease is only ever issued in the same script that saw its
// queue unpaused.
const claimScript = `
local op, at = 'claim:' .. ARGV[4], ARGV[2]
local cached, err, hit = operationReplay(op, at)
if err then return fail(err) end
if hit then return cached end
local labels = cjson.decode(ARGV[7])
local budget, first, after = tonumber(ARGV[8]), tonumber(ARGV[9]), ARGV[10]
local step = table.concat({'rewind', #op, op, ARGV[11], first, after}, ':')
if after ~= '' then
  cached, err, hit = operationReplay(step, at)
  if hit then return cached end
end
local rewound = false
local function suspend(i, cursor)
  local reply = {0, i, cursor}
  if rewound then return remember(step, at, reply) end
  return reply
end
local function matches(requires)
  if requires == '' then return true end
  for k, v in pairs(cjson.decode(requires)) do
    if labels[k] ~= v then return false end
  end
  return true
end
for i = first, #ARGV - 13 do
  local queue = ARGV[11 + i]
  if redis.call('HEXISTS', p .. 'paused', queue) == 0 then
    local hk = p .. 'heads:' .. queue
    -- done is the last head fully inspected, where a continuation resumes.
    local done = ''
    if i == first then done = after end
    -- rewind makes a newly exposed head the next one inspected if it sorts
    -- before done. Redis compares the members: Lua would use the server's
    -- locale. The new cursor omits the signature, so it sorts just before.
    local function rewind(exposed)
      local rank = exposed and redis.call('ZRANK', hk, exposed)
      if not rank or rank >= redis.call('ZLEXCOUNT', hk, '-', '[' .. done) then return end
      done = string.match(exposed, '^.*:')
      if i == first and rank < redis.call('ZLEXCOUNT', hk, '-', '[' .. after) then rewound = true end
    end
    local function repair(member, id, sig, exposed)
      -- The actual entries may differ from the job's provenance. Remove
      -- the inspected entries too, including those left by layout 2.
      local replacement = ready(id, queue, sig, nil)
      redis.call('ZREM', hk, member)
      redis.call('ZREM', p .. 'queue:' .. queue, id)
      rewind(exposed)
      rewind(replacement)
    end
    while budget > 0 do
      local from = '-'
      if done ~= '' then from = '(' .. done end
      local heads = redis.call('ZRANGEBYLEX', hk, from, '+', 'LIMIT', 0, budget)
      if #heads == 0 then break end
      for _, member in ipairs(heads) do
        budget = budget - 1
        local stamp, id, sig = string.match(member, '^(%-?%d+):([^:]+):([^:]+)$')
        if not stamp or (sig ~= '-' and (#sig ~= 40 or string.find(sig, '[^0-9a-f]'))) then
          redis.call('ZREM', hk, member)
        elseif #stamp == 16 or (#stamp == 17 and string.sub(stamp, 1, 1) == '-') then
          -- Migration and quarantine can leave an old head when they
          -- cannot recover the requirement signature.
          local state = redis.call('HGET', jobkey(id), 'state')
          if state ~= 'pending' or quarantined(id) then
            repair(member, id, sig, detach(id, state, queue, sig))
            break
          end
          redis.call('ZREM', hk, member)
        elseif #stamp ~= 17 or
          (string.sub(stamp, 1, 1) ~= '0' and string.sub(stamp, 1, 1) ~= '1') or
          tonumber(string.sub(stamp, 2)) > 9007199254740991 then
          -- Validate before building keys or changing job state: a Lua
          -- error would retain earlier writes in this script invocation.
          redis.call('ZREM', hk, member)
        else
          local jk = jobkey(id)
          local state = redis.call('HGET', jk, 'state')
          local valid, args, requires, actual
          if state == 'pending' then
            valid, args = validJob(id, state)
            if valid == nil then
              -- The next call resumes here and asks again after a rewind,
              -- which has to be recorded without a copy of the args.
              if args == '' or rewound then return suspend(i, done) end
              return {0, i, done, args, member}
            end
            if valid then
              requires = redis.call('HGET', jk, 'requires')
              valid = redis.call('HGET', jk, 'queue') == queue and sigOf(requires) == sig
              if valid then actual = head(p .. 'ready:' .. sig .. ':' .. queue, sig) end
            end
          end
          if not valid then
            local exposed
            if state == 'pending' then
              exposed = quarantine(id, 'pending')
            else
              -- A stale entry for a job that vanished or left pending.
              exposed = detach(id, state, queue, sig)
            end
            -- The cached batch may skip the new head or visit it ahead of
            -- older heads in other sets. Read again after the last fully
            -- inspected head, also when continuing in another script call.
            repair(member, id, sig, exposed)
            break
          elseif member ~= actual then
            -- An old head can outlive a lease. Keep an existing ready
            -- score, but if the job is missing from the set, restore
            -- it at its validated runAt before reconsidering the order.
            redis.call('ZREM', hk, member)
            if not redis.call('ZSCORE', p .. 'ready:' .. sig .. ':' .. queue, id) then
              rewind(ready(id, queue, sig, redis.call('HGET', jk, 'runAt')))
            elseif redis.call('ZADD', hk, 0, actual) == 1 then
              rewind(actual)
            end
            break
          elseif matches(requires or '') then
            unindex(id, 'pending')
            index(id, 'active', ARGV[3])
            redis.call('HINCRBY', jk, 'attempt', 1)
            redis.call('HSET', jk, 'state', 'active', 'startedAt', ARGV[2], 'leaseDeadline', ARGV[3], 'renewedAt', '',
              'leaseId', ARGV[4], 'workerId', ARGV[5], 'instance', ARGV[6], 'workerDescription', redis.call('HGET', p .. 'workers', ARGV[5] .. '/' .. ARGV[6]) or '', 'progress', '', 'report', '', 'reportState', '')
            return remember(op, at, {1, redis.call('HGETALL', jk)})
          end
        end
        done = member
      end
    end
    if budget <= 0 then return suspend(i, done) end
  end
end
return remember(op, at, false)
`

// ARGV: prefix, queue, pause time. Keeps an existing pause time, so
// repeating a pause changes nothing; makes the queue known.
const pauseScript = `
redis.call('HSETNX', p .. 'paused', ARGV[2], ARGV[3])
redis.call('SADD', p .. 'queues', ARGV[2])
return queuesummary(ARGV[2])
`

// ARGV: prefix, queue.
const resumeScript = `
redis.call('HDEL', p .. 'paused', ARGV[2])
return queuesummary(ARGV[2])
`

// ARGV: prefix, queue.
const queueScript = `
return queuesummary(ARGV[2])
`

// ARGV: prefix. Returns each known queue's name followed by its queuestats.
// Work is constant per known name; reading the pauses together saves a
// command for each. No job is read.
const queuesScript = `
local paused, entries = {}, redis.call('HGETALL', p .. 'paused')
for i = 1, #entries, 2 do paused[entries[i]] = entries[i + 1] end
local result = {}
for _, queue in ipairs(redis.call('SMEMBERS', p .. 'queues')) do
  result[#result + 1] = queue
  result[#result + 1] = queuestats(queue, paused[queue] or false)
end
return result
`

// ARGV: prefix, states... Returns the size of each state's index, then the
// lifetime counters as strings, or false when never incremented, then the
// number of quarantined records.
const statsScript = `
local result = {}
for i = 2, #ARGV do result[#result + 1] = redis.call('ZCARD', p .. 'state:' .. ARGV[i]) end
for _, name in ipairs({'processed', 'failed', 'deferred'}) do
  result[#result + 1] = redis.call('GET', p .. 'stat:' .. name)
end
result[#result + 1] = redis.call('HLEN', p .. 'quarantine')
return result
`

// ARGV: prefix, state, queue or empty, first and last offset, limit, byte
// budget or 0, bytes charged per job. The last offset is one entry past the
// limit, which tells whether more follow.
//
// Selects a page without loading any job: it reads at most limit + 1 index
// entries and the stored sizes of their fields, and stops before the first
// job that would exceed the budget. Entries whose job is missing or in
// another state or queue are consumed without charge. Returns the number of entries
// consumed, whether more follow them, and the IDs to load. Offsets stay
// strings because Lua numbers cannot hold every 64-bit offset.
const listScript = `
local state, queue = ARGV[2], ARGV[3]
local limit, budget, overhead = tonumber(ARGV[6]), tonumber(ARGV[7]), tonumber(ARGV[8])
local key = p .. 'state:' .. state
if queue ~= '' then key = queuekey(state, queue) end
local ids = redis.call('ZRANGE', key, ARGV[4], ARGV[5])
local sized = {'args', 'requires', 'progress', 'lastError', 'lastDeferral', 'workerDescription'}
local result, consumed, used = {0, 0}, 0, 0
for i = 1, math.min(#ids, limit) do
  local jk = jobkey(ids[i])
  if redis.call('HGET', jk, 'state') == state and
    (queue == '' or redis.call('HGET', jk, 'queue') == queue) then
    local bytes = overhead
    for _, field in ipairs(sized) do bytes = bytes + redis.call('HSTRLEN', jk, field) end
    if budget > 0 and #result > 2 and used + bytes > budget then break end
    used = used + bytes
    result[#result + 1] = ids[i]
  end
  consumed = i
end
result[1] = consumed
if #ids > consumed then result[2] = 1 end
return result
`

// ARGV: prefix, id, leaseId, workerId, now, deadline, progress JSON or ”.
const heartbeatScript = `
local id = ARGV[2]
local f, err = lease(id, ARGV[3], ARGV[4], ARGV[5])
if err then return fail(err) end
local jk = jobkey(id)
local h = redis.call('HMGET', jk, 'startedAt', 'renewedAt', 'cancelRequested')
local now = tonumber(ARGV[5])
-- A missing renewedAt is also the first renewal of a pre-upgrade lease.
if now < tonumber(h[1]) or (h[2] and h[2] ~= '' and now <= tonumber(h[2])) then
  return {f[4], h[3], 1}
end
redis.call('HSET', jk, 'leaseDeadline', ARGV[6], 'renewedAt', ARGV[5])
index(id, 'active', ARGV[6])
if ARGV[7] ~= '' then redis.call('HSET', jk, 'progress', ARGV[7]) end
local holder = redis.call('HMGET', jk, 'workerId', 'instance')
local key = holder[1] .. '/' .. (holder[2] or '')
local seen = redis.call('ZSCORE', p .. 'workers:seen', key)
if not seen then
  local description = redis.call('HGET', jk, 'workerDescription')
  if description and description ~= '' then
    redis.call('HSET', p .. 'workers', key, description)
    redis.call('ZADD', p .. 'workers:seen', ARGV[5], key)
  end
elseif tonumber(ARGV[5]) > tonumber(seen) then
  redis.call('ZADD', p .. 'workers:seen', ARGV[5], key)
end
return {ARGV[6], h[3], 0}
`

// ARGV: prefix, id, leaseId, workerId, now.
const completeScript = `
local id = ARGV[2]
local f, err = lease(id, ARGV[3], ARGV[4], ARGV[5])
if replay(f, 'complete', ARGV[3], ARGV[4]) then return 1 end
if err then return fail(err) end
if redis.call('HGET', jobkey(id), 'cancelRequested') == '1' then return fail('cancellation_requested') end
finish(id, 'active', 'completed', ARGV[5])
report(id, 'complete', 'completed')
redis.call('INCR', p .. 'stat:processed')
return 1
`

// ARGV: prefix, id, leaseId, workerId, now, error JSON, retryAt or ”.
const failScript = `
local id = ARGV[2]
local f, err = lease(id, ARGV[3], ARGV[4], ARGV[5])
local replayed = replay(f, 'fail', ARGV[3], ARGV[4])
if replayed then return replayed end
if err then return fail(err) end
local jk = jobkey(id)
local g = redis.call('HMGET', jk, 'cancelRequested', 'attempt', 'maxAttempts')
if not integer(g[2], 1) or not integer(g[3], 1) then return fail('invalid_attempt_budget') end
redis.call('HSET', jk, 'lastError', ARGV[6])
redis.call('INCR', p .. 'stat:processed')
redis.call('INCR', p .. 'stat:failed')
local state = 'dead'
if g[1] == '1' then
  state = 'cancelled'
  finish(id, 'active', state, ARGV[5])
elseif ARGV[7] ~= '' and tonumber(g[2]) < tonumber(g[3]) then
  state = 'retrying'
  unindex(id, 'active')
  index(id, 'retrying', ARGV[7])
  redis.call('HSET', jk, 'state', state, 'runAt', ARGV[7], 'leaseDeadline', '')
else
  finish(id, 'active', state, ARGV[5])
end
report(id, 'fail', state)
return state
`

// ARGV: prefix, id, leaseId, workerId, now, deferral JSON, error JSON,
// runAt.
const deferScript = `
local id = ARGV[2]
local f, err = lease(id, ARGV[3], ARGV[4], ARGV[5])
local replayed = replay(f, 'defer', ARGV[3], ARGV[4])
if replayed then return replayed end
if err then return fail(err) end
local jk = jobkey(id)
-- HINCRBY errors do not roll back earlier writes. Check both counters
-- and the limit before touching the job, including room for the increment.
local g = redis.call('HMGET', jk, 'cancelRequested', 'attempt', 'deferrals', 'maxDeferrals')
if not integer(g[2], 1) or not integer(g[3], 0) or not integer(g[4], 0) or
  tonumber(g[3]) == 9007199254740991 then return fail('invalid_attempt_budget') end
local deferrals = redis.call('HINCRBY', jk, 'deferrals', 1)
redis.call('HSET', jk, 'lastDeferral', ARGV[6])
redis.call('INCR', p .. 'stat:deferred')
local state = 'deferred'
if g[1] == '1' or deferrals > tonumber(g[4]) then
  -- Both outcomes consume the attempt.
  state = 'dead'
  if g[1] == '1' then
    state = 'cancelled'
  else
    redis.call('HSET', jk, 'lastError', ARGV[7])
  end
  redis.call('INCR', p .. 'stat:processed')
  redis.call('INCR', p .. 'stat:failed')
  finish(id, 'active', state, ARGV[5])
else
  unindex(id, 'active')
  redis.call('HINCRBY', jk, 'attempt', -1)
  index(id, 'deferred', ARGV[8])
  redis.call('HSET', jk, 'state', state, 'runAt', ARGV[8], 'leaseDeadline', '')
end
report(id, 'defer', state)
return state
`

// ARGV: prefix, id, now.
const cancelScript = `
local id = ARGV[2]
if quarantined(id) then return fail('quarantined') end
local jk = jobkey(id)
local state = redis.call('HGET', jk, 'state')
if not state then return fail('not_found') end
if state == 'active' then
  redis.call('HSET', jk, 'cancelRequested', '1')
elseif not terminal(state) then
  redis.call('HSET', jk, 'cancelRequested', '1')
  finish(id, state, 'cancelled', ARGV[3])
end
return redis.call('HGETALL', jk)
`

// ARGV: prefix, id, now.
const retryScript = `
local id = ARGV[2]
if quarantined(id) then return fail('quarantined') end
local jk = jobkey(id)
local state = redis.call('HGET', jk, 'state')
if not state then return fail('not_found') end
if state ~= 'dead' and state ~= 'cancelled' then return fail('not_retryable') end
local key = redis.call('HGET', jk, 'uniqueKey')
if key and key ~= '' then
  local held = holder(key)
  if held and held ~= id then return fail('unique_conflict') end
  redis.call('SET', p .. 'unique:' .. key, id)
end
unindex(id, state)
redis.call('HSET', jk, 'attempt', 0, 'deferrals', 0, 'cancelRequested', '0', 'finishedAt', '', 'progress', '',
  'report', '', 'reportState', '')
pend(id, ARGV[3])
return redis.call('HGETALL', jk)
`

// ARGV: prefix, unique key.
const lookupScript = `
local id = holder(ARGV[2])
if not id then return fail('not_found') end
return redis.call('HGETALL', jobkey(id))
`

// ARGV: prefix, id.
const deleteScript = `
local id = ARGV[2]
local state = redis.call('HGET', jobkey(id), 'state')
if not state then return fail('not_found') end
if not terminal(state) then return fail('not_terminal') end
erase({id})
redis.call('HDEL', p .. 'quarantine', id)
return 1
`

// ARGV: prefix, now, completedBefore, deadBefore, limit, workersBefore,
// replayBefore, allow another preflight, checked job ID, args digest, verdict.
// Preflight is read-only until the tick is ready to commit.
const tickScript = `
local now, limit = ARGV[2], tonumber(ARGV[5])
local states = {'scheduled', 'retrying', 'deferred', 'active'}
local first = tonumber(redis.call('GET', p .. 'tick:next') or '1')
-- A repeatedly changing legacy job should get another turn after the next
-- due job, even with Limit=1. Look up its current rank in this snapshot.
local cursorsKey = p .. 'tick:after'
local cursors = redis.call('HMGET', cursorsKey, unpack(states))
local consumed, deferredGroup = {}, nil
local function candidates(key, cursor, count)
  if cursor then
    local rank = redis.call('ZRANK', key, cursor)
    if rank then
      local due = redis.call('ZCOUNT', key, '-inf', now)
      if rank + 1 < due then
        return redis.call('ZRANGE', key, rank + 1, math.min(rank + count, due - 1))
      end
    end
  end
  return redis.call('ZRANGEBYSCORE', key, '-inf', now, 'LIMIT', 0, count)
end
local actions, budgetExhausted = {}, false
local promoted, expired = 0, 0
for offset = 0, #states-1 do
  local pos = (first + offset - 1) % #states + 1
  local state = states[pos]
  local sk = p .. 'state:' .. state
  local remaining = limit - promoted
  if state == 'active' then remaining = limit end
  local cursor = cursors[pos]
  local ids = candidates(sk, cursor, math.min(remaining, 1000))
  local actionsBefore = #actions
  for _, id in ipairs(ids) do
    local g = redis.call('HMGET', jobkey(id), 'state', 'cancelRequested', 'attempt', 'maxAttempts', 'runAt')
    local valid = false
    if g[1] == state then
      local payload
      valid, payload = validJob(id, state)
      if valid == nil then
        if payload == '' then
          budgetExhausted = true
          break
        end
        if ARGV[8] == '1' then return {id, payload} end
        if id == ARGV[9] then deferredGroup = pos end
        -- On the final pass, leave unstable bytes untouched and commit the
        -- other verified transitions, cleanup and replay cutoff together.
      elseif valid then
        if state == 'active' then expired = expired + 1 else promoted = promoted + 1 end
      end
    end
    if valid ~= nil then actions[#actions+1] = {id, state, g, valid} end
  end
  -- Keep the resume point if another group spent the validation budget
  -- and none of these candidates could actually be handled on this pass.
  if cursor and remaining > 0 and (#ids == 0 or #actions > actionsBefore) then
    consumed[#consumed+1] = state
  end
  if budgetExhausted then break end
end
if #consumed > 0 then redis.call('HDEL', cursorsKey, unpack(consumed)) end
if deferredGroup then
  redis.call('HSET', cursorsKey, states[deferredGroup], ARGV[9])
end
-- Advance from the group that started this tick. Choosing the last group
-- visited could skip a group whenever a later stage exhausts another budget.
if budgetExhausted or deferredGroup or promoted == limit then
  redis.call('SET', p .. 'tick:next', first % #states + 1)
end
for _, action in ipairs(actions) do
  local id, state, g, valid = unpack(action)
  local jk = jobkey(id)
  if g[1] ~= state then
    -- An earlier action of this tick may have moved the job since. Read its
    -- state again, so that its new indexes stay.
    detach(id, redis.call('HGET', jk, 'state'))
  elseif not valid then
    quarantine(id, state)
  elseif state ~= 'active' then
    unindex(id, state)
    pend(id, g[5])
  else
    redis.call('HSET', jk, 'lastError', '{"code":"lease_expired","attempt":' .. g[3] .. ',"atMs":' .. now .. '}')
    redis.call('INCR', p .. 'stat:processed')
    redis.call('INCR', p .. 'stat:failed')
    if g[2] == '1' then
      finish(id, 'active', 'cancelled', now)
    elseif tonumber(g[3]) >= tonumber(g[4]) then
      finish(id, 'active', 'dead', now)
    else
      unindex(id, 'active')
      pend(id, now)
    end
  end
end
local floor = redis.call('GET', p .. 'replay:before')
if ARGV[7] ~= '' and (not floor or tonumber(ARGV[7]) > tonumber(floor)) then
  floor = ARGV[7]
  redis.call('SET', p .. 'replay:before', floor)
end
if floor then
  for _, key in ipairs(redis.call('ZRANGEBYSCORE', p .. 'receipts', '-inf', '(' .. floor, 'LIMIT', 0, limit)) do
    redis.call('DEL', p .. 'receipt:' .. key)
    redis.call('ZREM', p .. 'receipts', key)
  end
end
local pruned = 0
for _, step in ipairs({{'completed', ARGV[3]}, {'cancelled', ARGV[3]}, {'dead', ARGV[4]}}) do
  if pruned < limit then
    local sk, done = p .. 'state:' .. step[1], {}
    for _, id in ipairs(redis.call('ZRANGEBYSCORE', sk, '-inf', '(' .. step[2], 'LIMIT', 0, limit - pruned)) do
      local current = redis.call('HGET', jobkey(id), 'state')
      if current == step[1] and not quarantined(id) then
        done[#done+1] = id
      else
        detach(id, current)
      end
    end
    erase(done)
    pruned = pruned + #done
  end
end
local workersPruned = 0
if ARGV[6] ~= '' then
  for _, key in ipairs(redis.call('ZRANGEBYSCORE', p .. 'workers:seen', '-inf', '(' .. ARGV[6], 'LIMIT', 0, limit)) do
    redis.call('HDEL', p .. 'workers', key)
    redis.call('ZREM', p .. 'workers:seen', key)
    workersPruned = workersPruned + 1
  end
end
return {promoted, expired, pruned, workersPruned}
`

// ARGV: prefix, worker key, description JSON, lastSeen.
const recordWorkerScript = `
local seen = redis.call('ZSCORE', p .. 'workers:seen', ARGV[2])
if seen and tonumber(seen) > tonumber(ARGV[4]) then return 0 end
redis.call('HSET', p .. 'workers', ARGV[2], ARGV[3])
redis.call('ZADD', p .. 'workers:seen', ARGV[4], ARGV[2])
return 1
`

// ARGV: prefix, engine-supplied stale cutoff (exclusive).
// Filtering and listing share one snapshot with worker refreshes; Tick prunes.
const workersScript = `
local counts = {}
for _, id in ipairs(redis.call('ZRANGE', p .. 'state:active', 0, -1)) do
  local holder = redis.call('HMGET', jobkey(id), 'workerId', 'instance')
  if holder[1] then
    local key = holder[1] .. '/' .. (holder[2] or '')
    counts[key] = (counts[key] or 0) + 1
  end
end
local result = {}
local entries = redis.call('HGETALL', p .. 'workers')
for i = 1, #entries, 2 do
  local key = entries[i]
  local seen = redis.call('ZSCORE', p .. 'workers:seen', key)
  if seen and tonumber(seen) >= tonumber(ARGV[2]) then
    result[#result + 1] = entries[i+1]
    result[#result + 1] = seen
    result[#result + 1] = counts[key] or 0
  end
end
return result
`

// ARGV: prefix, state, queue, candidate IDs from a ZSCAN page. Verify
// membership inside the script in case it changed after the page was read.
const provenanceScript = `
local state, queue = ARGV[2], ARGV[3]
local qk = queuekey(state, queue)
for i = 4, #ARGV do
  local id, jk = ARGV[i], jobkey(ARGV[i])
  local bytes = redis.call('HSTRLEN', jk, 'requires')
  if not admit(bytes) then return i - 4 end
  local score = redis.call('ZSCORE', qk, id)
  local current = redis.call('HGET', jk, 'state')
  if score and current ~= state then
    -- Older layouts may have neither a requirement head nor provenance.
    -- Use the scanned queue while we still know it. A head with an
    -- unknown signature can supply it later during claim.
    detach(id, current, queue, '-')
    redis.call('ZREM', qk, id)
  elseif score then
    redis.call('HSETNX', p .. 'indexmeta:' .. id, 'queue', queue)
    if bytes > luaLimit then
      quarantine(id, state)
    else
      redis.call('HSETNX', p .. 'indexmeta:' .. id, 'sig', sigOf(redis.call('HGET', jk, 'requires')))
      -- An older quarantine could already have removed the global entry
      -- while leaving this queue entry behind. Finish that cleanup on upgrade.
      if quarantined(id) then unindex(id, state) end
    end
  end
end
return #ARGV - 3
`

// ARGV: prefix, state, queue (empty), candidate IDs. A concurrently updated
// job must retain its current state score, even when it stayed in that state.
const reindexScript = `
local state = ARGV[2]
local sk = p .. 'state:' .. state
for i = 4, #ARGV do
  local id, jk = ARGV[i], jobkey(ARGV[i])
  local bytes = redis.call('HSTRLEN', jk, 'requires')
  if not admit(bytes) then return i - 4 end
  local score = redis.call('ZSCORE', sk, id)
  if score then
    local current = redis.call('HGET', jk, 'state')
    if current ~= state or quarantined(id) then
      -- A stale global entry can be the only membership left.
      detach(id, current)
    elseif bytes > luaLimit then quarantine(id, state)
    else index(id, state, score) end
  end
end
return #ARGV - 3
`

// ARGV: prefix, name
const scheduleScript = `
local data = redis.call('HGET', p .. 'schedules', ARGV[2])
if not data then return fail('not_found') end
return {data, redis.call('HGET', p .. 'schedule:templates', ARGV[2])}
`

// ARGV: prefix, name, expected version, replacement JSON (empty to remove),
// next run, template, check job ID, busy replacement JSON, busy next run,
// creation key and time, optional job ID, state, queue, runAt, createdAt, field/value pairs...
// Only the small metadata record passes through cjson. Job arguments stay opaque.
const changeScheduleScript = insertJob + `
local name, expected, data, due = ARGV[2], ARGV[3], ARGV[4], ARGV[5]
local records, templates, times = p .. 'schedules', p .. 'schedule:templates', p .. 'schedule:due'
local create, at = ARGV[10], ARGV[11]
if create ~= '' then
  local cached, err, hit = operationReplay(create, at)
  if err then return fail(err) end
  if hit then return cached end
end
local old = redis.call('HGET', records, name)
if (old and cjson.decode(old).version ~= expected) or (not old and expected ~= '') then
  return fail('schedule_changed')
end
if data == '' then
  redis.call('HDEL', records, name)
  redis.call('HDEL', templates, name)
  redis.call('ZREM', times, name)
  return 1
end
local apply = 1
if ARGV[7] ~= '' then
  local state = redis.call('HGET', jobkey(ARGV[7]), 'state')
  if state and not terminal(state) and not quarantined(ARGV[7]) then
    if ARGV[8] == '' then return fail('schedule_busy') end
    data, due, apply = ARGV[8], ARGV[9], 0
  end
end
if apply == 1 and ARGV[12] then
  local id = ARGV[12]
  local _, err, hit = operationReplay('enqueue:' .. id, ARGV[16])
  if err then return fail(err) end
  if hit or redis.call('EXISTS', jobkey(id)) == 1 then return fail('schedule_changed') end
  insertJob(id, ARGV[13], ARGV[14], ARGV[15], 17)
end
redis.call('HSET', records, name, data)
redis.call('HSET', templates, name, ARGV[6])
if due == '' then redis.call('ZREM', times, name)
else redis.call('ZADD', times, due, name) end
if create ~= '' then return remember(create, at, apply) end
return apply
`
