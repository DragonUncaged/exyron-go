
local hash_key = KEYS[1]
local prefix = KEYS[2]
local job_id = ARGV[1]
local mode = ARGV[2]
local error_json = ARGV[3]
local delay_ms = tonumber(ARGV[4])
local now_ms = tonumber(ARGV[5])


local function next_arrival(seq_key)
  local next = redis.call('INCRBY', seq_key, 1)
  if next < 9007199254740992 then return string.format('%019d', next) end
  local seq = redis.call('GET', seq_key)
  return string.rep('0', 19 - #seq) .. seq
end

local function ordered_member(arrival, id)
  return arrival .. ':' .. id
end


local function require_type(key, expected)
  local actual = redis.call('TYPE', key).ok
  if actual ~= 'none' and actual ~= expected then
    error('WRONGTYPE ' .. key .. ' must be a ' .. expected)
  end
end

local function job_priority(value)
  local priority = tonumber(value) or 0
  if priority ~= priority then return 0 end
  return priority
end

local function add_ordered(priority_key, priority, arrival, id)
  redis.call('ZADD', priority_key, string.format('%.17g', -priority), ordered_member(arrival, id))
end

local function leave_ready(queue_prefix, id, arrival)
  return redis.call('ZREM', queue_prefix .. ':priority', ordered_member(arrival, id)) > 0
    or redis.call('LREM', queue_prefix .. ':ready', 0, id) > 0
end

local function arrive(hash_key, ready_key, priority_key, priority, id, arrival)
  if priority == 0 then
    redis.call('LPUSH', ready_key, id)
  else
    add_ordered(priority_key, priority, arrival, id)
  end
  redis.call('HSET', hash_key, '_arrival', arrival)
end

local run_at = mode == 'requeue' and delay_ms > 0 and string.format('%.0f', now_ms + delay_ms) or ''

local function applied_before(job, token)
  if token == '' or job[3] ~= token then return false end
  local stored = redis.call('HMGET', hash_key, 'error', 'run_at')
  if mode == 'requeue' then
    return job[2] == 'pending' and stored[2] == run_at and (error_json == '' or stored[1] == error_json)
  end
  return job[2] == (mode == 'dead' and 'dead' or 'failed') and stored[1] == error_json
end

local job = redis.call('HMGET', hash_key, 'queue', 'status', 'completion_token', '_arrival', '_scheduled_member')
if not job[1] then return 0 end
local token = ARGV[7]
local statuses = ARGV[6]
if not token and (not statuses or statuses == '') then return 0 end
if token and (job[2] ~= 'active' or (job[3] or '') ~= token) then
  return applied_before(job, token) and 2 or 0
end
if statuses and statuses ~= '' then
  local matches = false
  for _, status in ipairs(cjson.decode(statuses)) do
    if status == job[2] then matches = true break end
  end
  if not matches then return 0 end
end

local queue_prefix = prefix .. job[1]
local active_key = queue_prefix .. ':active'
require_type(active_key, 'zset')

local dead_key = queue_prefix .. ':dead'
local leaving_dead = job[2] == 'dead' and mode ~= 'dead'
if leaving_dead or mode == 'dead' then require_type(dead_key, 'zset') end

local ready_key = queue_prefix .. ':ready'
local priority_key = queue_prefix .. ':priority'
local processing_key = queue_prefix .. ':processing'
local scheduled_key = prefix .. 'scheduled'
local waiting = job[4] and not job[5] and (job[2] == 'pending' or job[2] == 'scheduled')
if job[5] then require_type(scheduled_key, 'zset') end
if waiting then
  require_type(ready_key, 'list')
  require_type(priority_key, 'zset')
  require_type(processing_key, 'list')
end

local function leave_state()
  if not token then redis.call('HSET', hash_key, 'completion_token', '') end
  if job[5] then
    redis.call('ZREM', scheduled_key, job[5])
    redis.call('HDEL', hash_key, '_scheduled_member')
  elseif waiting and not leave_ready(queue_prefix, job_id, job[4]) then
    redis.call('LREM', processing_key, 0, job_id)
  end
end

if mode == 'dead' then
  require_type(queue_prefix .. ':events:stream', 'stream')
  local ts = redis.call('TIME')[1]
  local event = cjson.encode({event='failed', jobId=job_id, error=error_json, ts=ts})
  redis.call('XADD', queue_prefix .. ':events:stream', 'MAXLEN', '~', 500, '*', 'event', 'failed', 'jobId', job_id, 'error', error_json)
  leave_state()
  redis.call('ZADD', dead_key, now_ms, job_id)
  redis.call('HSET', hash_key, 'status', 'dead', 'error', error_json)
  redis.call('ZREM', active_key, job_id)
  redis.call('PUBLISH', queue_prefix .. ':events', event)
  return 1
end

if mode == 'fail' then
  leave_state()
  redis.call('HSET', hash_key, 'status', 'failed', 'error', error_json)
  if leaving_dead then redis.call('ZREM', dead_key, job_id) end
  redis.call('ZREM', active_key, job_id)
  return 1
end

local attempt = tonumber(redis.call('HGET', hash_key, 'attempt') or '1') + 1
local priority = job_priority(redis.call('HGET', hash_key, 'priority'))
if delay_ms > 0 then
  local seq_key = prefix .. 'scheduled-seq'
  require_type(scheduled_key, 'zset')
  require_type(seq_key, 'string')
  local member = ordered_member(next_arrival(seq_key), job_id)
  leave_state()
  redis.call('ZADD', scheduled_key, run_at, member)
  redis.call('HSET', hash_key, '_scheduled_member', member)
else
  local seq_key = queue_prefix .. ':seq'
  require_type(seq_key, 'string')
  require_type(ready_key, 'list')
  require_type(priority_key, 'zset')
  local arrival = next_arrival(seq_key)
  leave_state()
  arrive(hash_key, ready_key, priority_key, priority, job_id, arrival)
end
redis.call('HSET', hash_key, 'status', 'pending', 'attempt', tostring(attempt), 'run_at', run_at)
if error_json ~= '' then redis.call('HSET', hash_key, 'error', error_json) end
if leaving_dead then redis.call('ZREM', dead_key, job_id) end
redis.call('ZREM', active_key, job_id)
return 1
