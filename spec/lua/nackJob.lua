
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

local function remove_previous_ready(ready_key, priority_key, id, previous)
  if previous[1] and previous[2] == 'pending' and not previous[3] then
    local removed = redis.call('ZREM', priority_key, ordered_member(previous[1], id))
    if removed == 0 then redis.call('LREM', ready_key, 0, id) end
  end
end

local function leave_scheduled(hash_key, scheduled_key, member)
  if member then
    redis.call('ZREM', scheduled_key, member)
    redis.call('HDEL', hash_key, '_scheduled_member')
  end
end

local function arrive(hash_key, seq_key, ready_key, priority_key, priority, id, scheduled_key)
  local previous = redis.call('HMGET', hash_key, '_arrival', 'status', '_scheduled_member')
  local arrival = next_arrival(seq_key)
  require_type(ready_key, 'list')
  require_type(priority_key, 'zset')
  if scheduled_key then leave_scheduled(hash_key, scheduled_key, previous[3]) end
  remove_previous_ready(ready_key, priority_key, id, previous)
  if priority == 0 then
    redis.call('LPUSH', ready_key, id)
  else
    add_ordered(priority_key, priority, arrival, id)
  end
  redis.call('HSET', hash_key, '_arrival', arrival)
end



local function replaced_dead_key(prefix, previous)
  if previous[2] == 'dead' and previous[4] then return prefix .. previous[4] .. ':dead' end
end

local function schedule(hash_key, scheduled_key, seq_key, prefix, run_at, id, replacing)
  local previous = redis.call('HMGET', hash_key, '_arrival', 'status', '_scheduled_member', 'queue')
  local dead_key = replacing and replaced_dead_key(prefix, previous)
  if dead_key then require_type(dead_key, 'zset') end
  local member = ordered_member(next_arrival(seq_key), id)
  redis.call('ZADD', scheduled_key, run_at, member)
  if previous[3] then
    redis.call('ZREM', scheduled_key, previous[3])
  elseif previous[4] then
    local queue_prefix = prefix .. previous[4]
    remove_previous_ready(queue_prefix .. ':ready', queue_prefix .. ':priority', id, previous)
  end
  redis.call('HSET', hash_key, '_scheduled_member', member)
  return dead_key
end


local job = redis.call('HMGET', hash_key, 'queue', 'status', 'completion_token', '_arrival', '_scheduled_member')
if not job[1] then return 0 end
local token = ARGV[7]
if token and (token == '' or job[2] ~= 'active' or job[3] ~= token) then return 0 end
if ARGV[6] and ARGV[6] ~= '' then
  local matches = false
  for _, status in ipairs(cjson.decode(ARGV[6])) do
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

if mode == 'dead' then
  require_type(queue_prefix .. ':events:stream', 'stream')
  local ts = redis.call('TIME')[1]
  local event = cjson.encode({event='failed', jobId=job_id, error=error_json, ts=ts})
  redis.call('XADD', queue_prefix .. ':events:stream', 'MAXLEN', '~', 500, '*', 'event', 'failed', 'jobId', job_id, 'error', error_json)
  redis.call('ZADD', dead_key, now_ms, job_id)
  redis.call('HSET', hash_key, 'status', 'dead', 'error', error_json)
  redis.call('ZREM', active_key, job_id)
  redis.call('PUBLISH', queue_prefix .. ':events', event)
  return 1
end

if mode == 'fail' then
  redis.call('HSET', hash_key, 'status', 'failed', 'error', error_json)
  if leaving_dead then redis.call('ZREM', dead_key, job_id) end
  redis.call('ZREM', active_key, job_id)
  return 1
end

local attempt = tonumber(redis.call('HGET', hash_key, 'attempt') or '1') + 1
local priority = job_priority(redis.call('HGET', hash_key, 'priority'))
local ready_key = queue_prefix .. ':ready'
local priority_key = queue_prefix .. ':priority'
local scheduled_key = prefix .. 'scheduled'
local run_at = ''
if delay_ms > 0 then
  require_type(scheduled_key, 'zset')
  require_type(prefix .. 'scheduled-seq', 'string')
  if job[4] and job[2] == 'pending' and not job[5] then
    require_type(ready_key, 'list')
    require_type(priority_key, 'zset')
  end
  run_at = string.format('%.0f', now_ms + delay_ms)
  schedule(hash_key, scheduled_key, prefix .. 'scheduled-seq', prefix, run_at, job_id)
else
  require_type(queue_prefix .. ':seq', 'string')
  require_type(ready_key, 'list')
  require_type(priority_key, 'zset')
  if job[5] then require_type(scheduled_key, 'zset') end
  arrive(hash_key, queue_prefix .. ':seq', ready_key, priority_key, priority, job_id, scheduled_key)
end
redis.call('HSET', hash_key, 'status', 'pending', 'attempt', tostring(attempt), 'run_at', run_at)
if error_json ~= '' then redis.call('HSET', hash_key, 'error', error_json) end
if leaving_dead then redis.call('ZREM', dead_key, job_id) end
redis.call('ZREM', active_key, job_id)
return 1
