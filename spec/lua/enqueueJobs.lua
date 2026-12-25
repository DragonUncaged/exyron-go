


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

local hash_prefix, seq_key, ready_key, priority_key, scheduled_key, queues_key, prefix = unpack(KEYS)
local field_count = tonumber(ARGV[1])
local stride = field_count + 2
local count = (#ARGV - field_count - 1) / stride
local fields = {'_arrival', ''}
for j = 1, field_count do fields[2 * j + 1] = ARGV[j + 1] end
require_type(ready_key, 'list')
require_type(priority_key, 'zset')
if redis.call('INCRBY', seq_key, count) == count then
  for j = 1, field_count do
    if ARGV[j + 1] == 'queue' then
      local registration = redis.pcall('SADD', queues_key, ARGV[field_count + j + 3])
      if type(registration) == 'table' and registration.err then
        redis.call('INCRBY', seq_key, -count)
        return registration
      end
    end
  end
end
local last = redis.call('GET', seq_key)
local high = tonumber(string.sub(last, 1, -10)) or 0
local low = tonumber(string.sub(last, -9)) - count
local ready = {}
local ordered = {}

local function flush()
  if #ready > 0 then redis.call('LPUSH', ready_key, unpack(ready)) end
  if #ordered > 0 then redis.call('ZADD', priority_key, unpack(ordered)) end
  ready, ordered = {}, {}
end

local failures = {}
for i = field_count + 2, #ARGV, stride do
  local id = ARGV[i]
  local key = hash_prefix .. id
  local priority = job_priority(ARGV[i + 1])
  local kind = redis.call('TYPE', key).ok
  local arrival
  low = low + 1
  if low < 0 then
    arrival = string.format('%010d%09d', high - 1, low + 1000000000)
  else
    arrival = string.format('%010d%09d', high, low)
  end

  local previous, dead_key, wrong
  if kind == 'hash' then
    flush()
    previous = redis.call('HMGET', key, '_arrival', 'status', '_scheduled_member', 'queue')
    dead_key = replaced_dead_key(prefix, previous)
    local dead_kind = dead_key and redis.call('TYPE', dead_key).ok
    if dead_kind and dead_kind ~= 'zset' and dead_kind ~= 'none' then wrong = dead_key .. ' must be a zset' end
  elseif kind ~= 'none' then
    wrong = key .. ' must be a hash'
  end

  if wrong then
    table.insert(failures, id)
    table.insert(failures, 'WRONGTYPE ' .. wrong)
  else
    fields[2] = arrival
    for j = 1, field_count do fields[2 * j + 2] = ARGV[i + j + 1] end
    redis.call('HSET', key, unpack(fields))
    if previous then
      leave_scheduled(key, scheduled_key, previous[3])
      remove_previous_ready(ready_key, priority_key, id, previous)
      if dead_key then redis.call('ZREM', dead_key, id) end
    end
    if priority == 0 then
      table.insert(ready, id)
    else
      table.insert(ordered, string.format('%.17g', -priority))
      table.insert(ordered, ordered_member(arrival, id))
    end
  end
end
flush()
return failures
