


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


local FIRST_ARRIVAL = '0000000000000000001'


local function replaced_dead_key(prefix, previous)
  if previous[2] == 'dead' and previous[4] then return prefix .. previous[4] .. ':dead' end
end

local key, seq_key, ready_key, priority_key, scheduled_key, queues_key, prefix = unpack(KEYS)
local id = ARGV[1]
local priority = job_priority(ARGV[2])
local arrival = next_arrival(seq_key)
if arrival == FIRST_ARRIVAL then
  for i = 3, #ARGV, 2 do
    if ARGV[i] == 'queue' then
      local registration = redis.pcall('SADD', queues_key, ARGV[i + 1])
      if type(registration) == 'table' and registration.err then
        redis.call('INCRBY', seq_key, -1)
        return registration
      end
    end
  end
end
local previous, dead_key
if redis.call('EXISTS', key) == 1 then
  previous = redis.call('HMGET', key, '_arrival', 'status', '_scheduled_member', 'queue')
  require_type(ready_key, 'list')
  require_type(priority_key, 'zset')
  dead_key = replaced_dead_key(prefix, previous)
  if dead_key then require_type(dead_key, 'zset') end
elseif priority == 0 then
  require_type(ready_key, 'list')
else
  require_type(priority_key, 'zset')
end
redis.call('HSET', key, '_arrival', arrival, unpack(ARGV, 3))
if previous then
  leave_scheduled(key, scheduled_key, previous[3])
  remove_previous_ready(ready_key, priority_key, id, previous)
end
if priority == 0 then
  redis.call('LPUSH', ready_key, id)
else
  add_ordered(priority_key, priority, arrival, id)
end
if dead_key then redis.call('ZREM', dead_key, id) end
return 1
