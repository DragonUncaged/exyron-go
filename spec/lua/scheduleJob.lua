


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

if ARGV[3] ~= '' then redis.call('SADD', KEYS[5], ARGV[3]) end
local dead_key = schedule(KEYS[1], KEYS[2], KEYS[3], KEYS[4], ARGV[1], ARGV[2], true)
redis.call('HSET', KEYS[1], 'run_at', ARGV[1], unpack(ARGV, 4))
if dead_key then redis.call('ZREM', dead_key, ARGV[2]) end
return 1
