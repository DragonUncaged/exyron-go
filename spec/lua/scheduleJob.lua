

local time = redis.call('TIME')
local now_ms = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)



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

if redis.call('HLEN', KEYS[1]) > 0 then return 0 end
if ARGV[3] ~= '' then redis.call('SADD', KEYS[4], ARGV[3]) end
if ARGV[4] ~= '' and tonumber(ARGV[1]) <= now_ms then
  require_type(KEYS[6], 'list')
  require_type(KEYS[7], 'zset')
  local arrival = next_arrival(KEYS[5])
  redis.call('HSET', KEYS[1], unpack(ARGV, 5))
  arrive(KEYS[1], KEYS[6], KEYS[7], job_priority(ARGV[4]), ARGV[2], arrival)
  return 1
end
local member = ordered_member(next_arrival(KEYS[3]), ARGV[2])
redis.call('ZADD', KEYS[2], ARGV[1], member)
redis.call('HSET', KEYS[1], 'run_at', ARGV[1], '_scheduled_member', member, unpack(ARGV, 5))
return 1
