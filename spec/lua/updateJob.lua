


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

local job = redis.call('HMGET', KEYS[1], 'status', 'completion_token', 'queue', '_arrival', '_scheduled_member')
if not job[1] or (ARGV[2] ~= '' and (job[1] ~= 'active' or job[2] ~= ARGV[2])) then return 0 end
if ARGV[3] ~= '' and job[3] and job[4] and not job[5] and (job[1] == 'pending' or job[1] == 'scheduled') then
  local queue_prefix = KEYS[2] .. job[3]
  require_type(queue_prefix .. ':ready', 'list')
  require_type(queue_prefix .. ':priority', 'zset')
  if leave_ready(queue_prefix, ARGV[1], job[4]) then
    add_ordered(queue_prefix .. ':priority', job_priority(ARGV[3]), job[4], ARGV[1])
  end
end
redis.call('HSET', KEYS[1], unpack(ARGV, 4))
return 1
