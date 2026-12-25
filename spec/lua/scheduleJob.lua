

local function next_arrival(seq_key)
  local next = redis.call('INCRBY', seq_key, 1)
  if next < 9007199254740992 then return string.format('%019d', next) end
  local seq = redis.call('GET', seq_key)
  return string.rep('0', 19 - #seq) .. seq
end

local function ordered_member(arrival, id)
  return arrival .. ':' .. id
end

if redis.call('HLEN', KEYS[1]) > 0 then return 0 end
if ARGV[3] ~= '' then redis.call('SADD', KEYS[4], ARGV[3]) end
local member = ordered_member(next_arrival(KEYS[3]), ARGV[2])
redis.call('ZADD', KEYS[2], ARGV[1], member)
redis.call('HSET', KEYS[1], 'run_at', ARGV[1], '_scheduled_member', member, unpack(ARGV, 4))
return 1
