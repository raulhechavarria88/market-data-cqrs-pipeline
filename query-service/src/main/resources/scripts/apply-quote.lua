-- Applies one validated quote event to the read model, atomically.
--
-- KEYS[1] projection offsets  hash  partition -> last applied offset
-- KEYS[2] latest quotes       hash  symbol    -> quote JSON
-- KEYS[3] latest event times  hash  symbol    -> event time (epoch millis)
-- KEYS[4] candles for symbol  hash  minute    -> "open|high|low|close|volume"
--
-- ARGV[1] partition   ARGV[2] offset       ARGV[3] symbol      ARGV[4] quote JSON
-- ARGV[5] event ms    ARGV[6] minute start ARGV[7] mid price   ARGV[8] volume
-- ARGV[9] candle retention in minutes      ARGV[10] update channel
--
-- Returns 0 when the event was already applied (redelivery), 1 when the latest quote moved
-- forward, 2 when the event was older than the latest quote (candles only).

local applied = redis.call('HGET', KEYS[1], ARGV[1])
if applied and tonumber(applied) >= tonumber(ARGV[2]) then
  return 0
end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])

local eventMs = tonumber(ARGV[5])
local currentMs = tonumber(redis.call('HGET', KEYS[3], ARGV[3]) or '-1')
local newer = eventMs >= currentMs
if newer then
  redis.call('HSET', KEYS[2], ARGV[3], ARGV[4])
  redis.call('HSET', KEYS[3], ARGV[3], ARGV[5])
end

local mid = ARGV[7]
local volume = tonumber(ARGV[8])
local candle = redis.call('HGET', KEYS[4], ARGV[6])
if candle then
  local open, high, low, close, total = string.match(candle, '([^|]+)|([^|]+)|([^|]+)|([^|]+)|([^|]+)')
  if tonumber(mid) > tonumber(high) then high = mid end
  if tonumber(mid) < tonumber(low) then low = mid end
  if newer then close = mid end
  redis.call('HSET', KEYS[4], ARGV[6],
    table.concat({open, high, low, close, string.format('%d', tonumber(total) + volume)}, '|'))
else
  redis.call('HSET', KEYS[4], ARGV[6], table.concat({mid, mid, mid, mid, string.format('%d', volume)}, '|'))
  -- A new minute started: drop candles that fell out of the retention window.
  local oldest = tonumber(ARGV[6]) - tonumber(ARGV[9]) * 60
  for _, minute in ipairs(redis.call('HKEYS', KEYS[4])) do
    if tonumber(minute) <= oldest then
      redis.call('HDEL', KEYS[4], minute)
    end
  end
end

if newer then
  redis.call('PUBLISH', ARGV[10], ARGV[4])
  return 1
end
return 2
