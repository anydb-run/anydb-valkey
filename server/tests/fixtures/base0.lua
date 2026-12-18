#!lua name=base0

-- Key-value workload Lua used by the base0 compatibility smoke test. The
-- original source lived in a separate client repository; this fixture keeps
-- the same binary encoding so the server is exercised without external files.

local tunpack = table.unpack or unpack
local spack = struct.pack
local sunpack = struct.unpack

local function reg_ro(name, fn)
  redis.register_function{ function_name = name, callback = fn, flags = { 'no-writes' } }
end

local function reg_rw(name, fn)
  redis.register_function(name, fn)
end

-- Smallest byte string greater than every string prefixed by `s`.
local function lex_next(s)
  for i = #s, 1, -1 do
    local c = string.byte(s, i)
    if c < 255 then
      return string.sub(s, 1, i - 1) .. string.char(c + 1)
    end
  end
  return nil
end

-- Row layout: id (8 bytes, big endian) followed by version (4 bytes) and value.
reg_rw('fx_put', function(key_li, arg_li)
  local id = redis.call('INCR', 'seq:item')
  local ver = sunpack('>I4', spack('>I4', tonumber(arg_li[1])), 1)
  local id_bytes = spack('>I8', id)
  local row = id_bytes .. ver .. arg_li[2]
  redis.call('HSET', key_li[1], id_bytes, row)
  redis.call('ZADD', key_li[2], 0, arg_li[2] .. '\0' .. id_bytes)
  local now = redis.call('TIME')
  assert(tonumber(now[1]) > 0)
  return id
end)

reg_ro('fx_scan', function(key_li, arg_li)
  local prefix = arg_li[1]
  local member_li = redis.call(
    'ZRANGE', key_li[1], '[' .. prefix, '(' .. lex_next(prefix), 'BYLEX', 'LIMIT', 0, 10
  )
  if #member_li == 0 then
    return {}
  end
  local id_li = {}
  for i = 1, #member_li do
    id_li[i] = string.sub(member_li[i], -8)
  end
  return redis.call('HMGET', key_li[2], tunpack(id_li, 1, #id_li))
end)
