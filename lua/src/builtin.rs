//! Builtin function identities.
//!
//! Builtins are enum values rather than trait objects, so the interpreter keeps
//! static dispatch and no vtable ever reaches the hot path.

/// One native builtin.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Native {
  /// `type`
  Type,
  /// `tostring`
  ToString,
  /// `tonumber`
  ToNumber,
  /// `pairs`
  Pairs,
  /// `ipairs`
  IPairs,
  /// `next`
  Next,
  /// Internal `ipairs` step.
  IPairsIter,
  /// `select`
  Select,
  /// `unpack`
  Unpack,
  /// `rawget`
  RawGet,
  /// `rawset`
  RawSet,
  /// `rawequal`
  RawEqual,
  /// `rawlen`
  RawLen,
  /// `setmetatable`
  SetMetaTable,
  /// `getmetatable`
  GetMetaTable,
  /// `pcall`
  PCall,
  /// `xpcall`
  Xpcall,
  /// `error`
  ErrorFn,
  /// `assert`
  Assert,
  /// `print` routed to the host log.
  Print,
  /// `_G` strict write guard.
  GlobalGuard,
  /// `math.floor`
  MathFloor,
  /// `math.ceil`
  MathCeil,
  /// `math.abs`
  MathAbs,
  /// `math.max`
  MathMax,
  /// `math.min`
  MathMin,
  /// `math.sqrt`
  MathSqrt,
  /// `math.pow`
  MathPow,
  /// `math.fmod`
  MathFmod,
  /// `math.modf`
  MathModf,
  /// `math.exp`
  MathExp,
  /// `math.log`
  MathLog,
  /// `math.log10`
  MathLog10,
  /// `math.sin`
  MathSin,
  /// `math.cos`
  MathCos,
  /// `math.tan`
  MathTan,
  /// `math.asin`
  MathAsin,
  /// `math.acos`
  MathAcos,
  /// `math.atan`
  MathAtan,
  /// `math.atan2`
  MathAtan2,
  /// `math.deg`
  MathDeg,
  /// `math.rad`
  MathRad,
  /// `math.random`
  MathRandom,
  /// `math.randomseed`
  MathRandomSeed,
  /// `math.frexp`
  MathFrexp,
  /// `math.ldexp`
  MathLdexp,
  /// `string.len`
  StringLen,
  /// `string.sub`
  StringSub,
  /// `string.upper`
  StringUpper,
  /// `string.lower`
  StringLower,
  /// `string.rep`
  StringRep,
  /// `string.reverse`
  StringReverse,
  /// `string.byte`
  StringByte,
  /// `string.char`
  StringChar,
  /// `string.format`
  StringFormat,
  /// `string.find`
  StringFind,
  /// `string.match`
  StringMatch,
  /// `string.gsub`
  StringGsub,
  /// `string.gmatch`
  StringGmatch,
  /// Internal `string.gmatch` step.
  StringGmatchStep,
  /// `table.insert`
  TableInsert,
  /// `table.remove`
  TableRemove,
  /// `table.concat`
  TableConcat,
  /// `table.getn`
  TableGetN,
  /// `table.maxn`
  TableMaxN,
  /// `table.sort`
  TableSort,
  /// `bit.band`
  BitBand,
  /// `bit.bor`
  BitBor,
  /// `bit.bxor`
  BitBxor,
  /// `bit.bnot`
  BitBnot,
  /// `bit.lshift`
  BitLshift,
  /// `bit.rshift`
  BitRshift,
  /// `bit.arshift`
  BitArshift,
  /// `bit.rol`
  BitRol,
  /// `bit.ror`
  BitRor,
  /// `bit.bswap`
  BitBswap,
  /// `bit.tobit`
  BitTobit,
  /// `bit.tohex`
  BitTohex,
  /// `cmsgpack.pack`
  MsgPackPack,
  /// `cmsgpack.unpack`
  MsgPackUnpack,
  /// `struct.pack`
  StructPack,
  /// `struct.unpack`
  StructUnpack,
  /// `struct.size`
  StructSize,
  /// `cjson.encode`
  JsonEncode,
  /// `cjson.decode`
  JsonDecode,
  /// `cjson.encode_empty_table_as_array` option writer.
  JsonEmptyArrayOption,
  /// `cjson.null` sentinel.
  JsonNull,
  /// `coroutine.create`
  CoroutineCreate,
  /// `coroutine.resume`
  CoroutineResume,
  /// `coroutine.yield`
  CoroutineYield,
  /// `coroutine.status`
  CoroutineStatus,
  /// `coroutine.running`
  CoroutineRunning,
  /// `redis.call`
  RedisCall,
  /// `redis.pcall`
  RedisPCall,
  /// `redis.log`
  RedisLog,
  /// `redis.sha1hex`
  RedisSha1Hex,
  /// `redis.error_reply`
  RedisErrorReply,
  /// `redis.status_reply`
  RedisStatusReply,
  /// `redis.setresp`
  RedisSetResp,
  /// `redis.replicate_commands`
  RedisReplicateCommands,
  /// `redis.set_repl`
  RedisSetRepl,
  /// `redis.register_function`
  RedisRegisterFunction,
}
