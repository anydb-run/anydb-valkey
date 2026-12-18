use core::str;

use crate::support::{number, text};

#[test]
fn string_patterns_cover_find_match_gsub_and_gmatch() {
  assert_eq!(number("return string.find('hello world', 'wor')"), 7.0);
  assert_eq!(number("return string.find('a.b', '.', 1, true)"), 2.0);
  assert_eq!(
    text("local a, b = string.match('abc123', '(%a+)(%d+)') return a .. b"),
    Box::from(b"abc123".as_slice())
  );
  assert_eq!(
    text("return (string.gsub('a1b2', '(%a)(%d)', '%2%1'))"),
    Box::from(b"1a2b".as_slice())
  );
  assert_eq!(
    text("return (string.gsub('abc', '%a', function(c) return c:upper() end))"),
    Box::from(b"ABC".as_slice())
  );
  assert_eq!(
    number(
      "local t = {} for w in string.gmatch('a,b,c', '[^,]+') do t[#t + 1] = w end return #t * 10 + #t[1]"
    ),
    31.0
  );
  assert_eq!(
    number("return (#string.gsub('aaa', 'a*', '-') > 0) and 1 or 0"),
    1.0
  );
}

#[test]
fn string_format_handles_every_conversion() {
  assert_eq!(
    text(
      "return string.format('%d:%05.2f:%x:%o:%u:%e:%g:%c', 7, 2.5, 255, 8, 42, 1.5, 0.0001, 65)"
    ),
    Box::from(b"7:02.50:ff:10:42:1.500000e+00:0.0001:A".as_slice())
  );
  assert_eq!(
    text("return string.format('%+d|%-5s|%#x|%.0f', 3, 'ab', 255, 2.5)"),
    Box::from(b"+3|ab   |0xff|2".as_slice())
  );
  assert_eq!(
    text("return string.format('%q', 'a\\nb')"),
    Box::from(b"\"a\\nb\"".as_slice())
  );
  assert_eq!(number("return #string.format('%10.3s', 'abcdef')"), 10.0);
}

#[test]
fn bit_library_matches_luabitop() {
  assert_eq!(number("return bit.band(0xff, 0x0f)"), 15.0);
  assert_eq!(number("return bit.bor(0x0f, 0xf0)"), 255.0);
  assert_eq!(number("return bit.bxor(0xff, 0x0f)"), 240.0);
  assert_eq!(number("return bit.bnot(0)"), -1.0);
  assert_eq!(number("return bit.lshift(1, 4)"), 16.0);
  assert_eq!(number("return bit.rshift(256, 4)"), 16.0);
  assert_eq!(number("return bit.arshift(-8, 1)"), -4.0);
  assert_eq!(number("return bit.rol(1, 4)"), 16.0);
  assert_eq!(number("return bit.ror(16, 4)"), 1.0);
  assert_eq!(number("return bit.bswap(1)"), 16_777_216.0);
  assert_eq!(number("return bit.tobit(0xffffffff)"), -1.0);
  assert_eq!(
    text("return bit.tohex(255)"),
    Box::from(b"000000ff".as_slice())
  );
  assert_eq!(
    text("return bit.tohex(255, 4)"),
    Box::from(b"00ff".as_slice())
  );
}

#[test]
fn table_helpers_and_empty_remove() {
  assert_eq!(number("return table.getn({1, 2, 3})"), 3.0);
  assert_eq!(number("return table.maxn({[1] = 1, [5] = 5})"), 5.0);
  assert_eq!(
    number("local t = {3, 1, 2} table.sort(t) return t[1] * 100 + t[2] * 10 + t[3]"),
    123.0
  );
  assert_eq!(
    number(
      "local t = {3, 1, 2} table.sort(t, function(a, b) return a > b end) return t[1] * 10 + t[3]"
    ),
    31.0
  );
  assert_eq!(number("return table.remove({}, 1) == nil and 1 or 0"), 1.0);
  assert_eq!(
    number("local t = {1, 2} local v = table.remove(t) return v * 10 + #t"),
    21.0
  );
}

#[test]
fn math_is_deterministic_and_complete() {
  assert_eq!(
    number("return math.floor(2.9) + math.ceil(2.1) + math.abs(-3)"),
    8.0
  );
  assert_eq!(number("return math.sqrt(81)"), 9.0);
  assert_eq!(number("return math.pow(2, 10)"), 1_024.0);
  assert_eq!(number("return math.max(1, 7, 3) + math.min(1, 7, 3)"), 8.0);
  assert_eq!(number("return math.huge > 1e300 and 1 or 0"), 1.0);
  assert_eq!(
    number("local i, f = math.modf(3.5) return i * 10 + f * 10"),
    35.0
  );
  assert_eq!(number("local m, e = math.frexp(8) return m * 10 + e"), 9.0);
  assert_eq!(number("return math.ldexp(0.5, 4)"), 8.0);
  assert_eq!(
    number("math.randomseed(7) local r = math.random(1, 10) return r >= 1 and r <= 10 and 1 or 0"),
    1.0
  );
}

#[test]
fn tonumber_accepts_signed_bases() {
  assert_eq!(number("return tonumber('ff', 16)"), 255.0);
  assert_eq!(
    number("return tonumber('-8000000000000000', 16)"),
    -9_223_372_036_854_775_808.0
  );
  assert_eq!(
    number("return tonumber('zz', 36) == 35 * 36 + 35 and 1 or 0"),
    1.0
  );
  assert_eq!(number("return tonumber('nope', 10) == nil and 1 or 0"), 1.0);
}

#[test]
fn cjson_handles_null_empty_tables_and_binary_keys() {
  assert_eq!(
    text("return cjson.encode({a = 1})"),
    Box::from(b"{\"a\":1}".as_slice())
  );
  assert_eq!(number("return cjson.decode('{\"a\":[1,2]}').a[2]"), 2.0);
  assert_eq!(
    number("return cjson.decode('null') == cjson.null and 1 or 0"),
    1.0
  );
  assert_eq!(text("return cjson.encode({})"), Box::from(b"{}".as_slice()));
  assert_eq!(
    text("cjson.encode_empty_table_as_array = true return cjson.encode({})"),
    Box::from(b"[]".as_slice())
  );
  let encoded = text("return cjson.encode({['a\\n'] = 1})");
  let text = str::from_utf8(&encoded).unwrap_or_default();
  assert!(text.contains("\\n"));
}

#[test]
fn cmsgpack_encodes_maps_and_arrays() {
  assert_eq!(
    number(
      "local p = cmsgpack.pack({1, 2, 3}) local t = cmsgpack.unpack(p) return #t * 100 + t[3]"
    ),
    303.0
  );
  assert_eq!(
    number(
      "local p = cmsgpack.pack({name = 'x', n = 7}) local t = cmsgpack.unpack(p) return #t.name * 10 + t.n"
    ),
    17.0
  );
}

#[test]
fn struct_pack_unpack_and_size() {
  assert_eq!(number("return struct.size('>IhBc3')"), 10.0);
  assert_eq!(
    number("local p = struct.pack('<i', -2) return struct.size('<i') * 0 + #p"),
    4.0
  );
  assert_eq!(
    number("local p = struct.pack('<d', 1.5) local v = struct.unpack('<d', p) return v * 10"),
    15.0
  );
  assert_eq!(
    number(
      "local p = struct.pack('Bc0I', 3, 'abc', 9) local s, n = struct.unpack('Bc0I', p) return #s * 10 + n"
    ),
    39.0
  );
}

#[test]
fn math_random_single_argument_stays_within_bounds() {
  assert_eq!(number("return math.random(1)"), 1.0);
  assert_eq!(
    number(
      "local seen = {} \
       for i = 1, 64 do \
         local value = math.random(2) \
         if value ~= 1 and value ~= 2 then return -1 end \
         seen[value] = true \
       end \
       return (seen[1] and seen[2]) and 1 or 0"
    ),
    1.0
  );
}

#[test]
fn struct_prefix_and_alignment_follow_the_c_layout() {
  assert_eq!(
    text("return struct.pack('c0', 'abc')"),
    Box::from(b"abc".as_slice())
  );
  assert_eq!(number("return #struct.pack('!4B', 1)"), 1.0);
  assert_eq!(number("return struct.size('!4B')"), 1.0);
  assert_eq!(number("return #struct.pack('!4BB', 1, 2)"), 2.0);
  assert_eq!(number("return struct.size('!4BB')"), 2.0);
  assert_eq!(
    number("local p = struct.pack('!4BB', 1, 2) return string.byte(p, 2)"),
    2.0
  );
}

#[test]
fn cmsgpack_rejects_cycles_and_excessive_nesting() {
  assert_eq!(
    number("local t = {} t.self = t local ok = pcall(cmsgpack.pack, t) return ok and 1 or 0"),
    0.0
  );
  assert_eq!(
    number(
      "local s = string.rep(string.char(0x91), 130) .. string.char(1) \
       local ok = pcall(cmsgpack.unpack, s) return ok and 1 or 0"
    ),
    0.0
  );
}

#[test]
fn table_sort_treats_equal_keys_as_equal() {
  assert_eq!(
    text(
      "local t = {2, 2, 1, 1, 3, 3} \
       table.sort(t, function(a, b) return a < b end) \
       local ordered = true \
       for i = 2, #t do if t[i - 1] > t[i] then ordered = false end end \
       return table.concat(t, ',') .. ':' .. tostring(ordered)"
    ),
    Box::from(b"1,1,2,2,3,3:true".as_slice())
  );
}

#[test]
fn string_match_returns_nil_for_out_of_range_init() {
  assert_eq!(
    number("return (string.match('abc', '$', 10) == nil) and 1 or 0"),
    1.0
  );
}

#[test]
fn string_format_alternative_general_zero_keeps_precision() {
  assert_eq!(
    text("return string.format('%#.2g|%#.1g', 0, 0)"),
    Box::from(b"0.0|0.".as_slice())
  );
}

#[test]
fn struct_number_parsing_saturates_instead_of_overflowing() {
  assert_eq!(
    number("return struct.size('c99999999999999999999')"),
    1_048_576.0
  );
  assert_eq!(number("return struct.size('i99999999999999999999')"), 8.0);
  assert_eq!(number("return struct.size('!99999999999999999999B')"), 1.0);
}

#[test]
fn struct_unpack_checks_padding_fixed_and_prefix_bounds() {
  assert_eq!(
    number("return pcall(struct.unpack, 'x', '') and 1 or 0"),
    0.0
  );
  assert_eq!(
    number("return pcall(struct.unpack, 'xx', 'a') and 1 or 0"),
    0.0
  );
  assert_eq!(
    number("return pcall(struct.unpack, 'c99999999999999999999', '') and 1 or 0"),
    0.0
  );
  assert_eq!(
    number("local p = string.char(0, 0, 0, 10) return pcall(struct.unpack, '>I4c0', p) and 1 or 0"),
    0.0
  );
}

#[test]
fn struct_unpack_keeps_unsigned_eight_byte_values_unsigned() {
  assert_eq!(
    number(
      "local n = struct.unpack('>L', string.rep(string.char(255), 8)) \
       return n > 0 and 1 or 0"
    ),
    1.0
  );
  // The prefix length comes from the previous unsigned integer; a huge value
  // must be rejected instead of wrapping to a negative `i64` and decoding 0.
  assert_eq!(
    number(
      "local p = string.rep(string.char(255), 8) .. 'abc' \
       return pcall(struct.unpack, '>I8c0', p) and 1 or 0"
    ),
    0.0
  );
  assert_eq!(
    number(
      "local p = string.rep(string.char(255), 8) \
       local n = struct.unpack('>I8', p) \
       return n > 1e19 and 1 or 0"
    ),
    1.0
  );
}
