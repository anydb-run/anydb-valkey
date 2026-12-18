//! CRC-64 variant used by the Valkey RDB trailer.
//!
//! Valkey uses the reflected Jones polynomial `0xad93d23594c935a9`, initial
//! value zero and no final xor. The reflected form below produces the canonical
//! check value `0xe9c6d914c4b8d9ca` for the ASCII string `123456789`.

/// Reflected Jones polynomial.
const POLY: u64 = 0x95AC_9329_AC4B_C9B5;

/// Lookup table generated at compile time.
const TABLE: [u64; 256] = build_table();

/// Builds the reflected CRC-64 lookup table.
const fn build_table() -> [u64; 256] {
  let mut table = [0_u64; 256];
  let mut index = 0_usize;
  while index < 256 {
    let mut crc = index as u64;
    let mut bit = 0_u32;
    while bit < 8 {
      crc = if crc & 1 == 0 {
        crc >> 1
      } else {
        (crc >> 1) ^ POLY
      };
      bit += 1;
    }
    table[index] = crc;
    index += 1;
  }
  table
}

/// Incremental CRC-64 state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Crc64(u64);

impl Crc64 {
  /// Fresh checksum state.
  #[inline]
  #[must_use]
  pub const fn new() -> Self {
    Self(0)
  }

  /// Feeds one byte slice into the running checksum.
  pub fn update(&mut self, data: &[u8]) {
    let mut crc = self.0;
    for byte in data {
      let index = usize::from((crc as u8) ^ *byte);
      crc = TABLE[index] ^ (crc >> 8);
    }
    self.0 = crc;
  }

  /// Current checksum value.
  #[inline]
  #[must_use]
  pub const fn digest(self) -> u64 {
    self.0
  }
}

/// Checksums one byte slice in a single call.
#[must_use]
pub fn crc64(data: &[u8]) -> u64 {
  let mut state = Crc64::new();
  state.update(data);
  state.digest()
}
