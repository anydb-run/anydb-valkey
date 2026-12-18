//! Bit addressing helpers over the unified 64 KiB string chunk layout.
//!
//! A bitmap is a plain [`crate::ValkeyType::String`] container, so `SET`, `GET`
//! and every bit command address the same bytes and interoperate natively. Bit
//! offset zero is the most significant bit of the first byte, matching Valkey's
//! string bit order. The 512 MiB limit is the RESP string limit, not a separate
//! bitmap address space.

use crate::{Error, Result};

/// Exclusive upper bound of a bit offset: 512 MiB of bits.
pub const BITMAP_MAX_BITS: u64 = 512 * 1024 * 1024 * 8;

/// Unit of a `BITCOUNT` or `BITPOS` range.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum BitUnit {
  /// Range indexes count whole bytes.
  #[default]
  Byte,
  /// Range indexes count individual bits.
  Bit,
}

/// Bitwise operation applied by `BITOP`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BitOp {
  /// Intersection of every source.
  And,
  /// Union of every source.
  Or,
  /// Exclusive or of every source.
  Xor,
  /// Complement of the single source.
  Not,
}

/// Width and signedness of one `BITFIELD` operand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BitFieldType {
  signed: bool,
  width: u8,
}

impl BitFieldType {
  /// Builds a signed `i1..=i64` or unsigned `u1..=u63` operand type.
  pub fn new(signed: bool, width: u8) -> Result<Self> {
    let valid = if signed {
      (1..=64).contains(&width)
    } else {
      (1..=63).contains(&width)
    };
    if !valid {
      return Err(Error::BadOption);
    }
    Ok(Self { signed, width })
  }

  /// Whether the operand is interpreted as a two's complement integer.
  #[inline]
  #[must_use]
  pub const fn signed(self) -> bool {
    self.signed
  }

  /// Operand width in bits.
  #[inline]
  #[must_use]
  pub const fn width(self) -> u8 {
    self.width
  }

  /// Mask selecting the low `width` bits.
  #[inline]
  pub(crate) fn mask(self) -> u64 {
    if self.width == 64 {
      u64::MAX
    } else {
      (1_u64 << self.width) - 1
    }
  }

  /// Smallest representable value.
  #[inline]
  pub(crate) fn min_value(self) -> i128 {
    if self.signed {
      -(1_i128 << (self.width - 1))
    } else {
      0
    }
  }

  /// Largest representable value.
  #[inline]
  pub(crate) fn max_value(self) -> i128 {
    if self.signed {
      (1_i128 << (self.width - 1)) - 1
    } else {
      (1_i128 << self.width) - 1
    }
  }
}

/// Offset form of one `BITFIELD` operand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BitFieldOffset {
  /// Absolute bit offset.
  Index(u64),
  /// Offset multiplied by the operand width, written as `#offset`.
  Mul(u64),
}

impl BitFieldOffset {
  /// Resolves the absolute bit offset of one operand.
  ///
  /// Both forms must keep the whole field inside the 512 MiB string limit.
  pub(crate) fn bit_offset(self, width: u8) -> Result<u64> {
    let raw = match self {
      Self::Index(value) => value,
      Self::Mul(value) => value
        .checked_mul(u64::from(width))
        .ok_or(Error::BitOffset)?,
    };
    let end = raw.checked_add(u64::from(width)).ok_or(Error::BitOffset)?;
    if end > BITMAP_MAX_BITS {
      return Err(Error::BitOffset);
    }
    Ok(raw)
  }
}

/// Overflow policy of one `BITFIELD` write operand.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum BitOverflow {
  /// Wrap around the width of the operand.
  #[default]
  Wrap,
  /// Clamp to the smallest or largest representable value.
  Sat,
  /// Report a null result and leave the bits untouched.
  Fail,
}

/// One `BITFIELD` operand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BitFieldOp {
  /// Read one field.
  Get {
    /// Field width and signedness.
    kind: BitFieldType,
    /// Field start.
    offset: BitFieldOffset,
  },
  /// Write one field and return its previous value.
  Set {
    /// Field width and signedness.
    kind: BitFieldType,
    /// Field start.
    offset: BitFieldOffset,
    /// Value to store.
    value: i64,
    /// Overflow policy.
    overflow: BitOverflow,
  },
  /// Add to one field and return the resulting value.
  IncrBy {
    /// Field width and signedness.
    kind: BitFieldType,
    /// Field start.
    offset: BitFieldOffset,
    /// Signed increment.
    increment: i64,
    /// Overflow policy.
    overflow: BitOverflow,
  },
}

impl BitFieldOp {
  /// Whether this operand only reads.
  #[inline]
  pub(crate) const fn is_read(self) -> bool {
    matches!(self, Self::Get { .. })
  }

  /// Highest bit touched by this operand, or `None` for a pure read.
  pub(crate) fn last_bit(self) -> Result<Option<u64>> {
    let (kind, offset) = match self {
      Self::Get { .. } => return Ok(None),
      Self::Set { kind, offset, .. } | Self::IncrBy { kind, offset, .. } => (kind, offset),
    };
    let start = offset.bit_offset(kind.width())?;
    Ok(Some(start + u64::from(kind.width()) - 1))
  }
}

/// Masks the bits `first..=last` counted from the MSB of one byte.
#[inline]
pub(crate) fn bit_mask(first: u32, last: u32) -> u8 {
  let high = 0xFF_u8 >> first;
  let low = 0xFF_u8 << (7 - last);
  high & low
}

/// Reads one bit of one byte.
#[inline]
pub(crate) fn byte_bit(byte: u8, bit: u32) -> bool {
  byte & (0x80 >> bit) != 0
}

/// Writes one bit of one byte.
#[inline]
pub(crate) fn set_byte_bit(byte: &mut u8, bit: u32, value: bool) {
  let mask = 0x80 >> bit;
  if value {
    *byte |= mask;
  } else {
    *byte &= !mask;
  }
}

/// Byte range of one inclusive bit range, clamped to a logical length.
///
/// Returns `(first_bit, last_bit)` normalized against `len_bits`.
pub(crate) fn bit_range(
  len: usize,
  range: Option<(i64, i64)>,
  unit: BitUnit,
) -> Option<(u64, u64)> {
  let bit_cnt = u64::try_from(len).ok()?.checked_mul(8)?;
  let (start, end) = range?;
  // A reversed negative range is empty before any clamping; otherwise a short
  // string could pull both ends onto byte zero and report a match there.
  if start < 0 && end < 0 && start > end {
    return None;
  }
  let total = match unit {
    BitUnit::Byte => u64::try_from(len).ok()?,
    BitUnit::Bit => bit_cnt,
  };
  let total = i64::try_from(total).ok()?;
  if total == 0 {
    return None;
  }
  let mut first = if start < 0 {
    total.saturating_add(start)
  } else {
    start
  };
  let mut last = if end < 0 {
    total.saturating_add(end)
  } else {
    end
  };
  first = first.max(0);
  last = last.max(0).min(total - 1);
  if first >= total || first > last {
    return None;
  }
  let first = u64::try_from(first).ok()?;
  let last = u64::try_from(last).ok()?;
  match unit {
    BitUnit::Byte => Some((first * 8, last * 8 + 7)),
    BitUnit::Bit => Some((first, last)),
  }
}

/// Inclusive bit range of one logical length.
#[inline]
pub(crate) fn full_bit_range(len: usize) -> Option<(u64, u64)> {
  let total = u64::try_from(len).ok()?.checked_mul(8)?;
  if total == 0 {
    return None;
  }
  Some((0, total - 1))
}
