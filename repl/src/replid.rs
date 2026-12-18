//! Non-predictable Valkey replication identities.

use crate::{
  error::{Error, Result},
  source::REPL_ID_LEN,
};

/// Random bytes drawn from the operating system for one replication identifier.
pub const REPL_ID_ENTROPY_LEN: usize = REPL_ID_LEN / 2;

/// Lowercase hexadecimal alphabet used by Valkey replication identifiers.
const HEX_DIGIT: &[u8; 16] = b"0123456789abcdef";

/// Replication identity of one primary, including the `PSYNC2` history slot.
///
/// `repl_id2` and `second_repl_offset` let a replica that was connected before
/// a primary restart continue from the stream it already holds. Both stay zero
/// until the primary rotates its identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplIdentity {
  repl_id: [u8; REPL_ID_LEN],
  repl_id2: [u8; REPL_ID_LEN],
  second_repl_offset: u64,
  offset: u64,
}

impl ReplIdentity {
  /// Draws a fresh identity from the operating system entropy source.
  ///
  /// There is deliberately no PID, clock or counter fallback: a predictable
  /// replication identifier would let a stale replica resume a foreign stream.
  ///
  /// # Errors
  ///
  /// Forwards an entropy-source failure.
  pub fn generate() -> Result<Self> {
    Ok(Self::from_entropy(read_entropy()?))
  }

  /// Builds a deterministic identity from 20 caller-supplied random bytes.
  #[must_use]
  pub fn from_entropy(entropy: [u8; REPL_ID_ENTROPY_LEN]) -> Self {
    let mut repl_id = [0_u8; REPL_ID_LEN];
    for (out, byte) in repl_id.iter_mut().zip(entropy.iter().flat_map(hex_pair)) {
      *out = byte;
    }
    Self {
      repl_id,
      repl_id2: [0; REPL_ID_LEN],
      second_repl_offset: 0,
      offset: 0,
    }
  }

  /// Rebuilds an identity from a persisted checkpoint.
  ///
  /// # Errors
  ///
  /// Rejects an identifier that is not 40 hexadecimal bytes.
  pub fn from_id(repl_id: [u8; REPL_ID_LEN], offset: u64) -> Result<Self> {
    validate_id(&repl_id)?;
    Ok(Self {
      repl_id,
      repl_id2: [0; REPL_ID_LEN],
      second_repl_offset: 0,
      offset,
    })
  }

  /// Current replication identifier.
  #[inline]
  #[must_use]
  pub const fn repl_id(&self) -> &[u8; REPL_ID_LEN] {
    &self.repl_id
  }

  /// Previous replication identifier protected by `second_repl_offset`.
  #[inline]
  #[must_use]
  pub const fn repl_id2(&self) -> &[u8; REPL_ID_LEN] {
    &self.repl_id2
  }

  /// Last offset still valid for [`Self::repl_id2`].
  #[inline]
  #[must_use]
  pub const fn second_repl_offset(&self) -> u64 {
    self.second_repl_offset
  }

  /// Current stream byte offset.
  #[inline]
  #[must_use]
  pub const fn offset(&self) -> u64 {
    self.offset
  }

  /// Advances the stream offset by `byte_cnt`.
  ///
  /// # Errors
  ///
  /// Rejects an offset that overflows the 64-bit replication counter.
  pub fn advance(&mut self, byte_cnt: usize) -> Result<()> {
    let byte_cnt = u64::try_from(byte_cnt).map_err(|_| Error::OffsetOverflow)?;
    self.offset = self
      .offset
      .checked_add(byte_cnt)
      .ok_or(Error::OffsetOverflow)?;
    Ok(())
  }

  /// Rotates to a new random identity and preserves the tail of the old one.
  ///
  /// # Errors
  ///
  /// Forwards an entropy-source failure.
  pub fn rotate(&mut self) -> Result<()> {
    let next = Self::generate()?;
    self.repl_id2 = self.repl_id;
    self.second_repl_offset = self.offset.saturating_add(1);
    self.repl_id = *next.repl_id();
    Ok(())
  }
}

/// Whether `repl_id` is exactly 40 hexadecimal bytes.
#[inline]
#[must_use]
pub fn is_repl_id(repl_id: &[u8]) -> bool {
  repl_id.len() == REPL_ID_LEN && repl_id.iter().all(u8::is_ascii_hexdigit)
}

/// Validates a 40-byte identifier.
fn validate_id(repl_id: &[u8; REPL_ID_LEN]) -> Result<()> {
  if is_repl_id(repl_id.as_slice()) {
    Ok(())
  } else {
    Err(Error::ReplId)
  }
}

/// Expands one byte into two lowercase hexadecimal ASCII digits.
#[inline]
fn hex_pair(byte: &u8) -> [u8; 2] {
  [
    HEX_DIGIT[usize::from(byte >> 4)],
    HEX_DIGIT[usize::from(byte & 0x0F)],
  ]
}

/// Fills the identifier seed from the operating system entropy source.
fn read_entropy() -> Result<[u8; REPL_ID_ENTROPY_LEN]> {
  let mut buf = [0_u8; REPL_ID_ENTROPY_LEN];
  getrandom::fill(&mut buf).map_err(Error::Entropy)?;
  Ok(buf)
}
