//! LZF block expansion of the RDB string decoder.

use crate::{
  error::{Error, Result},
  rdb::decode::{PREALLOC_CAP, slice_at},
};

/// Expands one LZF block into exactly `expected` bytes.
pub(super) fn decompress(input: &[u8], expected: usize) -> Result<Vec<u8>> {
  let mut out = Vec::with_capacity(expected.min(PREALLOC_CAP * 1024));
  let mut idx = 0_usize;
  while idx < input.len() {
    let ctrl = input[idx];
    idx += 1;
    if ctrl < 0x20 {
      let len = usize::from(ctrl) + 1;
      let Some(literal) = slice_at(input, idx, len) else {
        return Err(Error::Corrupt);
      };
      out.extend_from_slice(literal);
      idx += len;
    } else {
      let mut len = usize::from(ctrl >> 5);
      if len == 7 {
        let Some(&extra) = input.get(idx) else {
          return Err(Error::Corrupt);
        };
        len += usize::from(extra);
        idx += 1;
      }
      let Some(&low) = input.get(idx) else {
        return Err(Error::Corrupt);
      };
      idx += 1;
      let back = ((usize::from(ctrl & 0x1F) << 8) | usize::from(low)) + 1;
      if back > out.len() {
        return Err(Error::Corrupt);
      }
      let start = out.len() - back;
      for offset in 0..len + 2 {
        let byte = out[start + offset];
        out.push(byte);
      }
    }
    if out.len() > expected {
      return Err(Error::Corrupt);
    }
  }
  if out.len() == expected {
    Ok(out)
  } else {
    Err(Error::Corrupt)
  }
}
