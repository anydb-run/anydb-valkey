//! Canonical textual rendering of sorted-set scores.

use zmij::Buffer;

/// Formats one score the way the Valkey store renders it.
pub(crate) fn score_text(score: f64) -> String {
  // `-0.0 == 0.0` collapses the negative zero spelling Valkey never emits.
  if score == 0.0 {
    return String::from("0");
  }
  let mut buf = Buffer::new();
  buf.format(score).to_owned()
}
