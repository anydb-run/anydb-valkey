//! Outbound CDC batch encoder for PSYNC2 subscribers.

use core::result::Result as CoreResult;

use anydb_base::{EngineKind, Error, TimeoutBudget, TimeoutKind, Tso, cpu};
use anydb_engine_spi::{LogicalBatch, ReplSinkSpi};
use anydb_valkey_proto::RespVersion;
use hio_sync::AbortToken;

use crate::{
  error::Error as ReplError,
  outbound::{OutboundCfg, ValkeyCdcEncoder},
};

/// Encoded RESP frame plus the number of replicated mutations it carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RespFrameBytes {
  /// Complete wire bytes of the frame.
  pub bytes: Vec<u8>,
  /// Mutations reflected in the frame.
  pub mutation_cnt: usize,
}

/// Outbound Valkey replication emitter.
///
/// The sink delegates every batch to [`ValkeyCdcEncoder`], so a subscriber sees
/// exactly the canonical write commands produced for the exported org and
/// database instead of raw physical keys.
#[derive(Debug, Clone)]
pub struct ValkeyReplSink {
  encoder: ValkeyCdcEncoder,
  ack: Tso,
  version: RespVersion,
}

impl ValkeyReplSink {
  /// Builds an emitter for one exported scope and dialect.
  #[must_use]
  pub fn new(cfg: OutboundCfg) -> Self {
    Self {
      encoder: ValkeyCdcEncoder::new(cfg),
      ack: Tso::ZERO,
      version: cfg.version,
    }
  }

  /// Last watermark confirmed by the downstream subscriber.
  #[inline]
  #[must_use]
  pub const fn ack(&self) -> Tso {
    self.ack
  }

  /// Dialect used for outbound frames.
  #[inline]
  #[must_use]
  pub const fn version(&self) -> RespVersion {
    self.version
  }

  /// Emitted replication byte offset.
  #[inline]
  #[must_use]
  pub const fn offset(&self) -> u64 {
    self.encoder.offset()
  }

  /// Projects one ordered batch outside an asynchronous context.
  ///
  /// The outbound CDC tap runs inside the ordered apply loop, so it needs the
  /// identical projection without allocating an extra future.
  ///
  /// # Errors
  ///
  /// Forwards every projection failure of [`ValkeyCdcEncoder`].
  pub fn encode_row_batch(
    &mut self,
    batch: &LogicalBatch<'_>,
  ) -> CoreResult<Option<RespFrameBytes>, ReplError> {
    self.encoder.encode_batch(batch)
  }
}

impl ReplSinkSpi for ValkeyReplSink {
  const ENGINE: EngineKind = EngineKind::Valkey;
  type Frame<'a> = RespFrameBytes;

  async fn encode_batch<'a, 'b>(
    &'a mut self,
    batch: &'b LogicalBatch<'b>,
    _timeout: TimeoutBudget,
    abort: &'b AbortToken,
  ) -> Result<Option<Self::Frame<'a>>, Error> {
    cpu::checkpoint()?;
    abort.check().map_err(|_| Error::Canceled)?;
    // The projector already drops replica-origin mutations, so a tagged inbound
    // write can never echo back to the primary that produced it.
    self.encode_row_batch(batch).map_err(sink_error)
  }

  async fn ack_watermark(
    &mut self,
    confirmed_ts: Tso,
    _timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<(), Error> {
    abort.check().map_err(|_| Error::Canceled)?;
    self.ack = confirmed_ts;
    Ok(())
  }
}

/// Maps one replication projection failure onto the engine SPI error type.
fn sink_error(err: ReplError) -> Error {
  match err {
    ReplError::Base(err) => err,
    ReplError::Canceled => Error::Canceled,
    ReplError::Timeout => Error::Timeout(TimeoutKind::Statement),
    ReplError::Corrupt
    | ReplError::Protocol(_)
    | ReplError::Rdb(_)
    | ReplError::Aof(_)
    | ReplError::Store(_)
    | ReplError::Queue(_)
    | ReplError::Cdc(_)
    | ReplError::Resp(_) => Error::Codec("valkey CDC projection failed"),
    ReplError::ReplId
    | ReplError::Entropy(_)
    | ReplError::OffsetOverflow
    | ReplError::Backlog
    | ReplError::Scope
    | ReplError::Barrier(_)
    | ReplError::Link(_) => Error::Protocol("valkey replication state rejected a CDC batch"),
  }
}
