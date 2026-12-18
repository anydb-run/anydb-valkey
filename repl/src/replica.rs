//! Asynchronous `REPLICAOF` link loop over one TCP transport.
//!
//! [`ReplicaClient`] stays transport-free so its negotiation replays
//! deterministically in tests; this module owns the socket loop that feeds it
//! and hands every decoded action to the caller's applier.

use core::future::Future;

use anydb_base::cpu;
use hio::{
  Either,
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  select,
  tcp::{TcpStream, connect_host},
};
use hio_sync::AbortToken;

use crate::{
  error::{Error, Result},
  inbound::{ReplicaAction, ReplicaCfg, ReplicaClient},
};

/// Bytes requested by one socket read.
const READ_BUF_BYTES: usize = 16 * 1024;

/// Receiver of the actions decoded from one upstream primary.
pub trait ReplicaApply {
  /// Applies one snapshot entry, propagated write or resync checkpoint.
  ///
  /// A failure aborts the link before the next acknowledgement is sent, so a
  /// replica never tells the primary it applied an action it rejected.
  fn apply(&mut self, action: ReplicaAction) -> impl Future<Output = Result<()>>;

  /// Advances the durable checkpoint after every action of one feed was applied.
  ///
  /// The offset is only recorded once the whole decoded batch succeeded, so a
  /// reconnect never resumes past a write the local store rejected.
  fn advance(&mut self, offset: u64);
}

/// Opens the TCP transport of one replica link.
///
/// The caller dials before it reports `REPLICAOF` success, so an unreachable
/// primary surfaces as a command error instead of a silent background failure.
///
/// # Errors
///
/// Rejects an invalid configuration, a cancelled link and a failed connect.
pub async fn replica_connect(cfg: &ReplicaCfg, abort: &AbortToken) -> Result<TcpStream> {
  // Validate the address fields with the same rules the link loop applies.
  let _ = ReplicaClient::new(cfg.clone())?;
  abort.check().map_err(|_| Error::Canceled)?;
  match select(connect_host(&cfg.host, cfg.port), abort.aborted()).await {
    Either::Left(result) => result.map_err(|_| Error::Link("replica link connect failed")),
    Either::Right(()) => Err(Error::Canceled),
  }
}

/// Runs the whole `REPLICAOF` handshake and streaming loop until abort.
///
/// Every `Send` action is written back to the primary; every other action is
/// handed to `apply`, so the caller owns snapshot installation, incremental
/// writes and checkpoint persistence.
///
/// # Errors
///
/// Rejects an invalid configuration, a failed socket operation, a rejected
/// handshake, a rejected applied action and a corrupt upstream stream.
pub async fn replicaof_run<A: ReplicaApply>(
  cfg: ReplicaCfg,
  mut stream: TcpStream,
  mut apply: A,
  abort: &AbortToken,
) -> Result<()> {
  let mut client = ReplicaClient::new(cfg.clone())?;
  let hello = client.start()?;
  write_all(&mut stream, hello, abort).await?;
  // One read buffer is allocated for the whole loop and handed back by every
  // `read`, so a long-lived link never reallocates per packet.
  let mut buf = vec![0_u8; READ_BUF_BYTES];
  loop {
    cpu::checkpoint()?;
    abort.check().map_err(|_| Error::Canceled)?;
    let (result, returned) = match select(stream.read(buf), abort.aborted()).await {
      Either::Left((result, buf)) => (result, buf),
      Either::Right(()) => return Err(Error::Canceled),
    };
    buf = returned;
    let cnt = result.map_err(|_| Error::Link("replica link read failed"))?;
    // A zero-length read means the primary closed the link.
    if cnt == 0 {
      return Err(Error::Link("replica link closed by the primary"));
    }
    for action in client.feed(&buf[..cnt])? {
      cpu::checkpoint()?;
      match action {
        ReplicaAction::Send(bytes) => write_all(&mut stream, bytes, abort).await?,
        other => apply.apply(other).await?,
      }
    }
    // Every action of this feed was applied, so the durable position can move
    // to the byte count the client has consumed. A failed action returns above
    // and keeps the previous checkpoint, so a reconnect replays the batch.
    apply.advance(client.offset());
  }
}

/// Writes one frame completely and flushes it, honoring cancellation.
async fn write_all(stream: &mut TcpStream, raw: Vec<u8>, abort: &AbortToken) -> Result<()> {
  let result = match select(stream.write_all(raw), abort.aborted()).await {
    Either::Left((result, _)) => result,
    Either::Right(()) => return Err(Error::Canceled),
  };
  result.map_err(|_| Error::Link("replica link write failed"))?;
  match select(stream.flush(), abort.aborted()).await {
    Either::Left(result) => result.map_err(|_| Error::Link("replica link flush failed")),
    Either::Right(()) => Err(Error::Canceled),
  }
}
