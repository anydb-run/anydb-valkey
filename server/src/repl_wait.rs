//! Event-driven `WAIT` and `WAITAOF` parking on the outbound replication plane.

use std::time::{Duration, Instant};

use anydb_kv::{GcPd, KvClient};
use anydb_valkey_repl::ReplScope;
use hio::{Either, select, time::timeout, r#trait::RemoteWake};
use hio_sync::AbortToken;

use crate::server::ValkeyServer;

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Parks until `want` replicas acknowledge `target_ts`, the caller timeout
  /// expires, or the connection is aborted.
  ///
  /// The wait is event-driven and never polls: a local acknowledgement or
  /// projection advance fires the stream wake, and a peer-core summary fires
  /// the mesh notify. Every iteration drains the mesh inbox through
  /// [`crate::pubsub_hub::ValkeyServer::pump_mesh`] before rechecking, so a
  /// summary that arrives while parked counts in this wait instead of idling
  /// until the next command boundary. Each replica only counts once the stream
  /// owning it has projected `target_ts` and the replica has acknowledged the
  /// resulting log end offset. A zero timeout blocks until an abort.
  pub(crate) async fn await_replica_ack(
    &self,
    scope: ReplScope,
    want: usize,
    timeout_ms: u64,
    target_ts: u64,
    abort: &AbortToken,
  ) -> usize {
    let deadline = (timeout_ms != 0).then(|| Instant::now() + Duration::from_millis(timeout_ms));
    loop {
      // A summary may sit in the inbox from before the park or from a wake
      // that raced the previous recheck; apply it before the projection reads.
      self.pump_mesh();
      let (acked, wake, peer_ack) = {
        let plane = self.outbound.borrow();
        (
          plane.count_acked_at_ts(scope, target_ts).unwrap_or(0),
          plane.ack_wait(scope),
          self.peer_acked_ts(scope.org_id.get(), scope.db_id.get(), target_ts),
        )
      };
      let total = acked.saturating_add(peer_ack);
      if total >= want {
        return total;
      }
      let Some(wake) = wake else {
        return total;
      };
      let notified = wake.notified();
      let mesh = self.mesh_notify.notified();
      match deadline {
        Some(at) => {
          let wait_for = at.saturating_duration_since(Instant::now());
          let wait = select(notified, mesh);
          match select(abort.aborted(), timeout(wait_for, wait)).await {
            Either::Left(()) | Either::Right(Err(_)) => return total,
            Either::Right(Ok(_)) => {}
          }
        }
        None => {
          // No timeout: park until an abort, an acknowledgement or a peer
          // summary wakes the loop. No stand-in timer arms here.
          match select(abort.aborted(), select(notified, mesh)).await {
            Either::Left(()) => return total,
            Either::Right(_) => {}
          }
        }
      }
    }
  }
}
