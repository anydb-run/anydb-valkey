//! Cross-core mesh delivery through the owned thread-safe producer handle.

use core::cell::Cell;
use std::{rc::Rc, thread};

use anydb_base::OrgId;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{MeshEvent, MeshPub, PubSubInbox, ValkeyServer, ValkeySession};
use hio::{ErrorKind, IoError, IoResult, MockRuntime, rt::tuning::CoreState, r#trait::RemoteWake};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

use crate::support::{block_on, snapshot};

thread_local! {
  /// Number of remote wake callbacks issued on this thread.
  static REMOTE_WAKE_CNT: Cell<u32> = const { Cell::new(0) };
}

fn remote_wake() -> IoResult<()> {
  REMOTE_WAKE_CNT.with(|cnt| cnt.set(cnt.get().saturating_add(1)));
  Ok(())
}

fn message() -> MeshEvent {
  MeshEvent::Pub(MeshPub {
    org_id: OrgId::new(7),
    is_shard: false,
    channel: b"news".to_vec(),
    payload: b"hi".to_vec(),
  })
}

/// Runtime with its real executor sleep gate, so the inbox wake path drives
/// the same `CoreState` the reactor parks on.
fn runtime_with_state() -> (MockRuntime, CoreState) {
  let runtime = MockRuntime::new().expect("deterministic runtime");
  let state = runtime.core_state().clone();
  (runtime, state)
}

/// Runs one `PUBLISH` command on `server` through the regular command path.
fn publish<W: RemoteWake>(
  runtime: &MockRuntime,
  server: &ValkeyServer<anydb_kv_mock::MockTiKvClient, W>,
  session: &mut ValkeySession,
  channel: &[u8],
  payload: &[u8],
) {
  let arg_li = vec![b"PUBLISH".to_vec(), channel.to_vec(), payload.to_vec()];
  let source = AbortSource::new();
  let mut out = LocalBufMut::new();
  let _ = runtime;
  block_on(server.execute(session, &arg_li, &mut out, &source.token())).expect("publish");
}

fn wake_cnt() -> u32 {
  REMOTE_WAKE_CNT.with(Cell::get)
}

#[test]
fn mesh_handle_delivers_from_another_thread() {
  let (runtime, state) = runtime_with_state();
  let inbox = PubSubInbox::new().with_remote_state(remote_wake, state);
  let handle = inbox.sender();
  let sent = message();
  thread::scope(|scope| {
    scope.spawn(move || handle.push(sent));
  });
  assert_eq!(inbox.try_pop(), Some(message()));
  assert_eq!(inbox.try_pop(), None);
  drop(runtime);
}

#[test]
fn remote_peer_wakes_sleeping_core() {
  let (target_rt, target_state) = runtime_with_state();
  let mut target = PubSubInbox::new().with_remote_state(remote_wake, target_state);
  assert!(target.prepare_sleep());

  // The publisher runs on another thread, so the parked target is claimed
  // through its sleep gate and the wake really fires across the core boundary.
  let handle = target.sender();
  let (wake, org_id) = thread::scope(|scope| {
    scope
      .spawn(move || {
        let (client, keyspace) = snapshot::data_backend("valkey");
        let (pub_rt, pub_state) = runtime_with_state();
        let server = ValkeyServer::new_with_wake(
          Rc::new(snapshot::auth_plane(8)),
          client,
          keyspace,
          remote_wake,
          pub_state,
        );
        server.add_remote_peer(handle);
        let mut publisher = ValkeySession::new(RespVersion::Resp2, 1, [3; 16], 0);
        publish(&pub_rt, &server, &mut publisher, b"news", b"hi");
        (wake_cnt(), publisher.org_id())
      })
      .join()
      .expect("publisher thread")
  });
  assert_eq!(wake, 1);
  // The publisher org is whatever the snapshot plane resolved, so the
  // assertion reuses it instead of the fixture constant.
  assert_eq!(
    target.try_pop(),
    Some(MeshEvent::Pub(MeshPub {
      org_id,
      is_shard: false,
      channel: b"news".to_vec(),
      payload: b"hi".to_vec(),
    }))
  );
  drop(target_rt);

  // A running core consumes no wake syscall while still receiving the message.
  REMOTE_WAKE_CNT.with(|cnt| cnt.set(0));
  let (client, keyspace) = snapshot::data_backend("valkey");
  let (pub_rt, pub_state) = runtime_with_state();
  let server = ValkeyServer::new_with_wake(
    Rc::new(snapshot::auth_plane(8)),
    client,
    keyspace,
    remote_wake,
    pub_state,
  );
  server.add_remote_peer(target.sender());
  let mut publisher = ValkeySession::new(RespVersion::Resp2, 1, [4; 16], 0);
  publish(&pub_rt, &server, &mut publisher, b"news", b"hi");
  assert_eq!(wake_cnt(), 0);
  assert!(target.try_pop().is_some());
  assert_eq!(target.try_pop(), None);
  drop(pub_rt);
}

#[test]
fn idle_inbox_reports_an_empty_queue() {
  let inbox = PubSubInbox::new();
  assert!(!inbox.has_pending());
  assert_eq!(inbox.try_pop(), None);
}

fn failing_wake() -> IoResult<()> {
  Err(IoError::new(ErrorKind::Other))
}

#[test]
fn remote_wake_failure_is_counted_and_keeps_the_enqueued_event() {
  let (runtime, state) = runtime_with_state();
  let mut target = PubSubInbox::new().with_remote_state(failing_wake, state);
  assert!(target.prepare_sleep());
  let (pub_rt, pub_state) = runtime_with_state();
  let (client, keyspace) = snapshot::data_backend("valkey");
  let server = ValkeyServer::new_with_wake(
    Rc::new(snapshot::auth_plane(8)),
    client,
    keyspace,
    failing_wake,
    pub_state,
  );
  server.add_remote_peer(target.sender());
  let mut publisher = ValkeySession::new(RespVersion::Resp2, 1, [5; 16], 0);
  publish(&pub_rt, &server, &mut publisher, b"news", b"hi");
  assert_eq!(server.pubsub_mesh_wake_fail_cnt(), 1);
  assert_eq!(server.pubsub_mesh_reject_cnt(), 0);
  assert_eq!(server.pubsub_mesh_full_cnt(), 0);
  assert!(target.pending_byte() > 0);
  assert!(target.try_pop().is_some());
  assert_eq!(target.pending_byte(), 0);
  drop(runtime);
  drop(pub_rt);
}
