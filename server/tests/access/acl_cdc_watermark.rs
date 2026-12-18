//! ACL CDC notifications only disconnect sessions with a stale ACL snapshot.

use core::time::Duration;
use std::net::SocketAddr;

use anydb_base::{EngineKind, OrgId, Tso};
use anydb_cdc::CdcChange;
use anydb_engine_spi::{CdcOrigin, ChangeOp};
use anydb_org::{AclDocKind, OrgMeta, OrgMetaRow, acl_doc_key, org_key, user_name_key};
use anydb_valkey_proto::RespFrame;
use hio::{
  buf::AsyncReadRent,
  current_net_core,
  tcp::TcpStream,
  time::{sleep, timeout},
};

use crate::support::{
  cluster,
  peer::{call_tcp, decode_one, spawn_peer_node},
};

const USER_NAME: &str = "wm$user";
const USER_PASSWORD: &str = "pw";

fn acl_change(commit_ts: Tso) -> CdcChange {
  CdcChange {
    op: ChangeOp::Put,
    key: acl_doc_key(
      OrgId::new(1),
      EngineKind::Valkey,
      AclDocKind::User.as_u8(),
      USER_NAME,
    ),
    value: Some(Vec::new()),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts,
    origin: CdcOrigin::Local,
  }
}

async fn dial(addr: SocketAddr) -> TcpStream {
  TcpStream::connect(current_net_core(), addr)
    .await
    .expect("dial peer")
}

#[hio::test]
async fn suspended_org_invalidates_an_active_session() {
  let cluster = cluster::new_cluster();
  let (addr, stop, cdc) = spawn_peer_node(&cluster, 1);
  let mut conn = dial(addr).await;
  let mut buf = Vec::new();
  assert_eq!(
    call_tcp(&mut conn, &mut buf, &[b"AUTH", b"default", b""])
      .await
      .unwrap(),
    b"+OK\r\n"
  );
  let org = OrgId::new(1);
  let meta = OrgMeta {
    org_id: org,
    name: "suspended".into(),
    suspended: true,
    ..OrgMeta::default()
  };
  let row = OrgMetaRow {
    meta,
    commit_ts: Tso::ZERO,
  };
  let mut change = acl_change(Tso::new(u64::MAX));
  change.key = org_key(org);
  change.value = Some(row.encode().unwrap());
  assert_eq!(cdc.apply_cdc_change(&change).unwrap(), 1);
  assert_eq!(cdc.acl_resync_tso(org), Some(u64::MAX));
  for _ in 0..100 {
    if call_tcp(&mut conn, &mut buf, &[b"PING"]).await.is_err() {
      stop.trigger();
      return;
    }
    sleep(Duration::from_millis(10)).await;
  }
  stop.trigger();
  panic!("suspended session remained connected");
}

#[hio::test]
async fn deleted_org_rejects_a_resident_login() {
  let cluster = cluster::new_cluster();
  let (addr, stop, cdc) = spawn_peer_node(&cluster, 1);
  let mut conn = dial(addr).await;
  let mut buf = Vec::new();
  assert_eq!(
    call_tcp(&mut conn, &mut buf, &[b"AUTH", b"default", b""])
      .await
      .unwrap(),
    b"+OK\r\n"
  );
  let org = OrgId::new(1);
  let change = CdcChange::delete(org_key(org), Tso::new(10), Tso::new(20));
  assert_eq!(cdc.apply_cdc_change(&change).unwrap(), 1);
  let mut fresh = dial(addr).await;
  let mut fresh_buf = Vec::new();
  let reply = call_tcp(&mut fresh, &mut fresh_buf, &[b"AUTH", b"default", b""])
    .await
    .unwrap();
  stop.trigger();
  assert!(
    reply.starts_with(b"-"),
    "a deleted org must reject a resident login: {}",
    String::from_utf8_lossy(&reply)
  );
}

#[hio::test]
async fn user_name_index_rows_do_not_revoke_or_disconnect_sessions() {
  let cluster = cluster::new_cluster();
  let (addr, stop, cdc) = spawn_peer_node(&cluster, 1);
  let mut conn = dial(addr).await;
  let mut buf = Vec::new();
  assert_eq!(
    call_tcp(&mut conn, &mut buf, &[b"AUTH", b"default", b""])
      .await
      .unwrap(),
    b"+OK\r\n"
  );
  let org = OrgId::new(1);
  let key = user_name_key(org, "second$user");
  for change in [
    CdcChange::put(
      key.clone(),
      77_u64.to_be_bytes().to_vec(),
      Tso::new(1),
      Tso::new(2),
    ),
    CdcChange::delete(key, Tso::new(3), Tso::new(4)),
  ] {
    assert_eq!(cdc.apply_cdc_change(&change).unwrap(), 1);
  }
  assert_eq!(
    cdc.acl_resync_tso(org),
    None,
    "a user-name index row must not advance the org resync baseline"
  );
  assert_eq!(
    cdc.revoke_status(org).committed_ts,
    Tso::ZERO,
    "a user-name index row must not count as a committed revocation"
  );
  assert_eq!(
    call_tcp(&mut conn, &mut buf, &[b"PING"])
      .await
      .expect("live session must survive user-name index rows"),
    b"+PONG\r\n"
  );
  stop.trigger();
}

#[hio::test]
async fn stale_acl_cdc_row_spares_a_newer_session() {
  let cluster = cluster::new_cluster();
  let (addr, stop, cdc) = spawn_peer_node(&cluster, 1);
  let mut admin = dial(addr).await;
  let mut admin_buf = Vec::new();
  let created = call_tcp(
    &mut admin,
    &mut admin_buf,
    &[
      b"ACL",
      b"SETUSER",
      USER_NAME.as_bytes(),
      b"reset",
      b"on",
      b">pw",
      b"~k:*",
      b"+@all",
    ],
  )
  .await
  .expect("acl setuser");
  assert_eq!(decode_one(&created), RespFrame::Simple(b"OK"));

  // The login scan happens after the ACL commit, so this session already
  // carries the committed document.
  let mut user = dial(addr).await;
  let mut user_buf = Vec::new();
  assert_eq!(
    call_tcp(
      &mut user,
      &mut user_buf,
      &[b"AUTH", USER_NAME.as_bytes(), USER_PASSWORD.as_bytes()],
    )
    .await
    .expect("auth user"),
    b"+OK\r\n"
  );

  // A delayed notification for an older commit must not tear this session
  // down; only commits newer than the scan watermark may.
  assert_eq!(
    cdc
      .apply_cdc_change(&acl_change(Tso::new(1)))
      .expect("stale change"),
    1
  );
  let after_stale = call_tcp(&mut user, &mut user_buf, &[b"SET", b"k:1", b"v"])
    .await
    .expect("set after stale change");
  assert_eq!(decode_one(&after_stale), RespFrame::Simple(b"OK"));

  // A failed AUTH may refresh the server cache, but it cannot move the
  // existing identity past a revocation that has not arrived yet.
  let revoked_at = Tso::new(cluster.tso_one());
  let denied = call_tcp(
    &mut user,
    &mut user_buf,
    &[b"AUTH", USER_NAME.as_bytes(), b"wrong"],
  )
  .await
  .expect("authentication reply");
  assert!(denied.starts_with(b"-WRONGPASS"));
  // A commit past the watermark invalidates the cached policy, so the next
  // command on the stale session must be refused at the transport boundary.
  assert_eq!(
    cdc
      .apply_cdc_change(&acl_change(revoked_at))
      .expect("newer change"),
    1
  );
  let mut closed = false;
  for _ in 0..100 {
    if call_tcp(&mut user, &mut user_buf, &[b"PING"])
      .await
      .is_err()
    {
      closed = true;
      break;
    }
    sleep(Duration::from_millis(10)).await;
  }
  assert!(
    closed,
    "a newer ACL commit must disconnect the stale session"
  );
  stop.trigger();
}

fn org_change(org: OrgId, suspended: bool, commit_ts: Tso) -> CdcChange {
  let meta = OrgMeta {
    org_id: org,
    name: "anydb".into(),
    suspended,
    ..OrgMeta::default()
  };
  let row = OrgMetaRow {
    meta,
    commit_ts: Tso::ZERO,
  };
  CdcChange {
    op: ChangeOp::Put,
    key: org_key(org),
    value: Some(row.encode().unwrap()),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts,
    origin: CdcOrigin::Local,
  }
}

#[hio::test]
async fn revoke_status_separates_committed_disconnected_and_gap() {
  let cluster = cluster::new_cluster();
  let (addr, stop, cdc) = spawn_peer_node(&cluster, 1);
  let mut conn = dial(addr).await;
  let mut buf = Vec::new();
  assert_eq!(
    call_tcp(&mut conn, &mut buf, &[b"AUTH", b"default", b""])
      .await
      .unwrap(),
    b"+OK\r\n"
  );
  let org = OrgId::new(1);
  let before = cdc.revoke_status(org);
  assert_eq!(before.committed_ts, Tso::ZERO);
  assert!(
    before.complete,
    "a synced org without revocation is complete"
  );

  let revoke_ts = Tso::new(500);
  assert_eq!(
    cdc
      .apply_cdc_change(&org_change(org, true, revoke_ts))
      .unwrap(),
    1
  );
  let after = cdc.revoke_status(org);
  assert_eq!(after.committed_ts, revoke_ts);
  assert_eq!(after.disconnected_ts, revoke_ts);
  assert!(after.complete);

  // A reconnect gap hides whether a newer commit was missed; the status must
  // not claim full delivery until the org reloads its ACL state again.
  cdc.mark_resync();
  let gap = cdc.revoke_status(org);
  assert!(!gap.complete, "an open reconnect gap is never complete");
  assert_eq!(gap.committed_ts, revoke_ts);

  let mut fresh = dial(addr).await;
  let mut fresh_buf = Vec::new();
  assert_eq!(
    call_tcp(&mut fresh, &mut fresh_buf, &[b"AUTH", b"default", b""])
      .await
      .unwrap(),
    b"+OK\r\n"
  );
  assert!(
    cdc.revoke_status(org).complete,
    "a fresh sync re-confirms the org after the gap"
  );

  // A late older revocation never rolls the progress backwards.
  assert_eq!(
    cdc
      .apply_cdc_change(&org_change(org, true, Tso::new(100)))
      .unwrap(),
    1
  );
  let late = cdc.revoke_status(org);
  assert_eq!(late.committed_ts, revoke_ts);
  assert_eq!(late.disconnected_ts, revoke_ts);
  stop.trigger();
}

#[hio::test]
async fn reconnect_gap_revalidates_active_and_subscribed_sessions() {
  let cluster = cluster::new_cluster();
  let (addr_a, stop_a, _cdc_a) = spawn_peer_node(&cluster, 1);
  let (addr_b, stop_b, cdc_b) = spawn_peer_node(&cluster, 2);
  let mut admin = dial(addr_a).await;
  let mut admin_buf = Vec::new();
  assert_eq!(
    call_tcp(&mut admin, &mut admin_buf, &[b"AUTH", b"default", b""])
      .await
      .unwrap(),
    b"+OK\r\n"
  );
  for user in ["gap$del", "gap$keep", "gap$sub"] {
    assert_eq!(
      call_tcp(
        &mut admin,
        &mut admin_buf,
        &[
          b"ACL",
          b"SETUSER",
          user.as_bytes(),
          b"reset",
          b"on",
          b">pw",
          b"~*",
          b"&*",
          b"+@all",
        ],
      )
      .await
      .unwrap(),
      b"+OK\r\n"
    );
  }

  let mut keep = dial(addr_b).await;
  let mut keep_buf = Vec::new();
  assert_eq!(
    call_tcp(&mut keep, &mut keep_buf, &[b"AUTH", b"gap$keep", b"pw"],)
      .await
      .unwrap(),
    b"+OK\r\n"
  );
  let mut del = dial(addr_b).await;
  let mut del_buf = Vec::new();
  assert_eq!(
    call_tcp(&mut del, &mut del_buf, &[b"AUTH", b"gap$del", b"pw"])
      .await
      .unwrap(),
    b"+OK\r\n"
  );
  let mut sub = dial(addr_b).await;
  let mut sub_buf = Vec::new();
  assert_eq!(
    call_tcp(&mut sub, &mut sub_buf, &[b"AUTH", b"gap$sub", b"pw"])
      .await
      .unwrap(),
    b"+OK\r\n"
  );
  let subscribed = call_tcp(&mut sub, &mut sub_buf, &[b"SUBSCRIBE", b"ch"])
    .await
    .unwrap();
  assert!(
    subscribed.starts_with(b"*3\r\n"),
    "subscribe reply: {:?}",
    String::from_utf8_lossy(&subscribed)
  );

  assert_eq!(
    call_tcp(
      &mut admin,
      &mut admin_buf,
      &[b"ACL", b"DELUSER", b"gap$del"]
    )
    .await
    .unwrap(),
    b":1\r\n"
  );
  assert_eq!(
    call_tcp(
      &mut admin,
      &mut admin_buf,
      &[b"ACL", b"DELUSER", b"gap$sub"]
    )
    .await
    .unwrap(),
    b":1\r\n"
  );
  // The feed reconnect hides both deletions from node B until it re-confirms.
  cdc_b.mark_resync();

  // A still-valid active login reloads its policy and keeps serving.
  let pong = call_tcp(&mut keep, &mut keep_buf, &[b"PING"])
    .await
    .expect("valid session survives a gap");
  assert_eq!(decode_one(&pong), RespFrame::Simple(b"PONG"));

  for (name, stream, buf) in [
    ("active", &mut del, &mut del_buf),
    ("subscribed", &mut sub, &mut sub_buf),
  ] {
    let mut closed = false;
    for _ in 0..100 {
      if call_tcp(stream, buf, &[b"PING"]).await.is_err() {
        closed = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(closed, "a deleted {name} session must not survive the gap");
  }
  stop_a.trigger();
  stop_b.trigger();
}

#[hio::test]
async fn suspended_org_disconnects_an_outbound_replica() {
  let cluster = cluster::new_cluster();
  let (addr, stop, cdc) = spawn_peer_node(&cluster, 1);
  let mut replica = dial(addr).await;
  let mut replica_buf = Vec::new();
  assert_eq!(
    call_tcp(&mut replica, &mut replica_buf, &[b"AUTH", b"default", b""],)
      .await
      .unwrap(),
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(
      &mut replica,
      &mut replica_buf,
      &[b"REPLCONF", b"listening-port", b"6380"],
    )
    .await
    .unwrap(),
    b"+OK\r\n"
  );
  let psync = call_tcp(&mut replica, &mut replica_buf, &[b"PSYNC", b"?", b"-1"])
    .await
    .unwrap();
  assert!(
    psync.starts_with(b"+FULLRESYNC"),
    "full resync reply: {:?}",
    String::from_utf8_lossy(&psync)
  );

  assert_eq!(
    cdc
      .apply_cdc_change(&org_change(OrgId::new(1), true, Tso::new(u64::MAX)))
      .unwrap(),
    1
  );
  // Drain the snapshot body until the suspended replica transport closes.
  let closed = timeout(Duration::from_secs(5), async {
    loop {
      let (result, _) = replica.read(vec![0_u8; 8192]).await;
      if !matches!(result, Ok(cnt) if cnt > 0) {
        return;
      }
    }
  })
  .await;
  assert!(
    closed.is_ok(),
    "an outbound replica survived organization suspension"
  );
  stop.trigger();
}
