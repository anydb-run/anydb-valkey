//! Wire `CLIENT ID` layout and high-node cancel routing.

use std::time::Instant;

use anydb_base::{TimeoutBudget, strinc};
use anydb_catalog::{CancelAuth, CancelReason, CancelSignal, cancel_signal_prefix};
use anydb_kv::{KvClient, ReadMode, ScanReq};
use anydb_kv_mock::MockCluster;
use anydb_valkey_proto::RespFrame;
use anydb_valkey_server::meta_codec::{
  CLIENT_SEQ_MASK, client_core_id, client_node_id, make_client_id,
};
use hio::{current_net_core, tcp::TcpStream};

use crate::support::{
  change::put_change,
  cluster,
  peer::{call_tcp, decode_one, spawn_peer_node},
};

/// Every field of the 32/8/23 layout round-trips without truncation.
#[test]
fn client_id_layout_keeps_the_full_node_and_core() {
  let case_li = [
    (0_u64, 0_u32, 1_u64),
    (u64::from(u32::MAX), 255, (1_u64 << 23) - 1),
    (1_u64 << 20, 7, 12_345),
    (0x1234_5678, 3, 42),
  ];
  for (node_id, core_id, seq) in case_li {
    let client_id = make_client_id(node_id, core_id, seq);
    assert_eq!(client_id >> 63, 0, "bit 63 must stay clear");
    assert_eq!(client_node_id(client_id), node_id);
    assert_eq!(client_core_id(client_id), core_id);
    assert_eq!(
      client_id & CLIENT_SEQ_MASK,
      seq & CLIENT_SEQ_MASK,
      "the low 23 bits carry the per-core sequence"
    );
  }
  assert_ne!(make_client_id(0, 0, 0), 0, "the zero id is reserved");
}

/// Scans every catalog cancel-signal row addressed to `node_id`.
async fn scan_cancel(cluster: &MockCluster, node_id: u64) -> Vec<(Vec<u8>, Vec<u8>)> {
  let client = cluster::data_client(cluster, "valkey");
  let ts = match client.tso().await {
    Ok(ts) => ts,
    Err(_) => panic!("cancel tso"),
  };
  let begin = cancel_signal_prefix(node_id);
  let end = match strinc(&begin) {
    Some(end) => end,
    None => panic!("cancel prefix overflow"),
  };
  client
    .scan(ScanReq {
      begin,
      end,
      limit: 64,
      ts,
      mode: ReadMode::Leader,
      busy_threshold_ms: 0,
      not_fill_cache: false,
      request_source: "client_id_codec".into(),
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
    })
    .await
    .expect("scan cancel")
}

#[hio::test]
async fn high_node_client_kill_reaches_the_exact_peer() {
  let cluster = cluster::new_cluster();
  let node_a = u64::from(u32::MAX);
  let node_b = 1_u64 << 20;
  let (addr_a, stop_a, _cdc_a) = spawn_peer_node(&cluster, node_a);
  let (addr_b, stop_b, cdc_b) = spawn_peer_node(&cluster, node_b);

  let mut victim = match TcpStream::connect(current_net_core(), addr_b).await {
    Ok(stream) => stream,
    Err(_) => panic!("dial victim"),
  };
  let mut victim_buf = Vec::new();
  let id_out = call_tcp(&mut victim, &mut victim_buf, &[b"CLIENT", b"ID"])
    .await
    .expect("client id");
  let RespFrame::Integer(client_id) = decode_one(&id_out) else {
    panic!("CLIENT ID must return an integer");
  };
  let client_id = u64::try_from(client_id).expect("non-negative client id");
  assert_eq!(client_node_id(client_id), node_b);

  let mut killer = match TcpStream::connect(current_net_core(), addr_a).await {
    Ok(stream) => stream,
    Err(_) => panic!("dial killer"),
  };
  let mut killer_buf = Vec::new();
  let kill_out = call_tcp(
    &mut killer,
    &mut killer_buf,
    &[b"CLIENT", b"KILL", b"ID", client_id.to_string().as_bytes()],
  )
  .await
  .expect("client kill");
  assert_eq!(decode_one(&kill_out), RespFrame::Integer(1));

  let row_li = scan_cancel(&cluster, node_b).await;
  let (key, value) = row_li.into_iter().next().expect("cancel signal row");
  let signal = CancelSignal::decode(&value).expect("cancel signal value");
  assert_eq!(signal.auth, CancelAuth::Trusted);
  assert_eq!(signal.reason, CancelReason::Terminate);
  assert_eq!(u64::from(signal.pid), client_id & u64::from(u32::MAX));
  // The row addresses node B only; node A never consumes its own signal.
  assert_eq!(
    cdc_b
      .apply_cdc_change(&put_change(key.clone(), value.clone()))
      .expect("cancel signal apply"),
    1
  );
  assert!(
    call_tcp(&mut victim, &mut victim_buf, &[b"PING"])
      .await
      .is_err(),
    "the victim on the high-bit node must be disconnected"
  );

  stop_a.trigger();
  stop_b.trigger();
}
