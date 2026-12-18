//! Change feed fixtures for logical database rotation.

use std::time::Instant;

use anydb_base::{OrgId, TimeoutBudget, Tso};
use anydb_cdc::CdcChange;
use anydb_engine_spi::{CdcOrigin, ChangeOp};
use anydb_kv::{KvClient, ReadMode, ScanReq};
use anydb_kv_mock::MockCluster;
use anydb_valkey_server::meta_codec::db_map_range;

use super::cluster;

pub fn put_change(key: Vec<u8>, value: Vec<u8>) -> CdcChange {
  CdcChange {
    op: ChangeOp::Put,
    key,
    value: Some(value),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts: Tso::ZERO,
    origin: CdcOrigin::Local,
  }
}

pub async fn scan_db_map(cluster: &MockCluster) -> Vec<(Vec<u8>, Vec<u8>)> {
  let client = cluster::data_client(cluster, "valkey");
  let ts = client.tso().await.expect("db map tso");
  let (begin, end) = db_map_range(OrgId::new(1));
  let mut cursor = begin;
  let mut out = Vec::new();
  loop {
    let page = client
      .scan(ScanReq {
        begin: cursor.clone(),
        end: end.clone(),
        limit: 64,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: false,
        request_source: "test_db_map".into(),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await
      .expect("db map scan");
    let page_len = page.len();
    if let Some((last, _)) = page.last() {
      cursor = last.clone();
      cursor.push(0);
    }
    out.extend(page);
    if page_len < 64 {
      break;
    }
  }
  out
}
