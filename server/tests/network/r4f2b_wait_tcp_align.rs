//! TCP pipelined batch and real replica-disconnect regression for `WAIT`/`WAITAOF`.

use core::time::Duration;
use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
};

use anydb_base::{EngineKind, Tso};
use anydb_cdc::{CdcChange, CdcPipeline, PipelineCfg};
use anydb_kv_mock::MockCluster;
use anydb_net::{CoreCfg, CoreServer, ListenerCfg, NetListener, Shutdown};
use hio::{
  Either,
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  current_net_core, spawn_local,
  tcp::TcpStream,
  time::sleep,
  yield_now,
};

use crate::support::{
  cluster::{attach, new_cluster},
  command::encode_str,
  peer::recv_frame,
  snapshot::cluster_auth_nopass,
};

const NODE_ID: u32 = 1;
const CORE_ID: u32 = 0;

type TapFn = Box<dyn Fn(&[CdcChange], u64) -> anydb_base::Result<usize>>;

async fn tcp_send(io: &mut TcpStream, raw: &[u8]) -> io::Result<()> {
  io.write_all(raw.to_vec())
    .await
    .0
    .map_err(io::Error::from)?;
  io.flush().await.map_err(io::Error::from)
}

async fn read_more(io: &mut TcpStream, buf: &mut Vec<u8>) -> io::Result<()> {
  let (res, chunk) = io.read(vec![0_u8; 8192]).await;
  let cnt = res.map_err(io::Error::from)?;
  if cnt == 0 {
    return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
  }
  buf.extend_from_slice(&chunk[..cnt]);
  Ok(())
}

async fn read_line(io: &mut TcpStream, buf: &mut Vec<u8>) -> io::Result<Vec<u8>> {
  loop {
    if let Some(pos) = buf.windows(2).position(|pair| pair == b"\r\n") {
      let line = buf[..pos].to_vec();
      buf.drain(..pos + 2);
      return Ok(line);
    }
    read_more(io, buf).await?;
  }
}

async fn consume_eof_snapshot(rep_io: &mut TcpStream, buf: &mut Vec<u8>) -> io::Result<u64> {
  let fullsync = read_line(rep_io, buf).await?;
  let line = String::from_utf8(fullsync).map_err(io::Error::other)?;
  let start = line
    .split_whitespace()
    .nth(2)
    .ok_or_else(|| io::Error::other("missing FULLRESYNC offset"))?
    .parse::<u64>()
    .map_err(io::Error::other)?;
  let eof_line = read_line(rep_io, buf).await?;
  let marker = eof_line
    .strip_prefix(b"$EOF:")
    .ok_or_else(|| io::Error::other("missing $EOF header"))?
    .to_vec();
  loop {
    if let Some(pos) = buf
      .windows(marker.len())
      .position(|win| win == marker.as_slice())
    {
      buf.drain(..pos + marker.len());
      let streamed = buf.len() as u64;
      buf.clear();
      return Ok(start.saturating_add(streamed));
    }
    read_more(rep_io, buf).await?;
  }
}

async fn drain_rep_offset(rep_io: &mut TcpStream, mut offset: u64) -> u64 {
  loop {
    yield_now().await;
    let deadline = sleep(Duration::from_millis(10));
    let chunk_buf = vec![0_u8; 4096];
    let recv = rep_io.read(chunk_buf);
    match hio::select(recv, deadline).await {
      Either::Left((Ok(cnt), returned)) if cnt > 0 => {
        offset = offset.saturating_add(cnt as u64);
        let _ = &returned[..cnt];
      }
      Either::Left(_) | Either::Right(()) => return offset,
    }
  }
}

async fn pump_cdc(pipeline: &mut CdcPipeline<MockCluster>, tap: &TapFn) {
  loop {
    let batch = pipeline.poll().await.expect("poll");
    let done = batch.is_empty();
    tap(&batch.change_li, batch.resolved_ts.get()).expect("tap");
    if done {
      break;
    }
  }
}

async fn connect_tcp_replica(
  addr: SocketAddr,
  client_io: &mut TcpStream,
  client_buf: &mut Vec<u8>,
  pipeline: &mut CdcPipeline<MockCluster>,
  tap: &TapFn,
  seed_key: &str,
) -> (TcpStream, u64) {
  let mut rep_io = TcpStream::connect(current_net_core(), addr)
    .await
    .expect("connect replica");
  let mut rep_buf = Vec::new();
  tcp_send(
    &mut rep_io,
    &encode_str(&["REPLCONF", "listening-port", "6380"]),
  )
  .await
  .expect("replconf port");
  assert_eq!(
    recv_frame(&mut rep_io, &mut rep_buf).await.expect("ok"),
    b"+OK\r\n"
  );
  tcp_send(&mut rep_io, &encode_str(&["REPLCONF", "capa", "eof"]))
    .await
    .expect("replconf capa");
  assert_eq!(
    recv_frame(&mut rep_io, &mut rep_buf).await.expect("ok"),
    b"+OK\r\n"
  );
  tcp_send(&mut rep_io, &encode_str(&["PSYNC", "?", "-1"]))
    .await
    .expect("psync");
  yield_now().await;

  tcp_send(client_io, &encode_str(&["SET", seed_key, "seed"]))
    .await
    .expect("seed write");
  assert_eq!(
    recv_frame(client_io, client_buf).await.expect("seed reply"),
    b"+OK\r\n"
  );
  pump_cdc(pipeline, tap).await;
  let start = consume_eof_snapshot(&mut rep_io, &mut rep_buf)
    .await
    .expect("consume snapshot");
  let offset = drain_rep_offset(&mut rep_io, start).await;
  (rep_io, offset)
}

#[hio::test]
async fn tcp_pipeline_batch_and_replica_disconnect_drop_ack_count() {
  let cluster = new_cluster();
  let codec = cluster.codec("valkey").expect("valkey codec");
  let server = attach(
    &cluster,
    cluster_auth_nopass(&cluster, NODE_ID, CORE_ID),
    "valkey",
  );
  let tap: TapFn = Box::new(server.outbound_tap());
  let mut pipeline = CdcPipeline::new(
    cluster,
    codec,
    PipelineCfg::new(EngineKind::Valkey, Tso::ZERO),
  );

  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .expect("bind tcp");
  let addr = listener.tcp_addr().expect("tcp addr");
  let stop = Shutdown::new();
  let hook = server.hook();
  let core = CoreServer::build(listener, server, hook, CoreCfg::default(), stop.clone())
    .expect("core server");
  spawn_local(async move {
    let _ = core.run().await;
  });

  let mut client_io = TcpStream::connect(current_net_core(), addr)
    .await
    .expect("connect client");
  let mut client_buf = Vec::new();

  let (mut rep_io, mut rep_off) = connect_tcp_replica(
    addr,
    &mut client_io,
    &mut client_buf,
    &mut pipeline,
    &tap,
    "tcp:seed1",
  )
  .await;
  tcp_send(
    &mut rep_io,
    &encode_str(&["REPLCONF", "ACK", &rep_off.to_string()]),
  )
  .await
  .expect("ack seed1");
  yield_now().await;

  // Send a pipelined batch while projection is frozen.
  let mut batch_cmd = Vec::new();
  batch_cmd.extend_from_slice(&encode_str(&["SET", "tcp:p1", "v1"]));
  batch_cmd.extend_from_slice(&encode_str(&["LPUSH", "tcp:plist", "a", "b"]));
  tcp_send(&mut client_io, &batch_cmd)
    .await
    .expect("send batch");
  assert_eq!(
    recv_frame(&mut client_io, &mut client_buf)
      .await
      .expect("set"),
    b"+OK\r\n"
  );
  assert_eq!(
    recv_frame(&mut client_io, &mut client_buf)
      .await
      .expect("lpush"),
    b":2\r\n"
  );

  tcp_send(&mut client_io, &encode_str(&["WAIT", "1", "25"]))
    .await
    .expect("wait");
  assert_eq!(
    recv_frame(&mut client_io, &mut client_buf)
      .await
      .expect("wait"),
    b":0\r\n"
  );
  tcp_send(&mut client_io, &encode_str(&["WAITAOF", "0", "1", "25"]))
    .await
    .expect("waitaof");
  assert_eq!(
    recv_frame(&mut client_io, &mut client_buf)
      .await
      .expect("waitaof"),
    b"*2\r\n:1\r\n:0\r\n"
  );

  // Resume projection, disconnect replica before ACKing new end offset.
  pump_cdc(&mut pipeline, &tap).await;
  rep_off = drain_rep_offset(&mut rep_io, rep_off).await;
  assert!(rep_off > 0);
  drop(rep_io);
  sleep(Duration::from_millis(15)).await;

  tcp_send(&mut client_io, &encode_str(&["WAIT", "1", "25"]))
    .await
    .expect("wait after drop");
  assert_eq!(
    recv_frame(&mut client_io, &mut client_buf)
      .await
      .expect("wait"),
    b":0\r\n"
  );

  // Reconnect replica 2, pump new write, then disconnect while WAIT/WAITAOF are parked.
  let (mut rep_io2, rep_off2) = connect_tcp_replica(
    addr,
    &mut client_io,
    &mut client_buf,
    &mut pipeline,
    &tap,
    "tcp:seed2",
  )
  .await;
  tcp_send(
    &mut rep_io2,
    &encode_str(&["REPLCONF", "ACK", &rep_off2.to_string()]),
  )
  .await
  .expect("ack seed2");
  tcp_send(&mut client_io, &encode_str(&["SET", "tcp:park", "val"]))
    .await
    .expect("park write");
  assert_eq!(
    recv_frame(&mut client_io, &mut client_buf)
      .await
      .expect("set"),
    b"+OK\r\n"
  );
  pump_cdc(&mut pipeline, &tap).await;

  spawn_local(async move {
    sleep(Duration::from_millis(15)).await;
    drop(rep_io2);
  });
  tcp_send(&mut client_io, &encode_str(&["WAIT", "1", "50"]))
    .await
    .expect("parked wait");
  assert_eq!(
    recv_frame(&mut client_io, &mut client_buf)
      .await
      .expect("wait"),
    b":0\r\n"
  );
  tcp_send(&mut client_io, &encode_str(&["WAITAOF", "0", "1", "50"]))
    .await
    .expect("parked waitaof");
  assert_eq!(
    recv_frame(&mut client_io, &mut client_buf)
      .await
      .expect("waitaof"),
    b"*2\r\n:1\r\n:0\r\n"
  );

  stop.trigger();
}
