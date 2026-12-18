//! Loopback TCP regression of the asynchronous `REPLICAOF` link loop.

use std::{cell::Cell, io, net::Ipv4Addr, rc::Rc};

use anydb_engine_spi::CdcOrigin;
use anydb_valkey_proto::{RespFrame, RespVersion, encode_vec};
use anydb_valkey_repl::{
  Error, ReplPos, ReplicaAction, ReplicaApply, ReplicaCfg, Result as ReplResult, replica_connect,
  replicaof_run, source_tag,
};
use hio::{
  buf::{AsyncReadRent, AsyncWriteRent, ReadRentExt, WriteRentExt},
  current_net_core,
  tcp::{TcpListener, TcpStream},
};
use hio_sync::AbortSource;

/// Encodes one command as a RESP2 bulk array.
fn command(arg_li: &[&[u8]]) -> Vec<u8> {
  let element_li = arg_li
    .iter()
    .map(|arg| RespFrame::Bulk(Some(*arg)))
    .collect();
  encode_vec(&RespFrame::Array(Some(element_li)), RespVersion::Resp2).unwrap()
}

/// Reads exactly the next frame and asserts it matches `expected`.
async fn recv_frame(stream: &mut TcpStream, expected: &[u8]) -> io::Result<()> {
  let (result, raw) = stream.read_exact(vec![0_u8; expected.len()]).await;
  result?;
  assert_eq!(raw, expected);
  Ok(())
}

/// Writes one raw frame and flushes it.
async fn send_raw(stream: &mut TcpStream, raw: &[u8]) -> io::Result<()> {
  let (result, _) = stream.write_all(raw.to_vec()).await;
  result?;
  stream.flush().await.map_err(io::Error::other)
}

/// Applier that aborts the run as soon as the streamed write arrives.
struct Collector {
  source: Rc<AbortSource>,
  advanced: Rc<Cell<u64>>,
}

impl ReplicaApply for Collector {
  async fn apply(&mut self, action: ReplicaAction) -> ReplResult<()> {
    if let ReplicaAction::Write(write) = action {
      assert_eq!(
        write.arg_li,
        vec![b"SET".to_vec(), b"k".to_vec(), b"v".to_vec()]
      );
      assert_eq!(write.origin, CdcOrigin::Replica(source_tag()));
      self.source.abort();
    }
    Ok(())
  }

  fn advance(&mut self, offset: u64) {
    self.advanced.set(offset);
  }
}

#[hio::test]
async fn replicaof_run_negotiates_over_tcp_and_applies_a_streamed_write() -> io::Result<()> {
  let listener = TcpListener::bind(current_net_core(), (Ipv4Addr::LOCALHOST, 0))?;
  let addr = listener.local_addr().map_err(io::Error::other)?;
  let source = Rc::new(AbortSource::new());
  let server_source = Rc::clone(&source);
  let server = async move {
    let (mut stream, _) = listener.accept().await?;
    recv_frame(&mut stream, &command(&[b"PING"])).await?;
    send_raw(&mut stream, b"+PONG\r\n").await?;
    recv_frame(
      &mut stream,
      &command(&[b"REPLCONF", b"listening-port", b"7000"]),
    )
    .await?;
    send_raw(&mut stream, b"+OK\r\n").await?;
    recv_frame(&mut stream, &command(&[b"REPLCONF", b"capa", b"eof"])).await?;
    send_raw(&mut stream, b"+OK\r\n").await?;
    recv_frame(&mut stream, &command(&[b"REPLCONF", b"capa", b"psync2"])).await?;
    send_raw(&mut stream, b"+OK\r\n").await?;
    recv_frame(&mut stream, &command(&[b"PSYNC", b"?", b"-1"])).await?;
    send_raw(&mut stream, b"+CONTINUE\r\n").await?;
    send_raw(&mut stream, &command(&[b"SET", b"k", b"v"])).await?;
    // Wait for the applier to abort and the client to close the link.
    let (result, _) = stream.read(vec![0_u8; 1]).await;
    result?;
    assert!(server_source.is_aborted());
    Ok(())
  };

  let token = source.token();
  let advanced = Rc::new(Cell::new(0_u64));
  let collector = Collector {
    source,
    advanced: Rc::clone(&advanced),
  };
  let cfg = ReplicaCfg::new(addr.ip().to_string(), addr.port(), 7000);
  let stream = replica_connect(&cfg, &token).await.expect("replica dial");
  let client = async move {
    let result = replicaof_run(cfg, stream, collector, &token).await;
    assert!(matches!(result, Err(Error::Canceled)));
    Ok::<(), io::Error>(())
  };
  let ((), ()) = hio::try_join(server, client).await?;
  // The streamed SET frame is the only data byte the link consumed, so the
  // checkpoint must advance to exactly its RESP length.
  assert_eq!(advanced.get(), command(&[b"SET", b"k", b"v"]).len() as u64);
  Ok(())
}

#[hio::test]
async fn replicaof_run_resumes_from_the_checkpoint_offset_plus_one() -> io::Result<()> {
  let listener = TcpListener::bind(current_net_core(), (Ipv4Addr::LOCALHOST, 0))?;
  let addr = listener.local_addr().map_err(io::Error::other)?;
  let source = Rc::new(AbortSource::new());
  let server_source = Rc::clone(&source);
  let repl_id = [b'a'; 40];
  let server = async move {
    let (mut stream, _) = listener.accept().await?;
    recv_frame(&mut stream, &command(&[b"PING"])).await?;
    send_raw(&mut stream, b"+PONG\r\n").await?;
    recv_frame(
      &mut stream,
      &command(&[b"REPLCONF", b"listening-port", b"7000"]),
    )
    .await?;
    send_raw(&mut stream, b"+OK\r\n").await?;
    recv_frame(&mut stream, &command(&[b"REPLCONF", b"capa", b"eof"])).await?;
    send_raw(&mut stream, b"+OK\r\n").await?;
    recv_frame(&mut stream, &command(&[b"REPLCONF", b"capa", b"psync2"])).await?;
    send_raw(&mut stream, b"+OK\r\n").await?;
    // A durable checkpoint stores the last applied offset, so the replica asks
    // for the next byte by adding one.
    recv_frame(&mut stream, &command(&[b"PSYNC", &repl_id, b"42"])).await?;
    send_raw(&mut stream, b"+CONTINUE\r\n").await?;
    send_raw(&mut stream, &command(&[b"SET", b"k", b"v"])).await?;
    let (result, _) = stream.read(vec![0_u8; 1]).await;
    result?;
    assert!(server_source.is_aborted());
    Ok(())
  };

  let checkpoint = ReplPos::new(repl_id, 41);
  let token = source.token();
  let advanced = Rc::new(Cell::new(0_u64));
  let collector = Collector {
    source,
    advanced: Rc::clone(&advanced),
  };
  let cfg = ReplicaCfg::new(addr.ip().to_string(), addr.port(), 7000).with_checkpoint(checkpoint);
  let stream = replica_connect(&cfg, &token).await.expect("replica dial");
  let client = async move {
    let result = replicaof_run(cfg, stream, collector, &token).await;
    assert!(matches!(result, Err(Error::Canceled)));
    Ok::<(), io::Error>(())
  };
  let ((), ()) = hio::try_join(server, client).await?;
  // The durable offset is the last processed position, so consuming the SET
  // frame moves it from 41 to 41 plus the RESP length of that frame.
  assert_eq!(
    advanced.get(),
    41 + command(&[b"SET", b"k", b"v"]).len() as u64
  );
  Ok(())
}

#[hio::test]
async fn replica_connect_returns_canceled_when_aborted_before_connect() -> io::Result<()> {
  let source = AbortSource::new();
  source.abort();
  let cfg = ReplicaCfg::new("127.0.0.1", 1, 7000);
  let token = source.token();
  let result = replica_connect(&cfg, &token).await;
  assert!(matches!(result, Err(Error::Canceled)));
  Ok(())
}
