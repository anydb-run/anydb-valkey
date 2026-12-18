//! Zero-copy slicing of the core Valkey command frames.

use anydb_valkey_proto::{
  AuthArg, AuthPair, CmdArg, CmdArgLi, CommandArg, CoreCmd, Error, HelloArg, InfoArg, PingArg,
  RespDecoder, RespFrame, RespVersion, SelectArg, SelectDb, SubArg,
};

fn with_core(line: &[u8], check: impl FnOnce(CoreCmd<'_>)) {
  let cmd = CmdArgLi::from_inline(line).unwrap();
  check(cmd.parse_core().unwrap());
}

#[test]
fn hello_parses_version_auth_and_name() {
  with_core(b"HELLO 3 AUTH alice secret SETNAME conn1", |cmd| {
    assert_eq!(
      cmd,
      CoreCmd::Hello(HelloArg {
        version: Some(RespVersion::Resp3),
        auth: Some(AuthPair {
          user: b"alice",
          pass: b"secret",
        }),
        setname: Some(b"conn1"),
      })
    );
  });
  with_core(b"hello 2", |cmd| {
    assert_eq!(
      cmd,
      CoreCmd::Hello(HelloArg {
        version: Some(RespVersion::Resp2),
        auth: None,
        setname: None,
      })
    );
  });
  with_core(b"HELLO", |cmd| {
    assert_eq!(
      cmd,
      CoreCmd::Hello(HelloArg {
        version: None,
        auth: None,
        setname: None,
      })
    );
  });
}

#[test]
fn hello_rejects_bad_option() {
  let cmd = CmdArgLi::from_inline(b"HELLO 4").unwrap();
  assert!(matches!(cmd.parse_core(), Err(Error::ProtoVersion)));

  let cmd = CmdArgLi::from_inline(b"HELLO two").unwrap();
  assert!(matches!(cmd.parse_core(), Err(Error::Integer)));

  let cmd = CmdArgLi::from_inline(b"HELLO 3 AUTH only").unwrap();
  assert!(matches!(cmd.parse_core(), Err(Error::Arity)));

  let cmd = CmdArgLi::from_inline(b"HELLO 3 UNKNOWN").unwrap();
  assert!(matches!(cmd.parse_core(), Err(Error::Command)));
}

#[test]
fn hello_maps_decimal_versions_outside_two_and_three_to_noproto() {
  for line in [
    b"HELLO -1".as_slice(),
    b"HELLO 0",
    b"HELLO 4",
    b"HELLO 5000000000",
    b"HELLO 18446744073709551616",
  ] {
    let cmd = CmdArgLi::from_inline(line).unwrap();
    assert!(
      matches!(cmd.parse_core(), Err(Error::ProtoVersion)),
      "{}",
      String::from_utf8_lossy(line)
    );
  }
  for line in [
    b"HELLO two".as_slice(),
    b"HELLO 3x",
    b"HELLO +3",
    b"HELLO -",
  ] {
    let cmd = CmdArgLi::from_inline(line).unwrap();
    assert!(
      matches!(cmd.parse_core(), Err(Error::Integer)),
      "{}",
      String::from_utf8_lossy(line)
    );
  }
}

#[test]
fn hello_rejects_duplicate_auth_and_setname() {
  for line in [
    b"HELLO 3 AUTH alice secret AUTH bob hunter2".as_slice(),
    b"HELLO 3 SETNAME conn1 SETNAME conn2",
    b"HELLO 3 SETNAME conn1 AUTH alice secret SETNAME conn2",
  ] {
    let cmd = CmdArgLi::from_inline(line).unwrap();
    assert!(
      matches!(cmd.parse_core(), Err(Error::Command)),
      "{}",
      String::from_utf8_lossy(line)
    );
  }
}

#[test]
fn ping_and_auth_arity() {
  with_core(b"PING", |cmd| {
    assert_eq!(cmd, CoreCmd::Ping(PingArg { msg: None }));
  });
  with_core(b"PING hello", |cmd| {
    assert_eq!(
      cmd,
      CoreCmd::Ping(PingArg {
        msg: Some(b"hello"),
      })
    );
  });
  let cmd = CmdArgLi::from_inline(b"PING a b").unwrap();
  assert!(matches!(cmd.parse_core(), Err(Error::Arity)));

  with_core(b"AUTH secret", |cmd| {
    assert_eq!(
      cmd,
      CoreCmd::Auth(AuthArg {
        user: None,
        pass: b"secret",
      })
    );
  });
  with_core(b"AUTH alice secret", |cmd| {
    assert_eq!(
      cmd,
      CoreCmd::Auth(AuthArg {
        user: Some(b"alice"),
        pass: b"secret",
      })
    );
  });
  let cmd = CmdArgLi::from_inline(b"AUTH").unwrap();
  assert!(matches!(cmd.parse_core(), Err(Error::Arity)));
  let cmd = CmdArgLi::from_inline(b"AUTH a b c").unwrap();
  assert!(matches!(cmd.parse_core(), Err(Error::Arity)));
}

#[test]
fn acl_client_and_command_keep_their_tail() {
  with_core(b"ACL SETUSER alice on", |cmd| {
    let CoreCmd::Acl(SubArg { sub, arg_li }) = cmd else {
      panic!("expected ACL");
    };
    assert_eq!(sub, b"SETUSER");
    assert_eq!(arg_li.len(), 2);
    assert_eq!(arg_li[0].as_bytes(), b"alice");
    assert_eq!(arg_li[1].as_bytes(), b"on");
  });

  with_core(b"CLIENT SETNAME conn", |cmd| {
    assert!(matches!(
      cmd,
      CoreCmd::Client(SubArg {
        sub: b"SETNAME",
        ..
      })
    ));
  });

  with_core(b"COMMAND", |cmd| {
    assert_eq!(
      cmd,
      CoreCmd::Command(CommandArg {
        sub: None,
        arg_li: &[],
      })
    );
  });
  with_core(b"COMMAND DOCS GET", |cmd| {
    let CoreCmd::Command(CommandArg { sub, arg_li }) = cmd else {
      panic!("expected COMMAND");
    };
    assert_eq!(sub, Some(b"DOCS".as_slice()));
    assert_eq!(arg_li.len(), 1);
  });

  let cmd = CmdArgLi::from_inline(b"ACL").unwrap();
  assert!(matches!(cmd.parse_core(), Err(Error::Arity)));
  let cmd = CmdArgLi::from_inline(b"CLIENT").unwrap();
  assert!(matches!(cmd.parse_core(), Err(Error::Arity)));
}

#[test]
fn select_parses_the_full_sparse_index_range_for_the_runtime() {
  with_core(b"SELECT 0", |cmd| {
    assert_eq!(
      cmd,
      CoreCmd::Select(SelectArg {
        db: SelectDb::Index(0)
      })
    );
  });
  with_core(b"SELECT 9223372036854775807", |cmd| {
    assert_eq!(
      cmd,
      CoreCmd::Select(SelectArg {
        db: SelectDb::Index(i64::MAX as u64)
      })
    );
  });
  // The sparse database space covers the whole `u64` range, so the maximum
  // identifier is a valid index rather than an overflow.
  with_core(b"SELECT 18446744073709551615", |cmd| {
    assert_eq!(
      cmd,
      CoreCmd::Select(SelectArg {
        db: SelectDb::Index(u64::MAX)
      })
    );
  });
  // A negative integer is syntactically valid so the runtime answers
  // `-ERR DB index is out of range` instead of a protocol syntax error.
  for raw in [
    b"SELECT -1".as_slice(),
    b"SELECT -9223372036854775808".as_slice(),
  ] {
    with_core(raw, |cmd| {
      assert_eq!(
        cmd,
        CoreCmd::Select(SelectArg {
          db: SelectDb::OutOfRange
        })
      );
    });
  }
  for raw in [
    b"SELECT 18446744073709551616".as_slice(),
    b"SELECT +1".as_slice(),
    b"SELECT not-a-number".as_slice(),
    // `-0` is not a signed integer and a magnitude below `i64::MIN` does not
    // fit the signed wire range, so neither reaches the runtime as an index.
    b"SELECT -0".as_slice(),
    b"SELECT -9223372036854775809".as_slice(),
  ] {
    let cmd = CmdArgLi::from_inline(raw).unwrap();
    assert!(matches!(cmd.parse_core(), Err(Error::Integer)));
  }
  let cmd = CmdArgLi::from_inline(b"SELECT 1 2").unwrap();
  assert!(matches!(cmd.parse_core(), Err(Error::Arity)));
}

#[test]
fn info_keeps_every_section() {
  with_core(b"INFO server clients", |cmd| {
    let CoreCmd::Info(InfoArg { section_li }) = cmd else {
      panic!("expected INFO");
    };
    assert_eq!(section_li.len(), 2);
    assert_eq!(section_li[0].as_bytes(), b"server");
    assert_eq!(section_li[1].as_bytes(), b"clients");
  });

  with_core(b"INFO", |cmd| {
    assert_eq!(cmd, CoreCmd::Info(InfoArg { section_li: &[] }));
  });
}

#[test]
fn unknown_and_empty_command_map_to_other() {
  with_core(b"GET key", |cmd| assert_eq!(cmd, CoreCmd::Other));
  with_core(b"", |cmd| assert_eq!(cmd, CoreCmd::Other));
}

#[test]
fn command_name_is_ascii_case_insensitive() {
  with_core(b"ping", |cmd| {
    assert_eq!(cmd, CoreCmd::Ping(PingArg { msg: None }));
  });
  with_core(b"select 7", |cmd| {
    assert_eq!(
      cmd,
      CoreCmd::Select(SelectArg {
        db: SelectDb::Index(7)
      })
    );
  });
  with_core(b"info", |cmd| {
    assert_eq!(cmd, CoreCmd::Info(InfoArg { section_li: &[] }));
  });
}

#[test]
fn resp_array_slices_without_copying() {
  let raw = b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n";
  let mut decoder = RespDecoder::new(raw);
  let frame = decoder.next_frame().unwrap().unwrap();
  let cmd = CmdArgLi::from_frame(&frame).unwrap();
  assert_eq!(cmd.name(), Some(b"GET".as_slice()));
  assert_eq!(cmd.rest()[0].as_bytes(), b"key");
  assert!(matches!(cmd.arg_li()[0], CmdArg::Borrowed(_)));
  let base = raw.as_ptr() as usize;
  let ptr = cmd.arg_li()[1].as_bytes().as_ptr() as usize;
  assert!((base..base + raw.len()).contains(&ptr));
}

#[test]
fn non_array_request_is_rejected() {
  let frame = RespFrame::Simple(b"PING");
  assert!(matches!(CmdArgLi::from_frame(&frame), Err(Error::Command)));
  let frame = RespFrame::Array(None);
  assert!(matches!(CmdArgLi::from_frame(&frame), Err(Error::Command)));
  let frame = RespFrame::Array(Some(vec![RespFrame::Bulk(None)]));
  assert!(matches!(CmdArgLi::from_frame(&frame), Err(Error::Command)));
  let frame = RespFrame::Array(Some(vec![RespFrame::Integer(1)]));
  assert!(matches!(CmdArgLi::from_frame(&frame), Err(Error::Command)));
}
