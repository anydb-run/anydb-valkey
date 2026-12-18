use anydb_admin_proto::{
  ADMIN_COMMAND_LI, AdminEffect, AdminOp, DirectoryOp, GroupOp, UsageGapOp, UserDirectoryOp,
  admin_command,
};

#[test]
fn wire_names_are_unique_ignoring_case() {
  for (idx, command) in ADMIN_COMMAND_LI.iter().enumerate() {
    assert!(!command.name.is_empty());
    for other in &ADMIN_COMMAND_LI[idx + 1..] {
      assert!(
        !command.name.eq_ignore_ascii_case(other.name),
        "duplicate management command name: {}",
        command.name
      );
    }
  }
}

#[test]
fn lookup_is_case_insensitive_and_rejects_unknown_names() {
  for command in &ADMIN_COMMAND_LI {
    let upper = command.name.as_bytes().to_ascii_uppercase();
    let lower = command.name.as_bytes().to_ascii_lowercase();
    assert_eq!(admin_command(&upper), Some(command));
    assert_eq!(admin_command(&lower), Some(command));
    assert_eq!(admin_command(command.name.as_bytes()), Some(command));
  }
  assert_eq!(admin_command(b"ANYDB.UNKNOWN"), None);
  assert_eq!(admin_command(b"ANYDB.ORG.ENSURE.EXTRA"), None);
  assert_eq!(admin_command(b"ANYDB.USAGE.DB"), None);
  assert_eq!(admin_command(b"ANYDB.USAGE.USER"), None);
  assert_eq!(admin_command(b""), None);
}

#[test]
fn entries_and_effects_match_the_protocol_contract() {
  let ops: Vec<_> = ADMIN_COMMAND_LI.iter().map(|command| command.op).collect();
  for op in [
    DirectoryOp::OrgEnsure,
    DirectoryOp::OrgStop,
    DirectoryOp::OrgResume,
    DirectoryOp::OrgGet,
    DirectoryOp::DbCreate,
    DirectoryOp::DbGet,
  ] {
    let want = AdminOp::Directory(op);
    assert_eq!(ops.iter().filter(|&&seen| seen == want).count(), 1);
  }
  for op in [
    UserDirectoryOp::UserCreate,
    UserDirectoryOp::UserBind,
    UserDirectoryOp::UserRotate,
    UserDirectoryOp::UserStop,
    UserDirectoryOp::UserResume,
    UserDirectoryOp::DbGrant,
    UserDirectoryOp::DbRevoke,
  ] {
    let want = AdminOp::User(op);
    assert_eq!(ops.iter().filter(|&&seen| seen == want).count(), 1);
  }
  for op in [GroupOp::Add, GroupOp::Remove] {
    let want = AdminOp::Group(op);
    assert_eq!(ops.iter().filter(|&&seen| seen == want).count(), 1);
  }
  let want = AdminOp::UsageGap(UsageGapOp::Recover);
  assert_eq!(ops.iter().filter(|&&seen| seen == want).count(), 1);
}

#[test]
fn group_commands_are_management_writes() {
  for (name, op) in [
    ("ANYDB.GROUP.ADD", GroupOp::Add),
    ("ANYDB.GROUP.REMOVE", GroupOp::Remove),
  ] {
    let command = admin_command(name.as_bytes()).expect("group command");
    assert_eq!(command.op, AdminOp::Group(op));
    assert_eq!(command.effect, AdminEffect::Write);
  }
}
