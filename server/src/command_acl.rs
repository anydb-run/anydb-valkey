//! Authentication gate, command ACL enforcement and error-frame sanitizing.
//!
//! Every command passes [`access`] before it reaches a handler. Unauthenticated
//! sessions whose deployment default user carries a verifier can only run
//! `AUTH`, `QUIT` or `HELLO ... AUTH`; authenticated sessions have their command
//! rule and subcommand rule evaluated against the compiled [`AclPolicy`].

use anydb_valkey_proto::{
  CoreCmd, ErrReply, Error as ProtoError, put_err_msg, put_err_reply, put_noperm,
};
use hio_buf::LocalBufMut;

use crate::{acl::DenyReason, error::Result, session::ValkeySession};

/// Verdict of the pre-dispatch authentication gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Access {
  /// The command may run.
  Allow,
  /// The session must authenticate first.
  NoAuth,
}

/// Evaluates the authentication gate of one invocation.
///
/// Authorization is deliberately not decided here. The unified
/// [`crate::acl::AclPolicy::check`] runs later and evaluates the database,
/// command, key and channel dimensions in one selector pass, so the diagnostic
/// priority cannot be reordered by a command-only pre-check.
pub(crate) fn access(session: &ValkeySession, name: &[u8], core: Option<&CoreCmd<'_>>) -> Access {
  let auth_cmd = name.eq_ignore_ascii_case(b"AUTH");
  let hello_auth = matches!(core, Some(CoreCmd::Hello(arg)) if arg.auth.is_some());
  if session.identity.is_none() && session.auth_required && !auth_cmd && !hello_auth {
    return Access::NoAuth;
  }
  Access::Allow
}

/// Whether `raw` is a non-empty login token without ASCII control bytes.
pub(crate) fn valid_login_text(raw: &[u8]) -> bool {
  !raw.is_empty() && !raw.iter().any(u8::is_ascii_control)
}

/// Copies one error body while replacing control bytes, so a malformed command
/// name can never inject CRLF or another frame.
pub(crate) fn sanitize_reply_text(raw: &[u8]) -> Vec<u8> {
  raw
    .iter()
    .map(|&byte| if byte.is_ascii_control() { b'?' } else { byte })
    .collect()
}

/// Writes `-NOPERM this user has no permissions to run the '<name>' command`.
pub(crate) fn put_noperm_reply(out: &mut LocalBufMut, name: &[u8]) -> Result<()> {
  let name = sanitize_reply_text(name);
  let mut msg = Vec::with_capacity(name.len() + 48);
  msg.extend_from_slice(b"this user has no permissions to run the '");
  msg.extend_from_slice(&name);
  msg.extend_from_slice(b"' command");
  put_noperm(out, &msg)?;
  Ok(())
}

/// Writes the RESP denial of one ACL-evaluated command invocation.
pub(crate) fn put_deny_reply(out: &mut LocalBufMut, name: &[u8], reason: DenyReason) -> Result<()> {
  match reason {
    DenyReason::Command => put_noperm_reply(out, name),
    DenyReason::Key => {
      put_noperm(
        out,
        b"this user has no permissions to access one of the keys used as arguments",
      )?;
      Ok(())
    }
    DenyReason::Channel => {
      put_noperm(
        out,
        b"this user has no permissions to access one of the channels used as arguments",
      )?;
      Ok(())
    }
    DenyReason::Db => {
      put_noperm(
        out,
        b"this user has no permissions to access one of the databases used as arguments",
      )?;
      Ok(())
    }
    // `Auth` is only recorded in `ACL LOG` and never returned by the policy
    // check, so a defensive command denial is the closest RESP error.
    DenyReason::Auth => put_noperm_reply(out, name),
  }
}

/// Writes the RESP error of one malformed core command.
pub(crate) fn put_parse_error(out: &mut LocalBufMut, name: &[u8], err: &ProtoError) -> Result<()> {
  match err {
    ProtoError::ProtoVersion => put_err_reply(out, ErrReply::NoProto)?,
    ProtoError::Arity => {
      let name = sanitize_reply_text(name);
      let mut msg = Vec::with_capacity(name.len() + 40);
      msg.extend_from_slice(b"wrong number of arguments for '");
      msg.extend_from_slice(&name);
      msg.extend_from_slice(b"' command");
      put_err_msg(out, &msg)?;
    }
    ProtoError::Inline | ProtoError::InlineTooLong => {
      put_err_msg(out, b"Protocol error")?;
    }
    _ => put_err_msg(out, b"syntax error")?,
  }
  Ok(())
}
