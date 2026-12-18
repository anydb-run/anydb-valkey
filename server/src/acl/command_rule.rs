//! One command-category or command-name ACL rule.

use anydb_valkey_proto::AclCatFlags;

/// Command surface one rule covers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum CommandTarget {
  /// Every command of one category.
  Category(AclCatFlags),
  /// One command, optionally narrowed to one subcommand.
  Command {
    /// Upper-case command name.
    name: Vec<u8>,
    /// Upper-case subcommand when the rule uses `cmd|sub`.
    sub: Option<Vec<u8>>,
  },
  /// One first argument of an otherwise disabled command.
  FirstArg {
    /// Upper-case command name.
    name: Vec<u8>,
    /// Upper-case first argument.
    arg: Vec<u8>,
  },
}

/// One command-category or command-name rule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CommandRule {
  /// Command surface the rule covers.
  pub(super) target: CommandTarget,
  /// Whether a matching invocation is allowed.
  pub(super) allow: bool,
}

impl CommandRule {
  /// Whether this rule matches one invocation.
  pub(super) fn matches(
    &self,
    name: &[u8],
    sub: Option<&[u8]>,
    categories: AclCatFlags,
    first_arg: Option<&[u8]>,
  ) -> bool {
    match &self.target {
      CommandTarget::Category(category) => categories.contains(*category),
      CommandTarget::Command {
        name: rule_name,
        sub: rule_sub,
      } => {
        if !name.eq_ignore_ascii_case(rule_name) {
          return false;
        }
        match rule_sub {
          None => true,
          Some(rule_sub) => sub.is_some_and(|sub| sub.eq_ignore_ascii_case(rule_sub)),
        }
      }
      CommandTarget::FirstArg {
        name: rule_name,
        arg,
      } => {
        name.eq_ignore_ascii_case(rule_name)
          && first_arg.is_some_and(|first_arg| arg.eq_ignore_ascii_case(first_arg))
      }
    }
  }
}
