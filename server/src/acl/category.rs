//! Command categories resolved from the static Valkey protocol catalogue.

use core::{cmp::Ordering, iter::once, str::from_utf8};

use anydb_admin_proto::{ADMIN_COMMAND_LI, AdminCommand, AdminEffect, admin_command};
use anydb_valkey_proto::{AclCatFlags, COMMAND_SPEC_TABLE, command_spec, command_spec_sub};

/// Native management commands have no upstream Valkey command spec.
fn admin_category(command: &AdminCommand) -> AclCatFlags {
  match command.effect {
    AdminEffect::Write => AclCatFlags::ADMIN
      .union(AclCatFlags::WRITE)
      .union(AclCatFlags::DANGEROUS),
    AdminEffect::Read => AclCatFlags::ADMIN.union(AclCatFlags::READ),
  }
}

/// ACL category of one system directory command name.
fn directory_category(name: &[u8]) -> Option<AclCatFlags> {
  let command = admin_command(name)?;
  Some(admin_category(command))
}

/// Categories one invocation belongs to.
///
/// A subcommand carries its own categories, so `ACL SETUSER` is checked against
/// the `ACL|SETUSER` row instead of the parent `ACL` row. A container without a
/// resolved subcommand unions every subcommand category.
#[must_use]
pub(crate) fn command_category_li(name: &[u8], sub: Option<&[u8]>) -> AclCatFlags {
  if let Some(sub) = sub
    && let Some(spec) = command_spec_sub(name, sub)
  {
    return spec.acl_cat;
  }
  if let Some(spec) = command_spec(name) {
    return spec.acl_cat;
  }
  directory_category(name)
    .or_else(|| container_acl_cat(name))
    .unwrap_or_default()
}

/// Union of the categories of every subcommand of one container.
fn container_acl_cat(name: &[u8]) -> Option<AclCatFlags> {
  let start = first_subcommand(name);
  let mut out = AclCatFlags::EMPTY;
  let mut found = false;
  for spec in &COMMAND_SPEC_TABLE[start..] {
    if !spec.name.starts_with_ci(name) || spec.name.get(name.len()) != Some(&b'|') {
      break;
    }
    out = out.union(spec.acl_cat);
    found = true;
  }
  found.then_some(out)
}

/// Index of the first table entry ordered at or after `<NAME>|`.
fn first_subcommand(name: &[u8]) -> usize {
  COMMAND_SPEC_TABLE.partition_point(|spec| {
    cmp_upper_ci(spec.name, name.iter().copied().chain(once(b'|'))) == Ordering::Less
  })
}

/// Compares a stored uppercase table name against a query byte iterator.
fn cmp_upper_ci(table_name: &[u8], query: impl Iterator<Item = u8>) -> Ordering {
  let mut query = query;
  for &stored in table_name {
    let Some(byte) = query.next() else {
      return Ordering::Greater;
    };
    let ord = stored.cmp(&byte.to_ascii_uppercase());
    if ord != Ordering::Equal {
      return ord;
    }
  }
  if query.next().is_some() {
    Ordering::Less
  } else {
    Ordering::Equal
  }
}

/// Case-insensitive `starts_with` over the static uppercase names.
trait StartsWithCi {
  /// Whether the name begins with `prefix`, ignoring ASCII case.
  fn starts_with_ci(&self, prefix: &[u8]) -> bool;
}

impl StartsWithCi for [u8] {
  fn starts_with_ci(&self, prefix: &[u8]) -> bool {
    self
      .get(..prefix.len())
      .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
  }
}

/// Every lower-case category name in canonical order.
pub(crate) fn category_name_li() -> impl Iterator<Item = &'static str> {
  AclCatFlags::CATEGORY_LI.iter().map(|(name, _)| *name)
}

/// Resolves one category name case-insensitively.
#[must_use]
pub(crate) fn category_flag(name: &[u8]) -> Option<AclCatFlags> {
  AclCatFlags::from_name(name)
}

/// Commands and subcommands assigned to one category, in catalogue order.
pub(crate) fn category_command_li(flag: AclCatFlags) -> impl Iterator<Item = &'static str> {
  COMMAND_SPEC_TABLE
    .iter()
    .filter(move |spec| spec.acl_cat.contains(flag))
    .filter_map(|spec| from_utf8(spec.name).ok())
    .chain(ADMIN_COMMAND_LI.iter().filter_map(move |command| {
      admin_category(command)
        .contains(flag)
        .then_some(command.name)
    }))
}

/// Whether one top-level command name exists in the catalogue.
#[must_use]
pub(crate) fn command_known(name: &[u8]) -> bool {
  command_spec(name).is_some() || directory_category(name).is_some()
}

/// Whether one container has any known subcommand.
#[must_use]
pub(crate) fn command_has_sub(name: &[u8]) -> bool {
  let start = first_subcommand(name);
  COMMAND_SPEC_TABLE
    .get(start)
    .is_some_and(|spec| spec.name.starts_with_ci(name) && spec.name.get(name.len()) == Some(&b'|'))
}

/// Whether `sub` is a declared subcommand of `container`.
#[must_use]
pub(crate) fn subcommand_known(container: &[u8], sub: &[u8]) -> bool {
  command_spec_sub(container, sub).is_some()
}
