//! Script cache and function library registry.

use core::str;
use std::rc::Rc;

use anydb_base::{BoundedLru, cpu, crypto::sha1};
use hio_sync::AbortToken;

use crate::{
  Error, LuaHost, LuaProto, LuaTable, LuaValue, LuaVm, Result, compile_source,
  rt::Value,
  vm::{call_once, value_internal},
};

/// Scripts one core keeps in its bounded `EVALSHA` cache.
const SCRIPT_CACHE_CAP: usize = 1024;

/// Hash-addressed prototype cache shared by the store and its clones.
type ScriptLru = BoundedLru<[u8; 20], Rc<LuaProto>>;

/// Return shape of one library load.
type LibraryLoad = (Vec<u8>, Vec<Registration>);

/// Digest and prototype returned by one compiled script.
type CompiledScript = ([u8; 20], Rc<LuaProto>);

/// Shebang name and remaining library body.
type Shebang<'a> = (Vec<u8>, &'a [u8]);

/// One function registered by `redis.register_function`.
#[derive(Clone)]
pub(crate) struct Registration {
  pub name: Vec<u8>,
  pub flag_li: Vec<Vec<u8>>,
  pub callback: Value,
}

/// Pre-compiled function library ready to be installed into a [`FunctionRegistry`].
#[derive(Clone)]
pub struct CompiledLibrary {
  name: Vec<u8>,
  reg_li: Vec<Registration>,
  src: Rc<[u8]>,
}

impl CompiledLibrary {
  /// Library name parsed from the `#!` header.
  #[must_use]
  pub fn name(&self) -> &[u8] {
    &self.name
  }
}

/// SHA-1 addressed `EVAL`/`EVALSHA` script cache.
///
/// One core owns the cache and evicts the least recently used prototype once
/// the fixed capacity is reached, so a peer can never grow it without bound.
#[derive(Clone)]
pub struct ScriptStore {
  entry: Rc<ScriptLru>,
}

impl Default for ScriptStore {
  fn default() -> Self {
    Self::new()
  }
}

impl ScriptStore {
  /// Builds an empty cache.
  #[must_use]
  pub fn new() -> Self {
    Self {
      entry: Rc::new(BoundedLru::with_const_cap::<SCRIPT_CACHE_CAP>()),
    }
  }

  /// Renders the SHA-1 of one script body as lowercase hex.
  #[must_use]
  pub fn sha1hex(src: &[u8]) -> Box<[u8]> {
    hex_encode(&sha1(src))
  }

  /// Decodes one hexadecimal SHA-1 digest.
  #[must_use]
  pub fn digest_from_hex(raw: &[u8]) -> Option<[u8; 20]> {
    hex_digest(raw)
  }

  /// Compiles one script body without touching the cache.
  ///
  /// Persisting the digest first and installing the prototype only after the
  /// write commits keeps a failed load from leaving a dirty cache entry.
  pub fn compile(src: &[u8]) -> Result<CompiledScript> {
    Ok((sha1(src), compile_source(src)?))
  }

  /// Compiles and caches one script body.
  pub fn load(&mut self, src: &[u8]) -> Result<[u8; 20]> {
    let (digest, proto) = Self::compile(src)?;
    self.entry.insert(digest, proto);
    Ok(digest)
  }

  /// Caches one already compiled script.
  pub fn insert(&mut self, src: &[u8], proto: Rc<LuaProto>) -> [u8; 20] {
    let digest = sha1(src);
    self.entry.insert(digest, proto);
    digest
  }

  /// Caches one prototype under an already computed digest.
  pub fn insert_digest(&mut self, digest: &[u8; 20], proto: Rc<LuaProto>) {
    self.entry.insert(*digest, proto);
  }

  /// Whether one raw digest is cached.
  ///
  /// Callers hold the digest already, so this avoids a hex round trip and the
  /// unchecked first-slot read of the batch `exists` form.
  #[must_use]
  pub fn contains_digest(&self, digest: &[u8; 20]) -> bool {
    self.entry.contains(digest)
  }

  /// Reports which hex digests are cached.
  #[must_use]
  pub fn exists(&self, digest_li: &[&[u8]]) -> Vec<bool> {
    digest_li
      .iter()
      .map(|digest| hex_digest(digest).is_some_and(|digest| self.entry.contains(&digest)))
      .collect()
  }

  /// Returns one cached prototype or `NOSCRIPT`.
  pub fn find(&self, digest: &[u8]) -> Result<Rc<LuaProto>> {
    let Some(digest) = hex_digest(digest) else {
      return Err(Error::NoScript);
    };
    self.entry.get(&digest).ok_or(Error::NoScript)
  }

  /// Drops every cached script.
  pub fn flush(&mut self) {
    self.entry.clear();
  }

  /// Compiles and caches one source chunk, seeds `KEYS`/`ARGV` and returns
  /// the prepared prototype.
  ///
  /// This stays synchronous so the caller can drop every `ScriptStore` borrow
  /// before awaiting the script: only the returned prototype is held across
  /// the await point, never the shared cache.
  pub fn prepare_eval<H: LuaHost>(
    &mut self,
    vm: &mut LuaVm<H>,
    src: &[u8],
    key_li: &[Vec<u8>],
    arg_li: &[Vec<u8>],
  ) -> Result<Rc<LuaProto>> {
    let proto = compile_source(src)?;
    seed_arg(vm, key_li, arg_li);
    self.insert(src, Rc::clone(&proto));
    Ok(proto)
  }

  /// Looks up one cached chunk, seeds `KEYS`/`ARGV` and returns the prepared
  /// prototype without borrowing the cache across the await point.
  pub fn prepare_evalsha<H: LuaHost>(
    &self,
    vm: &mut LuaVm<H>,
    digest: &[u8],
    key_li: &[Vec<u8>],
    arg_li: &[Vec<u8>],
  ) -> Result<Rc<LuaProto>> {
    let proto = self.find(digest)?;
    seed_arg(vm, key_li, arg_li);
    Ok(proto)
  }

  /// Compiles, caches and executes one script.
  pub async fn eval<H: LuaHost>(
    &mut self,
    vm: &mut LuaVm<H>,
    src: &[u8],
    key_li: &[Vec<u8>],
    arg_li: &[Vec<u8>],
    abort: &AbortToken,
  ) -> Result<LuaValue> {
    let proto = self.prepare_eval(vm, src, key_li, arg_li)?;
    vm.execute(&proto, abort).await
  }

  /// Executes one cached script by hex digest.
  pub async fn evalsha<H: LuaHost>(
    &self,
    vm: &mut LuaVm<H>,
    digest: &[u8],
    key_li: &[Vec<u8>],
    arg_li: &[Vec<u8>],
    abort: &AbortToken,
  ) -> Result<LuaValue> {
    let proto = self.prepare_evalsha(vm, digest, key_li, arg_li)?;
    vm.execute(&proto, abort).await
  }
}

/// Seeds the global `KEYS`/`ARGV` tables of one prepared invocation.
pub fn bind_args<H: LuaHost>(vm: &mut LuaVm<H>, key_li: &[Vec<u8>], arg_li: &[Vec<u8>]) {
  seed_arg(vm, key_li, arg_li);
}

fn seed_arg<H: LuaHost>(vm: &mut LuaVm<H>, key_li: &[Vec<u8>], arg_li: &[Vec<u8>]) {
  vm.set_global("KEYS", array_value(key_li));
  vm.set_global("ARGV", array_value(arg_li));
}

fn array_value(item_li: &[Vec<u8>]) -> LuaValue {
  LuaValue::Table(Box::new(LuaTable::from_array(
    item_li.iter().map(|raw| LuaValue::bytes(raw)),
  )))
}

/// Renders one digest as lowercase hexadecimal bytes.
pub(crate) fn hex_encode(digest: &[u8]) -> Box<[u8]> {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  let mut out = Vec::with_capacity(digest.len() * 2);
  for byte in digest {
    out.push(HEX[usize::from(byte >> 4)]);
    out.push(HEX[usize::from(byte & 0x0f)]);
  }
  out.into_boxed_slice()
}

fn hex_digest(raw: &[u8]) -> Option<[u8; 20]> {
  if raw.len() != 40 {
    return None;
  }
  let mut out = [0u8; 20];
  for (idx, slot) in out.iter_mut().enumerate() {
    let high = hex_nibble(*raw.get(idx * 2)?)?;
    let low = hex_nibble(*raw.get(idx * 2 + 1)?)?;
    *slot = (high << 4) | low;
  }
  Some(out)
}

fn hex_nibble(byte: u8) -> Option<u8> {
  match byte {
    b'0'..=b'9' => Some(byte - b'0'),
    b'a'..=b'f' => Some(byte - b'a' + 10),
    b'A'..=b'F' => Some(byte - b'A' + 10),
    _ => None,
  }
}

/// Arguments of one `FCALL` invocation.
#[derive(Debug, Clone, Copy)]
pub struct FcallArgs<'a> {
  /// Declared keys.
  pub key_li: &'a [Vec<u8>],
  /// Command arguments.
  pub arg_li: &'a [Vec<u8>],
  /// Whether the caller used `FCALL_RO`.
  pub read_only: bool,
}

/// One function visible through `FUNCTION LIST`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionInfo {
  /// Owning library name.
  pub library: Vec<u8>,
  /// Function name.
  pub name: Vec<u8>,
  /// Declared flags.
  pub flag_li: Vec<Vec<u8>>,
}

#[derive(Clone)]
struct FuncEntry {
  name: Vec<u8>,
  flag_li: Vec<Vec<u8>>,
  callback: Value,
}

#[derive(Clone)]
struct LibEntry {
  name: Vec<u8>,
  func_li: Vec<FuncEntry>,
  src: Rc<[u8]>,
}

/// Library registry backing `FUNCTION` and `FCALL`.
#[derive(Clone, Default)]
pub struct FunctionRegistry {
  lib_li: Vec<LibEntry>,
}

impl FunctionRegistry {
  /// Builds an empty registry.
  #[must_use]
  pub fn new() -> Self {
    Self { lib_li: Vec::new() }
  }

  /// Installs one pre-compiled library, optionally replacing an existing one.
  pub fn install_compiled(&mut self, lib: CompiledLibrary, replace: bool) -> Result<()> {
    self.install_opt(&lib.name, lib.reg_li, lib.src, replace)
  }

  /// Reuses a previously compiled library from `existing` when its raw source matches.
  pub fn reuse_lib(&mut self, existing: &Self, name: &[u8], src: &[u8]) -> Result<bool> {
    let Some(found) = existing
      .lib_li
      .iter()
      .find(|lib| lib.name == name && lib.src.as_ref() == src)
    else {
      return Ok(false);
    };
    self.install_entries(name, found.func_li.clone(), Rc::clone(&found.src), false)?;
    Ok(true)
  }

  /// Stores the functions registered by one library load, optionally replacing it.
  pub(crate) fn install_opt(
    &mut self,
    name: &[u8],
    reg_li: Vec<Registration>,
    src: Rc<[u8]>,
    replace: bool,
  ) -> Result<()> {
    let func_li = reg_li
      .into_iter()
      .map(|reg| FuncEntry {
        name: reg.name,
        flag_li: reg.flag_li,
        callback: reg.callback,
      })
      .collect();
    self.install_entries(name, func_li, src, replace)
  }

  fn install_entries(
    &mut self,
    name: &[u8],
    func_li: Vec<FuncEntry>,
    src: Rc<[u8]>,
    replace: bool,
  ) -> Result<()> {
    let existing = self.lib_li.iter().position(|lib| lib.name == name);
    if existing.is_some() && !replace {
      return Err(Error::Runtime("library already exists"));
    }
    for (idx, item) in func_li.iter().enumerate() {
      cpu::checkpoint()?;
      let dup_other = self
        .lib_li
        .iter()
        .enumerate()
        .filter(|(lib_idx, _)| Some(*lib_idx) != existing)
        .flat_map(|(_, lib)| lib.func_li.iter())
        .any(|other| other.name == item.name);
      if dup_other {
        return Err(Error::Runtime("function already exists"));
      }
      if func_li[..idx].iter().any(|prev| prev.name == item.name) {
        return Err(Error::Runtime("function already exists"));
      }
    }
    let entry = LibEntry {
      name: name.to_vec(),
      func_li,
      src,
    };
    if let Some(idx) = existing {
      self.lib_li[idx] = entry;
    } else {
      self.lib_li.push(entry);
    }
    Ok(())
  }

  /// Names of every registered library, including one with no function.
  pub fn lib_name_li(&self) -> impl Iterator<Item = &[u8]> {
    self.lib_li.iter().map(|lib| lib.name.as_slice())
  }

  /// Deletes one library.
  pub fn delete(&mut self, name: &[u8]) -> Result<()> {
    let Some(at) = self.lib_li.iter().position(|lib| lib.name == name) else {
      return Err(Error::Runtime("library not found"));
    };
    self.lib_li.remove(at);
    Ok(())
  }

  /// Lists every registered function.
  #[must_use]
  pub fn list(&self) -> Vec<FunctionInfo> {
    let mut out = Vec::new();
    for lib in &self.lib_li {
      for func in &lib.func_li {
        out.push(FunctionInfo {
          library: lib.name.clone(),
          name: func.name.clone(),
          flag_li: func.flag_li.clone(),
        });
      }
    }
    out
  }

  /// Drops every library.
  pub fn flush(&mut self) {
    self.lib_li.clear();
  }

  fn find(&self, name: &[u8]) -> Option<&FuncEntry> {
    self
      .lib_li
      .iter()
      .flat_map(|lib| lib.func_li.iter())
      .find(|func| func.name == name)
  }
}

impl<H: LuaHost> LuaVm<H> {
  /// Loads one function library and returns its registered count.
  pub async fn function_load(
    &mut self,
    registry: &mut FunctionRegistry,
    src: &[u8],
    abort: &AbortToken,
  ) -> Result<usize> {
    let (_, cnt) = self.load_and_install(registry, src, false, abort).await?;
    Ok(cnt)
  }

  /// Compiles and evaluates one function library without mutating any registry.
  pub async fn compile_function(
    &mut self,
    src: &[u8],
    abort: &AbortToken,
  ) -> Result<CompiledLibrary> {
    let (name, reg_li) = self.load_library(src, abort).await?;
    Ok(CompiledLibrary {
      name,
      reg_li,
      src: Rc::from(src),
    })
  }

  /// Loads one function library, optionally replacing an existing one, and returns its name.
  pub async fn function_load_opt(
    &mut self,
    registry: &mut FunctionRegistry,
    src: &[u8],
    replace: bool,
    abort: &AbortToken,
  ) -> Result<Vec<u8>> {
    let (name, _) = self.load_and_install(registry, src, replace, abort).await?;
    Ok(name)
  }

  async fn load_and_install(
    &mut self,
    registry: &mut FunctionRegistry,
    src: &[u8],
    replace: bool,
    abort: &AbortToken,
  ) -> Result<(Vec<u8>, usize)> {
    let (name, reg_li) = self.load_library(src, abort).await?;
    let cnt = reg_li.len();
    registry.install_opt(&name, reg_li, Rc::from(src), replace)?;
    Ok((name, cnt))
  }

  async fn load_library(&mut self, src: &[u8], abort: &AbortToken) -> Result<LibraryLoad> {
    cpu::checkpoint()?;
    let (name, body) = split_shebang(src)?;
    let _value = self.eval(body, abort).await?;
    let reg_li = self.take_registration();
    Ok((name, reg_li))
  }

  fn prepare_fcall(
    &mut self,
    registry: &FunctionRegistry,
    name: &[u8],
    call: FcallArgs<'_>,
  ) -> Result<(Value, Vec<Value>)> {
    let Some(func) = registry.find(name) else {
      return Err(Error::Runtime("function not found"));
    };
    if call.read_only && !function_read_only(&func.name, &func.flag_li) {
      return Err(Error::Runtime(
        "Can not execute a script with write flag using *_ro command",
      ));
    }
    seed_arg(self, call.key_li, call.arg_li);
    let key_value = value_internal(&array_value(call.key_li));
    let arg_value = value_internal(&array_value(call.arg_li));
    Ok((func.callback.clone(), vec![key_value, arg_value]))
  }

  /// Runs one registered function.
  pub async fn fcall(
    &mut self,
    registry: &FunctionRegistry,
    name: &[u8],
    call: FcallArgs<'_>,
    abort: &AbortToken,
  ) -> Result<LuaValue> {
    let (callback, arg_li) = self.prepare_fcall(registry, name, call)?;
    call_once(self, callback, arg_li, abort).await
  }
}

fn function_read_only(name: &[u8], flag_li: &[Vec<u8>]) -> bool {
  name.ends_with(b"_RO")
    || flag_li
      .iter()
      .any(|flag| flag.as_slice() == b"no-writes".as_slice())
}

fn split_shebang(src: &[u8]) -> Result<Shebang<'_>> {
  let line_end = src
    .iter()
    .position(|byte| *byte == b'\n')
    .unwrap_or(src.len());
  let first = src.get(..line_end).unwrap_or(&[]);
  let Some(meta) = first.strip_prefix(b"#!") else {
    return Err(Error::Runtime("missing library metadata"));
  };
  let text = str::from_utf8(meta).map_err(|_| Error::Runtime("invalid library metadata"))?;
  let mut name = None;
  for field in text.split_whitespace().skip(1) {
    if let Some(value) = field.strip_prefix("name=") {
      name = Some(value.as_bytes().to_vec());
    }
  }
  let name = name.ok_or(Error::Runtime("missing library name"))?;
  let body_start = (line_end + 1).min(src.len());
  Ok((name, src.get(body_start..).unwrap_or(&[])))
}
