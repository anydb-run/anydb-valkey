//! Single integration test binary that compiles the shared support module once.

mod lua_ast;
mod lua_async;
mod lua_binary;
mod lua_cancel;
mod lua_coroutine;
mod lua_eco;
mod lua_error;
mod lua_host;
mod lua_lang;
mod lua_limit;
mod lua_meta;
mod lua_registry;
mod lua_resp;
mod lua_sandbox;
mod lua_stdlib;
mod lua_vm;
#[path = "../support/mod.rs"]
mod support;
