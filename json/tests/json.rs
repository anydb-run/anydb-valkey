//! Integration tests for the Valkey JSON command surface.

mod support;

#[path = "json/array.rs"]
mod array;
#[path = "json/command.rs"]
mod command;
#[path = "json/doc.rs"]
mod doc;
#[path = "json/extract.rs"]
mod extract;
#[path = "json/number.rs"]
mod number;
#[path = "json/path.rs"]
mod path;
