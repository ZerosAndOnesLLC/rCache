//! Placeholders kept for `SharedState`, which still declares a script cache
//! and a function library. The real state is process-global (see `eval.rs`
//! and `functions.rs`) because command handlers have no access to
//! `SharedState`.

/// Marker for the EVAL script cache (state lives in `eval.rs`).
#[derive(Default)]
pub struct ScriptCache;

impl ScriptCache {
    pub fn new() -> Self {
        Self
    }
}

/// Marker for the function libraries (state lives in `functions.rs`).
#[derive(Default)]
pub struct FunctionLibrary;

impl FunctionLibrary {
    pub fn new() -> Self {
        Self
    }
}
