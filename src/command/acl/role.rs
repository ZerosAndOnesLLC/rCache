//! ACL roles (Valkey 9.2): named sets of selectors that users can hold with
//! `role=`. A user is allowed a command when one of its own selectors or one
//! of its roles' selectors allows it. Roles have no flags, passwords or
//! roles of their own, and nobody can authenticate as a role.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::selector::{RuleError, Selector};
use super::user::{apply_selector_op, merge_selector_args};

/// Roles by name (case-sensitive).
pub type RoleMap = BTreeMap<String, Arc<Role>>;

#[derive(Clone, Debug)]
pub struct Role {
    pub name: String,
    /// The root selector first, then any added with `(...)`.
    pub selectors: Vec<Selector>,
}

/// Why a role name is invalid (Valkey's ACLRoleNameError). Names have to
/// survive the ACL file and config parsers: printable ASCII without spaces,
/// commas (they separate a `role=` list), quotes or backslashes.
pub fn role_name_error(name: &[u8]) -> Option<&'static str> {
    if name.is_empty() {
        return Some("Role names can't be empty");
    }
    for &c in name {
        if c <= b' ' || c >= 0x7f {
            return Some("Role names can only contain printable ASCII characters");
        }
        if c == b',' {
            return Some("Role names can't contain commas");
        }
        if matches!(c, b'"' | b'\'' | b'\\') {
            return Some("Role names can't contain quotes or backslashes");
        }
    }
    None
}

impl Role {
    /// A new role: no permissions.
    pub fn new(name: &str, pubsub_all: bool) -> Self {
        Role {
            name: name.to_string(),
            selectors: vec![Selector::new(true, pubsub_all)],
        }
    }

    /// Apply one rule. User-only rules (flags, passwords, `reset`, roles)
    /// are syntax errors.
    pub fn apply(&mut self, op: &[u8], pubsub_all: bool) -> Result<(), RuleError> {
        if op.is_empty() {
            return Ok(());
        }
        let is = |word: &str| op.eq_ignore_ascii_case(word.as_bytes());
        let user_only = [
            "on",
            "off",
            "nopass",
            "resetpass",
            "reset",
            "skip-sanitize-payload",
            "sanitize-payload",
            "resetroles",
        ]
        .iter()
        .any(|w| is(w))
            || matches!(op[0], b'>' | b'#' | b'<' | b'!')
            || (op.len() >= 5 && op[..5].eq_ignore_ascii_case(b"role="));
        if user_only {
            return Err(RuleError::Syntax);
        }
        apply_selector_op(&mut self.selectors, op, pubsub_all)
    }

    /// Apply ACL SETROLE rules atomically. `Err` is the error message
    /// (without `ERR `).
    pub fn apply_all(&self, args: &[Vec<u8>], pubsub_all: bool) -> Result<Role, String> {
        let merged = merge_selector_args(args).map_err(|i| {
            format!(
                "Unmatched parenthesis in selector definition starting at '{}'.",
                String::from_utf8_lossy(&args[i])
            )
        })?;
        let mut tmp = self.clone();
        for op in &merged {
            tmp.apply(op, pubsub_all).map_err(|e| {
                format!(
                    "Error in ACL SETROLE modifier '{}': {}",
                    String::from_utf8_lossy(op),
                    e.message()
                )
            })?;
        }
        Ok(tmp)
    }

    /// The role's selectors in ACL SETROLE syntax (ACL LIST / SAVE).
    pub fn describe(&self) -> Vec<u8> {
        super::user::describe_selectors(&self.selectors)
    }
}
