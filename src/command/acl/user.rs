//! ACL users: flags, passwords, selectors and roles, and the rule language
//! that modifies them (Valkey's ACLSetUser / ACLStringSetUser).

use std::sync::Arc;

use bytes::Bytes;
use sha2::{Digest, Sha256};

use super::role::{Role, RoleMap};
use super::selector::{Denied, KeyCache, PERM_R, RuleError, Selector};
use super::table::CmdMeta;

#[derive(Clone, Debug)]
pub struct User {
    pub name: String,
    pub enabled: bool,
    pub nopass: bool,
    /// SHA-256 hex digests.
    pub passwords: Vec<String>,
    /// The root selector first, then any added with `(...)`.
    pub selectors: Vec<Selector>,
    /// Roles held, in the order they were assigned (snapshots, replaced
    /// when a role changes).
    pub roles: Vec<Arc<Role>>,
    /// Some selector (own or a role's) allows everything: permission checks
    /// are skipped.
    unrestricted: bool,
}

/// Apply a selector-level rule to a list of selectors whose first one is
/// the root: `(...)` adds a selector, `clearselectors` drops all but the
/// root, anything else changes the root.
pub fn apply_selector_op(
    selectors: &mut Vec<Selector>,
    op: &[u8],
    pubsub_all: bool,
) -> Result<(), RuleError> {
    if op[0] == b'(' && op[op.len() - 1] == b')' {
        let inner = &op[1..op.len() - 1];
        let mut sel = Selector::new(false, pubsub_all);
        for rule in split_args(inner).ok_or(RuleError::Syntax)? {
            sel.apply(&rule)?;
        }
        selectors.push(sel);
    } else if op.eq_ignore_ascii_case(b"clearselectors") {
        selectors.truncate(1);
    } else {
        selectors[0].apply(op)?;
    }
    Ok(())
}

/// Selectors in ACL SETUSER syntax: the root's rules, then each other
/// selector in parentheses.
pub fn describe_selectors(selectors: &[Selector]) -> Vec<u8> {
    let mut out = Vec::new();
    for s in selectors {
        if s.root {
            out.extend_from_slice(&s.describe());
        } else {
            out.extend_from_slice(b" (");
            out.extend_from_slice(&s.describe());
            out.push(b')');
        }
    }
    out
}

/// Resolve a `role=a,b` list (Valkey's ACLSetUserRoles): at least one
/// name, no empty names, every role must exist; a role named twice is kept
/// once.
fn resolve_roles(spec: &[u8], roles: &RoleMap) -> Result<Vec<Arc<Role>>, RuleError> {
    if spec.is_empty() || spec[spec.len() - 1] == b',' {
        return Err(RuleError::Syntax);
    }
    let mut out: Vec<Arc<Role>> = Vec::new();
    for name in spec.split(|&c| c == b',') {
        if name.is_empty() {
            return Err(RuleError::Syntax);
        }
        let role = std::str::from_utf8(name)
            .ok()
            .and_then(|n| roles.get(n))
            .ok_or(RuleError::NoSuchRole)?;
        if !out.iter().any(|r| r.name == role.name) {
            out.push(Arc::clone(role));
        }
    }
    Ok(out)
}

/// SHA-256 of a password as lower-case hex (how ACL passwords are stored).
pub fn hash_password(password: &[u8]) -> String {
    crate::hex::encode(&Sha256::digest(password))
}

fn valid_hash(hash: &[u8]) -> bool {
    hash.len() == 64 && hash.iter().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'))
}

/// Constant-time byte-slice equality (no early exit on the first difference).
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// Whether a username or pattern contains whitespace or NUL (not allowed).
pub fn has_space(s: &[u8]) -> bool {
    s.iter()
        .any(|&c| matches!(c, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c | 0))
}

/// Redis's sdssplitargs: split on whitespace, honouring "double quotes"
/// (with escapes) and 'single quotes'. `None` on unbalanced quotes.
pub fn split_args(line: &[u8]) -> Option<Vec<Vec<u8>>> {
    let mut args = Vec::new();
    let mut i = 0;
    let hex = |c: u8| (c as char).to_digit(16).map(|d| d as u8);
    loop {
        while i < line.len() && line[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= line.len() {
            return Some(args);
        }
        let mut cur = Vec::new();
        let (mut inq, mut insq) = (false, false);
        loop {
            if inq {
                if i >= line.len() {
                    return None;
                }
                if line[i] == b'\\'
                    && i + 3 < line.len()
                    && line[i + 1] == b'x'
                    && hex(line[i + 2]).is_some()
                    && hex(line[i + 3]).is_some()
                {
                    cur.push(hex(line[i + 2])? * 16 + hex(line[i + 3])?);
                    i += 3;
                } else if line[i] == b'\\' && i + 1 < line.len() {
                    i += 1;
                    cur.push(match line[i] {
                        b'n' => b'\n',
                        b'r' => b'\r',
                        b't' => b'\t',
                        b'b' => 8,
                        b'a' => 7,
                        c => c,
                    });
                } else if line[i] == b'"' {
                    if i + 1 < line.len() && !line[i + 1].is_ascii_whitespace() {
                        return None;
                    }
                    i += 1;
                    break;
                } else {
                    cur.push(line[i]);
                }
            } else if insq {
                if i >= line.len() {
                    return None;
                }
                if line[i] == b'\\' && i + 1 < line.len() && line[i + 1] == b'\'' {
                    i += 1;
                    cur.push(b'\'');
                } else if line[i] == b'\'' {
                    if i + 1 < line.len() && !line[i + 1].is_ascii_whitespace() {
                        return None;
                    }
                    i += 1;
                    break;
                } else {
                    cur.push(line[i]);
                }
            } else {
                if i >= line.len() {
                    break;
                }
                match line[i] {
                    b' ' | b'\n' | b'\r' | b'\t' | 0 => {
                        i += 1;
                        break;
                    }
                    b'"' => inq = true,
                    b'\'' => insq = true,
                    c => cur.push(c),
                }
            }
            i += 1;
        }
        args.push(cur);
    }
}

/// Join selector rules spread over several arguments (`(+get` `~k)`) into
/// single `(...)` rules. `Err` carries the index of the argument that opens
/// an unterminated selector.
pub fn merge_selector_args(args: &[Vec<u8>]) -> Result<Vec<Vec<u8>>, usize> {
    let mut out = Vec::with_capacity(args.len());
    let mut open: Option<(usize, Vec<u8>)> = None;
    for (j, op) in args.iter().enumerate() {
        match open.as_mut() {
            None if op.first() == Some(&b'(') && op.last() != Some(&b')') => {
                open = Some((j, op.clone()));
            }
            None => out.push(op.clone()),
            Some((_, sel)) => {
                sel.push(b' ');
                sel.extend_from_slice(op);
                if op.last() == Some(&b')')
                    && let Some((_, sel)) = open.take()
                {
                    out.push(sel);
                }
            }
        }
    }
    match open {
        Some((start, _)) => Err(start),
        None => Ok(out),
    }
}

impl User {
    /// A new user: off, no passwords, no permissions.
    pub fn new(name: &str, pubsub_all: bool) -> Self {
        User {
            name: name.to_string(),
            enabled: false,
            nopass: false,
            passwords: Vec::new(),
            selectors: vec![Selector::new(true, pubsub_all)],
            roles: Vec::new(),
            unrestricted: false,
        }
    }

    /// The `default` user Redis creates at startup.
    pub fn new_default() -> Self {
        let mut u = User::new("default", false);
        for op in ["+@all", "~*", "&*", "on", "nopass"] {
            let _ = u.apply(op.as_bytes(), false);
        }
        u
    }

    pub fn root(&self) -> &Selector {
        &self.selectors[0]
    }

    /// Every selector that applies: the user's own, then its roles', in
    /// the order the roles were assigned.
    pub fn all_selectors(&self) -> impl Iterator<Item = &Selector> {
        self.selectors
            .iter()
            .chain(self.roles.iter().flat_map(|r| r.selectors.iter()))
    }

    /// Recompute cached state after modification.
    pub fn refresh(&mut self) {
        let unrestricted = self.all_selectors().any(Selector::unrestricted);
        self.unrestricted = unrestricted;
    }

    /// Replace the snapshot of role `role` (it changed) if this user holds
    /// it. Returns whether it did.
    pub fn update_role(&mut self, role: &Arc<Role>) -> bool {
        let mut held = false;
        for r in &mut self.roles {
            if r.name == role.name {
                *r = Arc::clone(role);
                held = true;
            }
        }
        if held {
            self.refresh();
        }
        held
    }

    /// Whether this user holds the role named `name`.
    pub fn holds_role(&self, name: &str) -> bool {
        self.roles.iter().any(|r| r.name == name)
    }

    pub fn unrestricted(&self) -> bool {
        self.unrestricted
    }

    /// Apply one rule (Valkey's ACLSetUser). `pubsub_all` is the
    /// `acl-pubsub-default` setting, used by `reset` and new selectors.
    /// No role exists for `role=` here; see [`User::apply_with_roles`].
    pub fn apply(&mut self, op: &[u8], pubsub_all: bool) -> Result<(), RuleError> {
        self.apply_with_roles(op, pubsub_all, &RoleMap::new())
    }

    /// Apply one rule, resolving `role=` names in `roles`.
    pub fn apply_with_roles(
        &mut self,
        op: &[u8],
        pubsub_all: bool,
        roles: &RoleMap,
    ) -> Result<(), RuleError> {
        let r = self.apply_inner(op, pubsub_all, roles);
        self.refresh();
        r
    }

    fn apply_inner(
        &mut self,
        op: &[u8],
        pubsub_all: bool,
        roles: &RoleMap,
    ) -> Result<(), RuleError> {
        if op.is_empty() {
            return Ok(());
        }
        let is = |word: &str| op.eq_ignore_ascii_case(word.as_bytes());
        if is("on") {
            self.enabled = true;
        } else if is("off") {
            self.enabled = false;
        } else if is("skip-sanitize-payload") || is("sanitize-payload") {
            // Deprecated in Valkey and without effect; accepted so older
            // ACL files still load.
        } else if is("nopass") {
            self.nopass = true;
            self.passwords.clear();
        } else if is("resetpass") {
            self.nopass = false;
            self.passwords.clear();
        } else if op[0] == b'>' || op[0] == b'#' {
            let hash = if op[0] == b'>' {
                hash_password(&op[1..])
            } else {
                if !valid_hash(&op[1..]) {
                    return Err(RuleError::BadHash);
                }
                String::from_utf8_lossy(&op[1..]).into_owned()
            };
            if !self.passwords.contains(&hash) {
                self.passwords.push(hash);
            }
            self.nopass = false;
        } else if op[0] == b'<' || op[0] == b'!' {
            let hash = if op[0] == b'<' {
                hash_password(&op[1..])
            } else {
                if !valid_hash(&op[1..]) {
                    return Err(RuleError::BadHash);
                }
                String::from_utf8_lossy(&op[1..]).into_owned()
            };
            match self.passwords.iter().position(|p| *p == hash) {
                Some(i) => {
                    self.passwords.remove(i);
                }
                None => return Err(RuleError::NoSuchPassword),
            }
        } else if is("reset") {
            for op in [
                "resetpass",
                "resetkeys",
                "resetchannels",
                "alldbs",
                "off",
                "clearselectors",
                "-@all",
                "resetroles",
            ] {
                self.apply_inner(op.as_bytes(), pubsub_all, roles)?;
            }
            if pubsub_all {
                self.apply_inner(b"allchannels", pubsub_all, roles)?;
            }
        } else if is("resetroles") {
            self.roles.clear();
        } else if op.len() >= 5 && op[..5].eq_ignore_ascii_case(b"role=") {
            self.roles = resolve_roles(&op[5..], roles)?;
        } else {
            apply_selector_op(&mut self.selectors, op, pubsub_all)?;
        }
        Ok(())
    }

    /// Apply a list of rules atomically: either all of them or none.
    /// `Err` is the ACL SETUSER error message (without `ERR `).
    #[cfg(test)]
    pub fn apply_all(&self, args: &[Vec<u8>], pubsub_all: bool) -> Result<User, String> {
        self.apply_all_with_roles(args, pubsub_all, &RoleMap::new())
    }

    /// Like [`User::apply_all`], resolving `role=` names in `roles`.
    pub fn apply_all_with_roles(
        &self,
        args: &[Vec<u8>],
        pubsub_all: bool,
        roles: &RoleMap,
    ) -> Result<User, String> {
        let merged = merge_selector_args(args).map_err(|i| {
            format!(
                "Unmatched parenthesis in acl selector starting at '{}'.",
                String::from_utf8_lossy(&args[i])
            )
        })?;
        let mut tmp = self.clone();
        for op in &merged {
            tmp.apply_with_roles(op, pubsub_all, roles).map_err(|e| {
                format!(
                    "Error in ACL SETUSER modifier '{}': {}",
                    String::from_utf8_lossy(op),
                    e.message()
                )
            })?;
        }
        Ok(tmp)
    }

    /// Whether `password` authenticates this user (flags not checked).
    pub fn password_matches(&self, password: &[u8]) -> bool {
        if self.nopass {
            return true;
        }
        let hash = hash_password(password);
        // Check every stored hash so timing doesn't reveal which matched.
        self.passwords.iter().fold(false, |ok, p| {
            constant_time_eq(p.as_bytes(), hash.as_bytes()) | ok
        })
    }

    /// Flags in Valkey's order (ACL GETUSER / LIST).
    pub fn flag_names(&self) -> Vec<&'static str> {
        let mut flags = vec![if self.enabled { "on" } else { "off" }];
        if self.nopass {
            flags.push("nopass");
        }
        flags
    }

    /// The user in ACL SETUSER syntax, without the name (ACL LIST / SAVE).
    pub fn describe(&self) -> Vec<u8> {
        let mut out = Vec::new();
        for f in self.flag_names() {
            out.extend_from_slice(f.as_bytes());
            out.push(b' ');
        }
        for p in &self.passwords {
            out.push(b'#');
            out.extend_from_slice(p.as_bytes());
            out.push(b' ');
        }
        out.extend_from_slice(&describe_selectors(&self.selectors));
        for (i, r) in self.roles.iter().enumerate() {
            out.extend_from_slice(if i == 0 { b" role=" } else { b"," });
            out.extend_from_slice(r.name.as_bytes());
        }
        out
    }

    /// Valkey's ACLCheckAllUserCommandPerm, for a command run in database
    /// `db`: allowed if any selector (own or a role's) allows the whole
    /// command; otherwise the most relevant refusal.
    pub fn check(&self, meta: &CmdMeta, args: &[Bytes], db: usize) -> Result<(), Denied> {
        if self.unrestricted {
            return Ok(());
        }
        let mut cache = KeyCache::default();
        let mut worst: Option<Denied> = None;
        for s in self.all_selectors() {
            match s.check(meta, args, &mut cache, db) {
                Ok(()) => return Ok(()),
                Err(d) => {
                    let replace = match &worst {
                        None => true,
                        Some(w) => d.reason > w.reason || (d.reason == w.reason && d.pos > w.pos),
                    };
                    if replace {
                        worst = Some(d);
                    }
                }
            }
        }
        Err(worst.unwrap_or_else(Denied::command))
    }

    /// Whether some selector allows the command with read access to every
    /// key (SORT's BY / GET patterns need this).
    pub fn unrestricted_read(&self, meta: &CmdMeta, args: &[Bytes], db: usize) -> bool {
        if self.unrestricted {
            return true;
        }
        let mut cache = KeyCache::default();
        self.all_selectors()
            .any(|s| s.check(meta, args, &mut cache, db).is_ok() && s.unrestricted_keys(PERM_R))
    }
}
