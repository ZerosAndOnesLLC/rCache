//! Loading users and roles at startup (`user` / `role` directives,
//! `--user` / `--role`, `aclfile`) and ACL LOAD / ACL SAVE.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::command::{role_line, user_line};
use super::role::{Role, RoleMap, role_name_error};
use super::selector::RuleError;
use super::store;
use super::user::{User, has_space, merge_selector_args};

/// Startup ACL settings (from the command line / config).
#[derive(Clone, Debug, Default)]
pub struct AclConfig {
    pub aclfile: Option<String>,
    /// `acl-pubsub-default allchannels`.
    pub pubsub_default_all: bool,
    pub log_max_len: usize,
    /// `user` directives: name followed by rules.
    pub users: Vec<Vec<Vec<u8>>>,
    /// `role` directives: name followed by rules.
    pub roles: Vec<Vec<Vec<u8>>>,
}

/// Validate a `role` directive. `Err` is the configuration error message.
pub fn validate_config_role(
    def: &[Vec<u8>],
    earlier: &[Vec<Vec<u8>>],
    pubsub_all: bool,
) -> Result<(), String> {
    let Some(name) = def.first() else {
        return Err("Error in role declaration 'role': Syntax error".into());
    };
    if let Some(e) = role_name_error(name) {
        return Err(format!(
            "Error in role declaration '{}': {}",
            String::from_utf8_lossy(name),
            e
        ));
    }
    if earlier.iter().any(|r| r.first() == Some(name)) {
        return Err(format!(
            "Error in role declaration '{}': Duplicate role found. A role can only be defined once in config files",
            String::from_utf8_lossy(name)
        ));
    }
    Role::new("__fakerole__", pubsub_all)
        .apply_all(&def[1..], pubsub_all)
        .map(|_| ())
        .map_err(|e| {
            format!(
                "Error in role declaration '{}': {}",
                String::from_utf8_lossy(name),
                e
            )
        })
}

/// Validate a `user` directive (Redis's ACLAppendUserForLoading). `Err` is
/// the configuration error message.
pub fn validate_config_user(
    def: &[Vec<u8>],
    earlier: &[Vec<Vec<u8>>],
    pubsub_all: bool,
) -> Result<(), String> {
    let decl_err = |arg: &[u8], e: RuleError| {
        format!(
            "Error in user declaration '{}': {}",
            String::from_utf8_lossy(arg),
            e.message()
        )
    };
    let Some(name) = def.first() else {
        return Err("Error in user declaration 'user': Syntax error".into());
    };
    if earlier.iter().any(|u| u.first() == Some(name)) {
        return Err(format!(
            "Error in user declaration '{}': Duplicate user found. A user can only be defined once in config files",
            String::from_utf8_lossy(name)
        ));
    }
    let merged =
        merge_selector_args(&def[1..]).map_err(|i| decl_err(&def[i + 1], RuleError::Syntax))?;
    let mut fake = User::new("__fakeuser__", pubsub_all);
    for op in &merged {
        // Unknown commands and roles are reported when the users are
        // actually created.
        if let Err(e) = fake.apply(op, pubsub_all)
            && e != RuleError::UnknownCommand
            && e != RuleError::NoSuchRole
        {
            return Err(decl_err(op, e));
        }
    }
    Ok(())
}

/// Apply the startup configuration: settings, `user` directives, then the
/// ACL file. `Err` is a fatal configuration error.
pub fn init(cfg: &AclConfig) -> Result<(), String> {
    store::set_pubsub_default_all(cfg.pubsub_default_all);
    super::log::set_max_len(cfg.log_max_len);
    store::set_aclfile(cfg.aclfile.clone());
    if cfg.aclfile.is_some() && !cfg.users.is_empty() {
        return Err("Configuring rCache with users defined in the configuration and at the same time an ACL file path is invalid. Define either an ACL file or declare users in the configuration, but not both.".into());
    }
    let pubsub = cfg.pubsub_default_all;
    for def in &cfg.roles {
        let name = String::from_utf8_lossy(&def[0]).into_owned();
        store::update_role(&name, |base| base.apply_all(&def[1..], pubsub))
            .map_err(|e| format!("Error loading ACL role '{}': {}", name, e))?;
    }
    let roles: RoleMap = store::all_roles()
        .into_iter()
        .map(|r| (r.name.clone(), r))
        .collect();
    for def in &cfg.users {
        let name = String::from_utf8_lossy(&def[0]).into_owned();
        if has_space(&def[0]) {
            return Err("Spaces not allowed in ACL usernames".into());
        }
        let merged = merge_selector_args(&def[1..])
            .map_err(|_| format!("Unmatched parenthesis in the ACL rules of user '{}'", name))?;
        let mut u = match store::get_user(&name) {
            Some(existing) => {
                let mut u = (*existing).clone();
                let _ = u.apply(b"reset", pubsub);
                u
            }
            None => User::new(&name, pubsub),
        };
        for op in &merged {
            u.apply_with_roles(op, pubsub, &roles).map_err(|e| {
                format!(
                    "Error loading ACL rule '{}' for the user named '{}': {}",
                    String::from_utf8_lossy(op),
                    name,
                    e.message()
                )
            })?;
        }
        store::put_user(u);
    }
    if cfg.aclfile.is_some() {
        load_file().map_err(|e| format!("Aborting because of ACL errors: {}", e))?;
    }
    Ok(())
}

/// ACL LOAD: replace all users and roles with the ACL file's (roles are
/// read first, so users can name any of them). Nothing changes if the file
/// has any error. Clients of the replaced users are disconnected.
pub fn load_file() -> Result<(), String> {
    let path = store::aclfile().unwrap_or_default();
    let content = std::fs::read(&path).map_err(|e| {
        format!(
            "Error loading ACLs, opening file '{}': {}",
            path,
            io_reason(&e)
        )
    })?;
    let pubsub = store::pubsub_default_all();
    let mut users: BTreeMap<String, Arc<User>> = BTreeMap::new();
    let mut roles = RoleMap::new();
    let mut errors = String::new();
    let lines: Vec<(usize, Vec<Vec<u8>>)> = content
        .split(|&c| c == b'\n')
        .enumerate()
        .filter_map(|(i, raw)| {
            let line = trim(raw, b" \t\r\n");
            (!line.is_empty()).then(|| {
                let argv = line.split(|&c| c == b' ').map(<[u8]>::to_vec).collect();
                (i + 1, argv)
            })
        })
        .collect();
    // First pass: roles.
    for (linenum, argv) in &lines {
        if argv[0] != b"role" {
            continue;
        }
        let Some(name) = argv.get(1) else {
            errors.push_str(&format!(
                "{}:{}: role line requires a role name. ",
                path, linenum
            ));
            continue;
        };
        let name_text = String::from_utf8_lossy(name).into_owned();
        if let Some(e) = role_name_error(name) {
            errors.push_str(&format!(
                "{}:{}: invalid role name '{}': {}. ",
                path, linenum, name_text, e
            ));
            continue;
        }
        if roles.contains_key(&name_text) {
            errors.push_str(&format!(
                "WARNING: Duplicate role '{}' found on line {}. ",
                name_text, linenum
            ));
            continue;
        }
        match Role::new(&name_text, pubsub).apply_all(&argv[2..], pubsub) {
            Ok(r) => {
                roles.insert(name_text, Arc::new(r));
            }
            Err(e) => errors.push_str(&format!("{}:{}: {}. ", path, linenum, e)),
        }
    }
    // Second pass: users.
    for (linenum, argv) in &lines {
        let linenum = *linenum;
        if argv[0] == b"role" {
            continue;
        }
        if argv[0] != b"user" {
            errors.push_str(&format!(
                "{}:{} should start with user or role keyword. ",
                path, linenum
            ));
            continue;
        }
        if argv.len() < 2 {
            errors.push_str(&format!(
                "{}:{} should start with user keyword followed by the username. ",
                path, linenum
            ));
            continue;
        }
        let name = String::from_utf8_lossy(&argv[1]).into_owned();
        if has_space(&argv[1]) {
            errors.push_str(&format!(
                "'{}:{}: username '{}' contains invalid characters. ",
                path, linenum, name
            ));
            continue;
        }
        if users.contains_key(&name) {
            errors.push_str(&format!(
                "WARNING: Duplicate user '{}' found on line {}. ",
                name, linenum
            ));
            continue;
        }
        let mut u = User::new(&name, pubsub);
        let merged = match merge_selector_args(&argv[2..]) {
            Ok(m) => m,
            Err(_) => {
                errors.push_str(&format!(
                    "{}:{}: Unmatched parenthesis in selector definition.",
                    path, linenum
                ));
                Vec::new()
            }
        };
        let mut syntax_error = false;
        for op in &merged {
            let op = trim(op, b"\t\r\n");
            if let Err(e) = u.apply_with_roles(op, pubsub, &roles) {
                if e == RuleError::UnknownCommand {
                    errors.push_str(&format!(
                        "{}:{}: Error in applying operation '{}': {}. ",
                        path,
                        linenum,
                        String::from_utf8_lossy(op),
                        e.message()
                    ));
                } else if !syntax_error {
                    errors.push_str(&format!("{}:{}: {}. ", path, linenum, e.message()));
                    syntax_error = true;
                }
            }
        }
        users.insert(name, Arc::new(u));
    }
    if !errors.is_empty() {
        errors.push_str(
            "WARNING: ACL errors detected, no change to the previously active ACL rules was performed",
        );
        return Err(errors);
    }
    users
        .entry("default".to_string())
        .or_insert_with(|| Arc::new(User::new_default()));
    let old_users = store::all_users();
    store::replace_all(users, roles);
    // As in Valkey, only affected clients are dropped: those of users that
    // no longer exist, and subscribers that lost access to their channels.
    store::for_each_control(|c| c.kill_clients_of(&|u| store::get_user(u).is_none()));
    for old in old_users {
        if let Some(new) = store::get_user(&old.name) {
            store::kill_pubsub_if_needed(&old, &new);
        }
    }
    Ok(())
}

/// ACL SAVE: write all users to the ACL file (via a temp file + rename).
pub fn save_file() -> Result<(), String> {
    let path = store::aclfile().unwrap_or_default();
    let mut content = Vec::new();
    for r in store::all_roles() {
        content.extend_from_slice(&role_line(&r));
        content.push(b'\n');
    }
    for u in store::all_users() {
        content.extend_from_slice(&user_line(&u));
        content.push(b'\n');
    }
    let tmp = format!("{}.tmp-{}", path, std::process::id());
    let write = || -> std::io::Result<()> {
        use std::io::Write;
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(&content)?;
        f.sync_all()?;
        std::fs::rename(&tmp, &path)
    };
    write().map_err(|e| {
        let _ = std::fs::remove_file(&tmp);
        e.to_string()
    })
}

fn trim<'a>(s: &'a [u8], chars: &[u8]) -> &'a [u8] {
    let start = s.iter().position(|c| !chars.contains(c)).unwrap_or(s.len());
    let end = s
        .iter()
        .rposition(|c| !chars.contains(c))
        .map_or(start, |e| e + 1);
    &s[start..end.max(start)]
}

/// strerror-style text for an I/O error.
fn io_reason(e: &std::io::Error) -> String {
    match e.kind() {
        std::io::ErrorKind::NotFound => "No such file or directory".into(),
        std::io::ErrorKind::PermissionDenied => "Permission denied".into(),
        _ => e.to_string(),
    }
}
