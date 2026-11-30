//! The global user registry and ACL settings.
//!
//! Users are immutable `Arc<User>` snapshots in a map; changing a user
//! replaces its snapshot and bumps a generation counter. Connections cache
//! their user's snapshot in a [`UserHandle`] and only consult the map when
//! the generation changed, so a permission check costs one atomic load plus
//! bit tests.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, RwLock, Weak};

use bytes::Bytes;

use super::user::User;

static USERS: LazyLock<RwLock<BTreeMap<String, Arc<User>>>> = LazyLock::new(|| {
    let mut m = BTreeMap::new();
    m.insert("default".to_string(), Arc::new(User::new_default()));
    RwLock::new(m)
});

static GENERATION: AtomicU64 = AtomicU64::new(1);

/// `acl-pubsub-default`: whether new users get `allchannels`.
static PUBSUB_DEFAULT_ALL: AtomicBool = AtomicBool::new(false);

/// `aclfile`, if configured.
static ACLFILE: RwLock<Option<String>> = RwLock::new(None);

pub fn pubsub_default_all() -> bool {
    PUBSUB_DEFAULT_ALL.load(Ordering::Relaxed)
}

pub fn set_pubsub_default_all(all: bool) {
    PUBSUB_DEFAULT_ALL.store(all, Ordering::Relaxed);
}

pub fn aclfile() -> Option<String> {
    ACLFILE.read().ok().and_then(|f| f.clone())
}

pub fn set_aclfile(path: Option<String>) {
    if let Ok(mut f) = ACLFILE.write() {
        *f = path;
    }
}

fn read() -> std::sync::RwLockReadGuard<'static, BTreeMap<String, Arc<User>>> {
    USERS.read().unwrap_or_else(|e| e.into_inner())
}

fn write() -> std::sync::RwLockWriteGuard<'static, BTreeMap<String, Arc<User>>> {
    USERS.write().unwrap_or_else(|e| e.into_inner())
}

pub fn get_user(name: &str) -> Option<Arc<User>> {
    read().get(name).cloned()
}

/// All users in name order.
pub fn all_users() -> Vec<Arc<User>> {
    read().values().cloned().collect()
}

/// Insert or replace a user.
pub fn put_user(user: User) {
    write().insert(user.name.clone(), Arc::new(user));
    GENERATION.fetch_add(1, Ordering::Release);
}

/// Remove a user; returns whether it existed.
pub fn remove_user(name: &str) -> bool {
    let removed = write().remove(name).is_some();
    if removed {
        GENERATION.fetch_add(1, Ordering::Release);
    }
    removed
}

/// Replace every user at once (ACL LOAD).
pub fn replace_all(users: BTreeMap<String, Arc<User>>) {
    *write() = users;
    GENERATION.fetch_add(1, Ordering::Release);
}

/// Modify a user in place (creating it if `create`), returning the old and
/// new snapshots.
pub fn update_user(
    name: &str,
    f: impl FnOnce(&User) -> Result<User, String>,
) -> Result<(Option<Arc<User>>, Arc<User>), String> {
    let mut users = write();
    let old = users.get(name).cloned();
    let base = match &old {
        Some(u) => (**u).clone(),
        None => User::new(name, pubsub_default_all()),
    };
    let new = Arc::new(f(&base)?);
    users.insert(name.to_string(), Arc::clone(&new));
    GENERATION.fetch_add(1, Ordering::Release);
    Ok((old, new))
}

/// A connection's view of its user, refreshed only when users change.
#[derive(Debug)]
pub struct UserHandle {
    name: String,
    generation: u64,
    user: Option<Arc<User>>,
}

impl UserHandle {
    pub fn new(name: &str) -> Self {
        UserHandle {
            name: name.to_string(),
            generation: 0,
            user: None,
        }
    }

    pub fn set(&mut self, name: &str) {
        if self.name != name {
            self.name = name.to_string();
            self.generation = 0;
        }
    }

    /// The user's current definition (`None` if it was deleted).
    pub fn get(&mut self) -> Option<&Arc<User>> {
        let g = GENERATION.load(Ordering::Acquire);
        if g != self.generation {
            self.user = get_user(&self.name);
            self.generation = g;
        }
        self.user.as_ref()
    }
}

/// Server-side operations on connected clients that ACL changes trigger.
pub trait ClientControl: Send + Sync {
    /// Disconnect every client authenticated as one of `users`.
    fn kill_clients_of(&self, users: &dyn Fn(&str) -> bool);
    /// Disconnect pub/sub clients of `user` whose subscriptions `allowed`
    /// rejects (it gets the client's channels and patterns).
    fn kill_pubsub_clients_of(&self, user: &str, allowed: &dyn Fn(&[Bytes], &[Bytes]) -> bool);
}

static CONTROLS: Mutex<Vec<Weak<dyn ClientControl>>> = Mutex::new(Vec::new());

/// Register a server so ACL changes can disconnect its clients.
pub fn register_client_control(c: Weak<dyn ClientControl>) {
    if let Ok(mut v) = CONTROLS.lock() {
        v.retain(|w| w.strong_count() > 0);
        v.push(c);
    }
}

pub fn for_each_control(f: impl Fn(&dyn ClientControl)) {
    let controls: Vec<Arc<dyn ClientControl>> = CONTROLS
        .lock()
        .map(|v| v.iter().filter_map(Weak::upgrade).collect())
        .unwrap_or_default();
    for c in controls {
        f(c.as_ref());
    }
}

/// Disconnect the clients of `user` (deleted or replaced).
pub fn kill_user_clients(user: &str) {
    for_each_control(|c| c.kill_clients_of(&|u| u == user));
}

/// After `user` changed from `old` to `new`: disconnect its pub/sub clients
/// subscribed to channels it may no longer use (Redis's
/// ACLKillPubsubClientsIfNeeded).
pub fn kill_pubsub_if_needed(old: &User, new: &User) {
    if new.selectors.iter().any(|s| s.allchannels) {
        return;
    }
    let upcoming: Vec<Vec<u8>> = new
        .selectors
        .iter()
        .flat_map(|s| s.channels.iter().cloned())
        .collect();
    let superset = old
        .selectors
        .iter()
        .all(|s| !s.allchannels && s.channels.iter().all(|c| upcoming.contains(c)));
    if superset {
        return;
    }
    let allowed = |channels: &[Bytes], patterns: &[Bytes]| {
        patterns
            .iter()
            .all(|p| super::selector::channel_in_list(&upcoming, p, true))
            && channels
                .iter()
                .all(|c| super::selector::channel_in_list(&upcoming, c, false))
    };
    for_each_control(|c| c.kill_pubsub_clients_of(&new.name, &allowed));
}
