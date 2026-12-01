//! The lock that serializes command execution on the store.
//!
//! Commands hold it for about a microsecond, so how waiters wait matters
//! more than the critical section. A fair async mutex hands the lock to a
//! parked task, and until that task's worker thread wakes up (tens of
//! microseconds, more under virtualization) nobody can use it: under load
//! the server ran at the speed of thread wake-ups. Here a waiter first
//! spins, retrying the lock; only when the holder keeps it longer (a
//! script, a big KEYS, FLUSHALL, a pipeline batch behind many others) does
//! it go to sleep, and a sleeper that is woken competes again instead of
//! being handed the lock, so the lock is never reserved for a thread that
//! is not running.

use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::Notify;

use super::Store;

/// How long a waiter spins before sleeping: far above a normal command or
/// pipeline batch, far below anything a client would notice.
const SPIN_LIMIT: Duration = Duration::from_micros(1000);
/// After this long, a spinning waiter also yields its thread between
/// retries (the holder may be waiting for a CPU).
const YIELD_AFTER: Duration = Duration::from_micros(20);
/// Retries between clock reads while spinning.
const SPINS_PER_CHECK: u32 = 64;

pub struct StoreLock {
    /// Taken (true) while a guard exists; waiters spin on it.
    locked: AtomicBool,
    /// The store while nobody holds it. Only the thread that set `locked`
    /// touches it, so this mutex is never contended.
    slot: Mutex<Option<Box<Store>>>,
    /// Waiters that gave up spinning.
    sleepers: AtomicUsize,
    wake: Notify,
}

/// Exclusive access to the store; releases the lock when dropped. `L` is
/// how the guard refers to its lock: borrowed, or shared ownership for a
/// guard that outlives the borrow (kept between pipelined commands).
pub struct StoreGuard<L: Deref<Target = StoreLock>> {
    lock: L,
    store: Option<Box<Store>>,
}

pub type OwnedStoreGuard = StoreGuard<Arc<StoreLock>>;

impl<L: Deref<Target = StoreLock>> Deref for StoreGuard<L> {
    type Target = Store;
    fn deref(&self) -> &Store {
        self.store.as_deref().expect("store guard holds the store")
    }
}

impl<L: Deref<Target = StoreLock>> std::ops::DerefMut for StoreGuard<L> {
    fn deref_mut(&mut self) -> &mut Store {
        self.store
            .as_deref_mut()
            .expect("store guard holds the store")
    }
}

impl<L: Deref<Target = StoreLock>> Drop for StoreGuard<L> {
    fn drop(&mut self) {
        let lock = &*self.lock;
        *lock.slot.lock().unwrap_or_else(|e| e.into_inner()) = self.store.take();
        lock.locked.store(false, Ordering::SeqCst);
        if lock.sleepers.load(Ordering::SeqCst) > 0 {
            lock.wake.notify_one();
        }
    }
}

/// Counts a sleeping waiter for as long as it exists (also when its
/// future is dropped while asleep).
struct Sleeper<'a>(&'a AtomicUsize);

impl<'a> Sleeper<'a> {
    fn new(count: &'a AtomicUsize) -> Self {
        count.fetch_add(1, Ordering::SeqCst);
        Self(count)
    }
}

impl Drop for Sleeper<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl StoreLock {
    pub fn new(store: Store) -> Self {
        Self {
            locked: AtomicBool::new(false),
            slot: Mutex::new(Some(Box::new(store))),
            sleepers: AtomicUsize::new(0),
            wake: Notify::new(),
        }
    }

    /// The lock if it is free right now.
    pub fn try_lock(&self) -> Option<StoreGuard<&StoreLock>> {
        self.try_take()
            .map(|store| StoreGuard { lock: self, store })
    }

    pub async fn lock(&self) -> StoreGuard<&StoreLock> {
        let store = self.take().await;
        StoreGuard { lock: self, store }
    }

    /// `try_lock` for a guard that keeps the lock alive.
    pub fn try_lock_owned(self: &Arc<Self>) -> Option<OwnedStoreGuard> {
        self.try_take().map(|store| StoreGuard {
            lock: Arc::clone(self),
            store,
        })
    }

    /// `lock` for a guard that keeps the lock alive.
    pub async fn lock_owned(self: &Arc<Self>) -> OwnedStoreGuard {
        let store = self.take().await;
        StoreGuard {
            lock: Arc::clone(self),
            store,
        }
    }

    /// Acquire: the store moves out of the slot until the guard drops.
    fn try_take(&self) -> Option<Option<Box<Store>>> {
        if self.locked.load(Ordering::Relaxed) || self.locked.swap(true, Ordering::SeqCst) {
            return None;
        }
        Some(self.slot.lock().unwrap_or_else(|e| e.into_inner()).take())
    }

    async fn take(&self) -> Option<Box<Store>> {
        loop {
            if let Some(store) = self.spin() {
                return store;
            }
            // Held for long: sleep until a release. Registering before the
            // last attempt means a release in between still wakes us.
            let sleeper = Sleeper::new(&self.sleepers);
            let notified = self.wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(store) = self.try_take() {
                return store;
            }
            notified.await;
            drop(sleeper);
        }
    }

    /// Retry for up to SPIN_LIMIT.
    fn spin(&self) -> Option<Option<Box<Store>>> {
        if let Some(store) = self.try_take() {
            return Some(store);
        }
        let start = Instant::now();
        loop {
            for _ in 0..SPINS_PER_CHECK {
                std::hint::spin_loop();
                if let Some(store) = self.try_take() {
                    return Some(store);
                }
            }
            let waited = start.elapsed();
            if waited >= SPIN_LIMIT {
                return None;
            }
            if waited >= YIELD_AFTER {
                std::thread::yield_now();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn serializes_and_survives_long_holders() {
        let lock = Arc::new(StoreLock::new(Store::new(1)));
        // A long holder: waiters give up spinning and sleep.
        let guard = lock.lock_owned().await;
        let waiters: Vec<_> = (0..8)
            .map(|_| {
                let lock = Arc::clone(&lock);
                tokio::spawn(async move {
                    lock.lock().await.last_save += 1;
                })
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(lock.try_lock().is_none());
        assert!(lock.try_lock_owned().is_none());
        drop(guard);
        for w in waiters {
            w.await.unwrap();
        }
        // Many short holders.
        let tasks: Vec<_> = (0..16)
            .map(|_| {
                let lock = Arc::clone(&lock);
                tokio::spawn(async move {
                    for i in 0..1000 {
                        if i % 2 == 0 {
                            lock.lock().await.last_save += 1;
                        } else {
                            lock.lock_owned().await.last_save += 1;
                        }
                    }
                })
            })
            .collect();
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(lock.lock().await.last_save, 16_008);
        assert_eq!(lock.sleepers.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn abandoned_waiter_passes_the_wake_up_on() {
        let lock = Arc::new(StoreLock::new(Store::new(1)));
        let guard = lock.lock().await;
        // A waiter that gives up (like a select! branch losing).
        let abandoned = tokio::time::timeout(Duration::from_millis(5), lock.lock()).await;
        assert!(abandoned.is_err());
        assert_eq!(lock.sleepers.load(Ordering::SeqCst), 0);
        let other = {
            let lock = Arc::clone(&lock);
            tokio::spawn(async move {
                lock.lock().await.last_save = 7;
            })
        };
        tokio::task::yield_now().await;
        drop(guard);
        other.await.unwrap();
        assert_eq!(lock.lock().await.last_save, 7);
    }
}
