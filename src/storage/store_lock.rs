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

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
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

/// Exclusive access to the store; releases the lock when dropped.
pub struct StoreGuard<'a> {
    lock: &'a StoreLock,
    store: Option<Box<Store>>,
}

impl std::ops::Deref for StoreGuard<'_> {
    type Target = Store;
    fn deref(&self) -> &Store {
        self.store.as_deref().expect("store guard holds the store")
    }
}

impl std::ops::DerefMut for StoreGuard<'_> {
    fn deref_mut(&mut self) -> &mut Store {
        self.store
            .as_deref_mut()
            .expect("store guard holds the store")
    }
}

impl Drop for StoreGuard<'_> {
    fn drop(&mut self) {
        *self.lock.slot.lock().unwrap_or_else(|e| e.into_inner()) = self.store.take();
        self.lock.locked.store(false, Ordering::SeqCst);
        if self.lock.sleepers.load(Ordering::SeqCst) > 0 {
            self.lock.wake.notify_one();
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
    pub fn try_lock(&self) -> Option<StoreGuard<'_>> {
        if self.locked.load(Ordering::Relaxed) || self.locked.swap(true, Ordering::SeqCst) {
            return None;
        }
        let store = self.slot.lock().unwrap_or_else(|e| e.into_inner()).take();
        Some(StoreGuard { lock: self, store })
    }

    pub async fn lock(&self) -> StoreGuard<'_> {
        loop {
            if let Some(guard) = self.spin() {
                return guard;
            }
            // Held for long: sleep until a release. Registering before the
            // last attempt means a release in between still wakes us.
            let sleeper = Sleeper::new(&self.sleepers);
            let notified = self.wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(guard) = self.try_lock() {
                return guard;
            }
            notified.await;
            drop(sleeper);
        }
    }

    /// Retry for up to SPIN_LIMIT.
    fn spin(&self) -> Option<StoreGuard<'_>> {
        if let Some(guard) = self.try_lock() {
            return Some(guard);
        }
        let start = Instant::now();
        loop {
            for _ in 0..SPINS_PER_CHECK {
                std::hint::spin_loop();
                if let Some(guard) = self.try_lock() {
                    return Some(guard);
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
    use std::sync::Arc;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn serializes_and_survives_long_holders() {
        let lock = Arc::new(StoreLock::new(Store::new(1)));
        // A long holder: waiters give up spinning and sleep.
        let guard = lock.lock().await;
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
        drop(guard);
        for w in waiters {
            w.await.unwrap();
        }
        // Many short holders.
        let tasks: Vec<_> = (0..16)
            .map(|_| {
                let lock = Arc::clone(&lock);
                tokio::spawn(async move {
                    for _ in 0..1000 {
                        lock.lock().await.last_save += 1;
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
