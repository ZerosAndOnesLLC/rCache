use super::store::Store;
use std::time::{Duration, Instant};

const MAX_CYCLE_DURATION: Duration = Duration::from_millis(25);
/// Hard cap on how long a single database's expire pass may run. Without this,
/// a database with many about-to-expire keys could consume the entire global
/// budget and starve subsequent DBs.
const MAX_PER_DB_DURATION: Duration = Duration::from_millis(10);

/// Volatile hashes visited, and hash fields deleted at most, per database
/// per cycle.
const FIELD_KEYS_PER_CYCLE: usize = 64;
const FIELDS_PER_CYCLE: usize = 1024;

/// Manages active key expiration across all databases.
pub struct ExpirationManager {
    sample_size: usize,
}

impl ExpirationManager {
    pub fn new(sample_size: usize) -> Self {
        Self { sample_size }
    }

    /// Run one expiration cycle across all databases.
    /// Repeats sampling if >25% of sampled keys were expired (Redis behavior).
    /// Time-budgeted to avoid starving command processing.
    pub fn run_cycle(&self, store: &mut Store) {
        super::clock::refresh_lru_clock();
        let start = Instant::now();
        for db_index in 0..store.db_count() {
            let db = store.db_mut(db_index);
            // Hash fields first: a bounded batch per database per cycle.
            db.expire_fields_cycle(FIELD_KEYS_PER_CYCLE, FIELDS_PER_CYCLE);
            if db.expires_len() == 0 {
                continue;
            }
            let db_start = Instant::now();
            loop {
                if start.elapsed() >= MAX_CYCLE_DURATION {
                    return;
                }
                if db_start.elapsed() >= MAX_PER_DB_DURATION {
                    break;
                }
                let deleted = db.expire_cycle(self.sample_size);
                // If more than 25% were expired, repeat
                if deleted > 0 && deleted * 4 >= self.sample_size {
                    continue;
                }
                break;
            }
        }
    }
}
