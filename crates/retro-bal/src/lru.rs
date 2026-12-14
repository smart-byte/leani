//! A small least-recently-used map for open files.

use std::{collections::HashMap, hash::Hash};

/// At most `capacity` values; inserting past it drops the one used least
/// recently.
#[derive(Debug)]
pub struct Lru<K, V> {
    capacity: usize,
    tick: u64,
    entries: HashMap<K, (V, u64)>,
}

impl<K: Copy + Eq + Hash, V: Clone> Lru<K, V> {
    /// A map of at most `capacity` values, at least one.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            tick: 0,
            entries: HashMap::new(),
        }
    }

    /// The value at `key`, which counts as its use.
    pub fn get(&mut self, key: &K) -> Option<V> {
        self.tick += 1;
        let tick = self.tick;
        self.entries.get_mut(key).map(|(value, used)| {
            *used = tick;
            value.clone()
        })
    }

    /// Insert `value` at `key`, dropping the value used least recently once
    /// the map holds more than its capacity.
    pub fn insert(&mut self, key: K, value: V) {
        self.tick += 1;
        self.entries.insert(key, (value, self.tick));
        if self.entries.len() > self.capacity
            && let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, (_, used))| *used)
                .map(|(key, _)| *key)
        {
            self.entries.remove(&oldest);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Lru;

    /// The map holds at most its capacity: an insert past it drops the value
    /// used least recently, and a read counts as a use.
    #[test]
    fn an_insert_past_the_capacity_drops_the_least_recently_used() {
        let mut open = Lru::new(2);
        open.insert(1, "one");
        open.insert(2, "two");
        assert_eq!(open.get(&1), Some("one"));
        open.insert(3, "three");
        assert_eq!(open.get(&2), None, "used least recently");
        assert_eq!((open.get(&1), open.get(&3)), (Some("one"), Some("three")));
    }
}
