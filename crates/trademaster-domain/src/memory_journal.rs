//! Undo-logged storage giving the reference engine all-or-nothing operations.

use std::collections::BTreeMap;
use std::ops::Deref;

/// Ordered map whose changes since a mark can be undone.
///
/// Reads go through `Deref`; there is deliberately no `DerefMut`, so every write is journaled.
#[derive(Debug, Clone)]
pub(super) struct TxMap<K, V> {
    map: BTreeMap<K, V>,
    undo: Vec<(K, Option<V>)>,
    recording: bool,
}

impl<K: Ord, V> TxMap<K, V> {
    pub(super) const fn new() -> Self {
        Self {
            map: BTreeMap::new(),
            undo: Vec::new(),
            recording: false,
        }
    }
}

impl<K, V> Deref for TxMap<K, V> {
    type Target = BTreeMap<K, V>;

    fn deref(&self) -> &Self::Target {
        &self.map
    }
}

impl<K: Ord + Clone, V: Clone> TxMap<K, V> {
    fn log(&mut self, key: &K) {
        if self.recording {
            self.undo.push((key.clone(), self.map.get(key).cloned()));
        }
    }

    pub(super) fn insert(&mut self, key: K, value: V) {
        self.log(&key);
        self.map.insert(key, value);
    }

    pub(super) fn remove(&mut self, key: &K) -> Option<V> {
        self.log(key);
        self.map.remove(key)
    }

    pub(super) fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        self.log(key);
        self.map.get_mut(key)
    }

    pub(super) fn get_or_insert_with(&mut self, key: K, value: impl FnOnce() -> V) -> &mut V {
        self.log(&key);
        self.map.entry(key).or_insert_with(value)
    }

    /// Starts recording if necessary and returns the current undo position.
    pub(super) fn mark(&mut self) -> usize {
        self.recording = true;
        self.undo.len()
    }

    /// Restores the contents the map had at `mark`.
    pub(super) fn undo_to(&mut self, mark: usize) {
        while self.undo.len() > mark {
            if let Some((key, previous)) = self.undo.pop() {
                match previous {
                    Some(value) => self.map.insert(key, value),
                    None => self.map.remove(&key),
                };
            }
        }
    }

    /// Ends recording once the outermost operation has finished.
    pub(super) fn stop_recording(&mut self) {
        self.recording = false;
        self.undo.clear();
    }
}
