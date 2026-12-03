//! A generational slab.
//!
//! The reactor stores one entry per registered file descriptor and hands the
//! index to the kernel inside `epoll_event::u64`. When an fd is deregistered the
//! slot is reused — and that is exactly where a subtle bug lives:
//!
//! ```text
//!  t0  register fd=7  → slot 3, generation 0, token 0x0000_0003
//!  t1  deregister     → slot 3 free
//!  t2  register fd=9  → slot 3, generation 1, token 0x0001_0003
//!  t3  epoll returns  → token 0x0000_0003   (a stale event for the OLD fd)
//! ```
//!
//! A plain index would look up slot 3 and wake fd 9's task — a spurious wake at
//! best, cross-talk at worst. The generation counter is what makes the stale
//! token recognisably stale: it encodes generation 0, the slot now says 1, so
//! the lookup fails cleanly.
//!
//! This is the same trick `slotmap` uses, implemented in ~150 lines so the
//! reactor stays dependency-free.

use std::fmt;

/// A stable handle to a slab entry.
///
/// The `index` is the slot, the `generation` counts how many times the slot has
/// been reused. Both together form a unique 64-bit token.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct Key(u64);

impl Key {
    /// Packs `index` and `generation` into one token, so it can be stored in
    /// `epoll_event::u64` without a side table.
    pub(crate) const fn new(index: u32, generation: u32) -> Self {
        Self(((generation as u64) << 32) | (index as u64))
    }

    /// Reconstructs a key from an `epoll` token.
    pub(crate) const fn from_raw(raw: u64) -> Self {
        Self(raw)
    }

    /// The raw 64-bit token.
    pub(crate) const fn raw(self) -> u64 {
        self.0
    }

    /// The slot index.
    const fn index(self) -> u32 {
        (self.0 & 0xFFFF_FFFF) as u32
    }

    /// The generation.
    const fn generation(self) -> u32 {
        (self.0 >> 32) as u32
    }
}

impl fmt::Debug for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Key({}@{})", self.index(), self.generation())
    }
}

/// A slot: either a live value with a generation, or the next free index.
struct Slot<T> {
    generation: u32,
    value: Option<T>,
    /// `Some(next)` when free; `None` when occupied.
    next_free: Option<u32>,
}

/// A slab with O(1) insert, remove and lookup, and ABA-safe keys.
pub(crate) struct Slab<T> {
    slots: Vec<Slot<T>>,
    free_head: Option<u32>,
    len: usize,
}

impl<T> Slab<T> {
    /// Creates an empty slab without allocating.
    pub(crate) const fn new() -> Self {
        Self {
            slots: Vec::new(),
            free_head: None,
            len: 0,
        }
    }

    /// Number of occupied slots.
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// Inserts `value` and returns its key.
    pub(crate) fn insert(&mut self, value: T) -> Key {
        self.len += 1;
        if let Some(head) = self.free_head {
            let slot = &mut self.slots[head as usize];
            debug_assert!(slot.value.is_none());
            self.free_head = slot.next_free;
            slot.next_free = None;
            slot.value = Some(value);
            // `generation` was already bumped on removal, so the key changes
            // even though the index is reused.
            return Key::new(head, slot.generation);
        }
        let index = u32::try_from(self.slots.len()).expect("slab exhausted 2^32 slots");
        // Generation starts at 0; the first key is generation 0.
        self.slots.push(Slot {
            generation: 0,
            value: Some(value),
            next_free: None,
        });
        Key::new(index, 0)
    }

    /// Inserts a value produced from its own key.
    ///
    /// Useful when the value must know the key it will be stored under (the
    /// reactor's registrations carry their `epoll` token).
    pub(crate) fn insert_with(&mut self, make: impl FnOnce(Key) -> T) -> Key {
        self.len += 1;
        let (index, generation) = if let Some(head) = self.free_head {
            let slot = &mut self.slots[head as usize];
            debug_assert!(slot.value.is_none());
            self.free_head = slot.next_free;
            slot.next_free = None;
            (head, slot.generation)
        } else {
            let index = u32::try_from(self.slots.len()).expect("slab exhausted 2^32 slots");
            self.slots.push(Slot {
                generation: 0,
                value: None,
                next_free: None,
            });
            (index, 0)
        };
        let key = Key::new(index, generation);
        self.slots[index as usize].value = Some(make(key));
        key
    }

    /// Removes the value named by `key`.
    ///
    /// Returns `None` for a stale key (wrong generation) or a free slot.
    pub(crate) fn remove(&mut self, key: Key) -> Option<T> {
        let index = key.index() as usize;
        let slot = self.slots.get_mut(index)?;
        if slot.generation != key.generation() {
            return None;
        }
        let value = slot.value.take()?;
        // Bump the generation *before* pushing the slot back on the free list:
        // any token minted after this point must be distinguishable.
        slot.generation = slot.generation.wrapping_add(1);
        slot.next_free = self.free_head;
        self.free_head = Some(key.index());
        self.len -= 1;
        Some(value)
    }

    /// Borrows the value named by `key`.
    pub(crate) fn get(&self, key: Key) -> Option<&T> {
        let slot = self.slots.get(key.index() as usize)?;
        if slot.generation != key.generation() {
            return None;
        }
        slot.value.as_ref()
    }

    /// Mutably borrows the value named by `key`.
    pub(crate) fn get_mut(&mut self, key: Key) -> Option<&mut T> {
        let slot = self.slots.get_mut(key.index() as usize)?;
        if slot.generation != key.generation() {
            return None;
        }
        slot.value.as_mut()
    }

    /// Iterates over live `(key, &value)` pairs.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (Key, &T)> {
        self.slots.iter().enumerate().filter_map(|(index, slot)| {
            slot.value
                .as_ref()
                .map(|value| (Key::new(index as u32, slot.generation), value))
        })
    }

    /// Iterates mutably over live `(key, &mut value)` pairs.
    pub(crate) fn iter_mut(&mut self) -> impl Iterator<Item = (Key, &mut T)> {
        self.slots.iter_mut().enumerate().filter_map(|(index, slot)| {
            let generation = slot.generation;
            slot.value
                .as_mut()
                .map(|value| (Key::new(index as u32, generation), value))
        })
    }
}

impl<T> Default for Slab<T> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn insert_get_remove() {
        let mut slab = Slab::new();
        let a = slab.insert("a");
        let b = slab.insert("b");
        assert_eq!(slab.get(a), Some(&"a"));
        assert_eq!(slab.get(b), Some(&"b"));
        assert_eq!(slab.remove(a), Some("a"));
        assert_eq!(slab.get(a), None);
        assert_eq!(slab.remove(a), None);
        assert_eq!(slab.len(), 1);
    }

    #[test]
    fn stale_key_after_reuse_is_rejected() {
        let mut slab = Slab::new();
        let old = slab.insert(1);
        slab.remove(old);
        let new = slab.insert(2);

        // Same slot, different generation.
        assert_eq!(old.index(), new.index());
        assert_ne!(old, new);
        // The stale key must not resolve to the new value.
        assert_eq!(slab.get_mut(old), None, "stale key must be rejected");
        assert_eq!(slab.get(old), None);
        assert_eq!(slab.get(new), Some(&2));
    }

    #[test]
    fn raw_roundtrip() {
        let key = Key::new(0xDEAD_BEEF, 0x1234_5678);
        assert_eq!(Key::from_raw(key.raw()), key);
        assert_eq!(key.index(), 0xDEAD_BEEF);
        assert_eq!(key.generation(), 0x1234_5678);
    }

    #[test]
    fn iteration_skips_free_slots() {
        let mut slab = Slab::new();
        let a = slab.insert(1);
        let b = slab.insert(2);
        slab.remove(a);
        let pairs: Vec<_> = slab.iter().map(|(_, v)| *v).collect();
        assert_eq!(pairs, vec![2]);
        assert!(slab.iter().any(|(k, _)| k == b));
    }
}
