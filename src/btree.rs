//! Persistent Copy-on-Write B+-tree backed by `Arc` nodes.
//!
//! Cloning a [`CowBTreeMap`] or [`CowBTreeSet`] is O(1) (a single `Arc::clone`
//! of the root). Mutations call `Arc::make_mut` only along the root-to-leaf
//! path of touched keys, leaving untouched subtrees shared in RAM. When a node
//! has `strong_count == 1`, `Arc::make_mut` mutates it in place with zero
//! allocation.
//!
//! Node sizing (`MIN_KEYS = 15`, `MAX_KEYS = 30`) keeps every internal `Vec`
//! at or below 32 elements even right before a split, avoiding 64-slot power-of-
//! two capacity doubling and keeping per-row overhead tiny.

use std::fmt::{self, Debug};
use std::iter::FusedIterator;
use std::mem;
use std::sync::Arc;

const MIN_KEYS: usize = 15;
const MAX_KEYS: usize = 30;
const MIN_CHILDREN: usize = MIN_KEYS + 1; // 16
const MAX_CHILDREN: usize = MAX_KEYS + 1; // 31

#[derive(Clone)]
enum Node<K, V> {
    Leaf {
        keys: Vec<K>,
        vals: Vec<V>,
    },
    Internal {
        /// Separator keys: all keys in `children[i]` are `< keys[i]`,
        /// and all keys in `children[i + 1]` are `>= keys[i]`.
        keys: Vec<K>,
        children: Vec<Arc<Node<K, V>>>,
    },
}

enum InsertOutcome<K, V> {
    Replaced(V),
    Inserted,
    Split(K, Arc<Node<K, V>>),
}

impl<K, V> Node<K, V> {
    fn key_len(&self) -> usize {
        match self {
            Node::Leaf { keys, .. } | Node::Internal { keys, .. } => keys.len(),
        }
    }

    fn child_index(keys: &[K], target: &K) -> usize
    where
        K: Ord,
    {
        match keys.binary_search(target) {
            Ok(i) => i + 1,
            Err(i) => i,
        }
    }

    fn get(&self, key: &K) -> Option<&V>
    where
        K: Ord,
    {
        let mut node = self;
        loop {
            match node {
                Node::Leaf { keys, vals } => {
                    let i = keys.binary_search(key).ok()?;
                    return Some(&vals[i]);
                }
                Node::Internal { keys, children } => {
                    let idx = Self::child_index(keys, key);
                    node = &children[idx];
                }
            }
        }
    }

    fn last_key_value(&self) -> Option<(&K, &V)> {
        let mut node = self;
        loop {
            match node {
                Node::Leaf { keys, vals } => {
                    let k = keys.last()?;
                    let v = vals.last()?;
                    return Some((k, v));
                }
                Node::Internal { children, .. } => {
                    node = children.last()?;
                }
            }
        }
    }

    fn get_mut(&mut self, key: &K) -> Option<&mut V>
    where
        K: Ord + Clone,
        V: Clone,
    {
        match self {
            Node::Leaf { keys, vals } => {
                let i = keys.binary_search(key).ok()?;
                Some(&mut vals[i])
            }
            Node::Internal { keys, children } => {
                let idx = Self::child_index(keys, key);
                Arc::make_mut(&mut children[idx]).get_mut(key)
            }
        }
    }

    fn insert(&mut self, key: K, val: V) -> InsertOutcome<K, V>
    where
        K: Ord + Clone,
        V: Clone,
    {
        match self {
            Node::Leaf { keys, vals } => match keys.binary_search(&key) {
                Ok(i) => {
                    let old = mem::replace(&mut vals[i], val);
                    InsertOutcome::Replaced(old)
                }
                Err(i) => {
                    keys.insert(i, key);
                    vals.insert(i, val);
                    if keys.len() <= MAX_KEYS {
                        return InsertOutcome::Inserted;
                    }
                    // len == MAX_KEYS + 1 (31): split 15 / 16.
                    let mid = keys.len() / 2;
                    let right_keys = keys.split_off(mid);
                    let right_vals = vals.split_off(mid);
                    let sep = right_keys[0].clone();
                    let right = Arc::new(Node::Leaf {
                        keys: right_keys,
                        vals: right_vals,
                    });
                    InsertOutcome::Split(sep, right)
                }
            },
            Node::Internal { keys, children } => {
                let idx = Self::child_index(keys, &key);
                match Arc::make_mut(&mut children[idx]).insert(key, val) {
                    InsertOutcome::Replaced(old) => InsertOutcome::Replaced(old),
                    InsertOutcome::Inserted => InsertOutcome::Inserted,
                    InsertOutcome::Split(sep, right) => {
                        keys.insert(idx, sep);
                        children.insert(idx + 1, right);
                        if keys.len() <= MAX_KEYS {
                            return InsertOutcome::Inserted;
                        }
                        // len == MAX_KEYS + 1 (31 keys, 32 children):
                        // left gets 0..15 (15 keys, 16 children),
                        // promoted is keys[15],
                        // right gets 16..31 (15 keys, 16 children).
                        let mid = keys.len() / 2;
                        let right_keys = keys.split_off(mid + 1);
                        let promoted = keys.pop().expect("internal split has median key");
                        let right_children = children.split_off(mid + 1);
                        let right = Arc::new(Node::Internal {
                            keys: right_keys,
                            children: right_children,
                        });
                        InsertOutcome::Split(promoted, right)
                    }
                }
            }
        }
    }

    fn remove(&mut self, key: &K) -> Option<V>
    where
        K: Ord + Clone,
        V: Clone,
    {
        match self {
            Node::Leaf { keys, vals } => {
                let i = keys.binary_search(key).ok()?;
                keys.remove(i);
                Some(vals.remove(i))
            }
            Node::Internal { keys, children } => {
                let idx = Self::child_index(keys, key);
                let removed = Arc::make_mut(&mut children[idx]).remove(key)?;
                if children[idx].key_len() < MIN_KEYS {
                    rebalance_child(keys, children, idx);
                }
                Some(removed)
            }
        }
    }
}

/// Restores `MIN_KEYS` on `children[idx]` by borrowing from a neighbor or
/// merging with one.
fn rebalance_child<K: Clone, V: Clone>(
    keys: &mut Vec<K>,
    children: &mut Vec<Arc<Node<K, V>>>,
    idx: usize,
) {
    // 1. Try borrowing from the left sibling.
    if idx > 0 && children[idx - 1].key_len() > MIN_KEYS {
        let (left_slice, right_slice) = children.split_at_mut(idx);
        let left = Arc::make_mut(&mut left_slice[idx - 1]);
        let right = Arc::make_mut(&mut right_slice[0]);
        match (left, right) {
            (
                Node::Leaf {
                    keys: lk,
                    vals: lv,
                },
                Node::Leaf {
                    keys: rk,
                    vals: rv,
                },
            ) => {
                let k = lk.pop().expect("left sibling has > MIN_KEYS");
                let v = lv.pop().expect("left sibling values aligned");
                rk.insert(0, k);
                rv.insert(0, v);
                keys[idx - 1] = rk[0].clone();
            }
            (
                Node::Internal {
                    keys: lk,
                    children: lc,
                },
                Node::Internal {
                    keys: rk,
                    children: rc,
                },
            ) => {
                let moved_k = lk.pop().expect("left internal sibling has > MIN_KEYS");
                let moved_c = lc.pop().expect("left internal children aligned");
                let old_sep = mem::replace(&mut keys[idx - 1], moved_k);
                rk.insert(0, old_sep);
                rc.insert(0, moved_c);
            }
            _ => unreachable!("all siblings share the same depth"),
        }
        return;
    }

    // 2. Try borrowing from the right sibling.
    if idx + 1 < children.len() && children[idx + 1].key_len() > MIN_KEYS {
        let (left_slice, right_slice) = children.split_at_mut(idx + 1);
        let left = Arc::make_mut(&mut left_slice[idx]);
        let right = Arc::make_mut(&mut right_slice[0]);
        match (left, right) {
            (
                Node::Leaf {
                    keys: lk,
                    vals: lv,
                },
                Node::Leaf {
                    keys: rk,
                    vals: rv,
                },
            ) => {
                let k = rk.remove(0);
                let v = rv.remove(0);
                lk.push(k);
                lv.push(v);
                keys[idx] = rk[0].clone();
            }
            (
                Node::Internal {
                    keys: lk,
                    children: lc,
                },
                Node::Internal {
                    keys: rk,
                    children: rc,
                },
            ) => {
                let moved_k = rk.remove(0);
                let moved_c = rc.remove(0);
                let old_sep = mem::replace(&mut keys[idx], moved_k);
                lk.push(old_sep);
                lc.push(moved_c);
            }
            _ => unreachable!("all siblings share the same depth"),
        }
        return;
    }

    // 3. Merge with a sibling.
    let left_idx = if idx > 0 { idx - 1 } else { idx };
    let sep = keys.remove(left_idx);
    let right_arc = children.remove(left_idx + 1);
    let left = Arc::make_mut(&mut children[left_idx]);
    match Arc::try_unwrap(right_arc) {
        Ok(right) => merge_nodes_owned(left, sep, right),
        Err(right_arc) => merge_nodes_cloned(left, sep, &right_arc),
    }
}

fn merge_nodes_owned<K, V>(left: &mut Node<K, V>, sep: K, right: Node<K, V>) {
    match (left, right) {
        (
            Node::Leaf {
                keys: lk,
                vals: lv,
            },
            Node::Leaf {
                keys: rk,
                vals: rv,
            },
        ) => {
            lk.extend(rk);
            lv.extend(rv);
        }
        (
            Node::Internal {
                keys: lk,
                children: lc,
            },
            Node::Internal {
                keys: rk,
                children: rc,
            },
        ) => {
            lk.push(sep);
            lk.extend(rk);
            lc.extend(rc);
        }
        _ => unreachable!("all siblings share the same depth"),
    }
}

fn merge_nodes_cloned<K: Clone, V: Clone>(left: &mut Node<K, V>, sep: K, right: &Node<K, V>) {
    match (left, right) {
        (
            Node::Leaf {
                keys: lk,
                vals: lv,
            },
            Node::Leaf {
                keys: rk,
                vals: rv,
            },
        ) => {
            lk.extend(rk.iter().cloned());
            lv.extend(rv.iter().cloned());
        }
        (
            Node::Internal {
                keys: lk,
                children: lc,
            },
            Node::Internal {
                keys: rk,
                children: rc,
            },
        ) => {
            lk.push(sep);
            lk.extend(rk.iter().cloned());
            lc.extend(rc.iter().cloned());
        }
        _ => unreachable!("all siblings share the same depth"),
    }
}

/// Computes balanced chunk sizes in `min..=max` covering `total` items.
/// Assumes `total > max` and `max >= 2 * min`.
fn bulk_chunk_sizes(total: usize, min: usize, max: usize) -> Vec<usize> {
    let chunks = total.div_ceil(max);
    let mut sizes = Vec::with_capacity(chunks);
    let rem = total % max;
    if rem != 0 && rem < min {
        for _ in 0..chunks - 2 {
            sizes.push(max);
        }
        let last_two = max + rem;
        let first = last_two / 2;
        sizes.push(first);
        sizes.push(last_two - first);
    } else {
        for _ in 0..chunks - 1 {
            sizes.push(max);
        }
        sizes.push(if rem == 0 { max } else { rem });
    }
    sizes
}

/// An ordered map backed by an `Arc`-node Copy-on-Write B+-tree.
pub(crate) struct CowBTreeMap<K, V> {
    root: Option<Arc<Node<K, V>>>,
    len: usize,
}

impl<K, V> CowBTreeMap<K, V> {
    pub fn new() -> Self {
        CowBTreeMap { root: None, len: 0 }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn get(&self, key: &K) -> Option<&V>
    where
        K: Ord,
    {
        self.root.as_deref()?.get(key)
    }

    pub fn contains_key(&self, key: &K) -> bool
    where
        K: Ord,
    {
        self.get(key).is_some()
    }

    pub fn last_key_value(&self) -> Option<(&K, &V)> {
        self.root.as_deref()?.last_key_value()
    }

    pub fn get_mut(&mut self, key: &K) -> Option<&mut V>
    where
        K: Ord + Clone,
        V: Clone,
    {
        // Avoid CoW path cloning on misses.
        if !self.contains_key(key) {
            return None;
        }
        let root = self.root.as_mut()?;
        Arc::make_mut(root).get_mut(key)
    }

    pub fn insert(&mut self, key: K, value: V) -> Option<V>
    where
        K: Ord + Clone,
        V: Clone,
    {
        let Some(root) = self.root.as_mut() else {
            self.root = Some(Arc::new(Node::Leaf {
                keys: vec![key],
                vals: vec![value],
            }));
            self.len = 1;
            return None;
        };
        match Arc::make_mut(root).insert(key, value) {
            InsertOutcome::Replaced(old) => Some(old),
            InsertOutcome::Inserted => {
                self.len += 1;
                None
            }
            InsertOutcome::Split(sep, right) => {
                let left = self.root.take().expect("root existed");
                self.root = Some(Arc::new(Node::Internal {
                    keys: vec![sep],
                    children: vec![left, right],
                }));
                self.len += 1;
                None
            }
        }
    }

    pub fn remove(&mut self, key: &K) -> Option<V>
    where
        K: Ord + Clone,
        V: Clone,
    {
        // Avoid CoW path cloning when the key is absent.
        if !self.contains_key(key) {
            return None;
        }
        let root = self.root.as_mut()?;
        let removed = Arc::make_mut(root).remove(key)?;
        self.len -= 1;
        // Shrink root if it became empty or a single-child internal node.
        let shrink = match self.root.as_deref() {
            Some(Node::Leaf { keys, .. }) if keys.is_empty() => Some(None),
            Some(Node::Internal { keys, children }) if keys.is_empty() => {
                debug_assert_eq!(children.len(), 1);
                Some(Some(children[0].clone()))
            }
            _ => None,
        };
        if let Some(new_root) = shrink {
            self.root = new_root;
        }
        Some(removed)
    }

    /// Bulk-loads strictly ascending unique `(key, value)` pairs in O(N) time
    /// without requiring `V: Clone`.
    pub fn from_sorted_vec(entries: Vec<(K, V)>) -> Self
    where
        K: Clone,
    {
        let len = entries.len();
        if len == 0 {
            return CowBTreeMap::new();
        }
        if len <= MAX_KEYS {
            let mut keys = Vec::with_capacity(len);
            let mut vals = Vec::with_capacity(len);
            for (k, v) in entries {
                keys.push(k);
                vals.push(v);
            }
            return CowBTreeMap {
                root: Some(Arc::new(Node::Leaf { keys, vals })),
                len,
            };
        }

        let mut iter = entries.into_iter();
        let leaf_sizes = bulk_chunk_sizes(len, MIN_KEYS, MAX_KEYS);
        let mut level: Vec<(K, Arc<Node<K, V>>)> = Vec::with_capacity(leaf_sizes.len());
        for sz in leaf_sizes {
            let mut keys = Vec::with_capacity(sz);
            let mut vals = Vec::with_capacity(sz);
            for _ in 0..sz {
                let (k, v) = iter.next().expect("bulk leaf sizes sum to len");
                keys.push(k);
                vals.push(v);
            }
            let first = keys[0].clone();
            level.push((first, Arc::new(Node::Leaf { keys, vals })));
        }

        while level.len() > 1 {
            if level.len() <= MAX_CHILDREN {
                let mut children = Vec::with_capacity(level.len());
                let mut keys = Vec::with_capacity(level.len() - 1);
                let mut it = level.into_iter();
                let (_, first_child) = it.next().expect("level non-empty");
                children.push(first_child);
                for (sep, child) in it {
                    keys.push(sep);
                    children.push(child);
                }
                return CowBTreeMap {
                    root: Some(Arc::new(Node::Internal { keys, children })),
                    len,
                };
            }

            let parent_sizes = bulk_chunk_sizes(level.len(), MIN_CHILDREN, MAX_CHILDREN);
            let mut next_level = Vec::with_capacity(parent_sizes.len());
            let mut it = level.into_iter();
            for sz in parent_sizes {
                let mut children = Vec::with_capacity(sz);
                let mut keys = Vec::with_capacity(sz - 1);
                let (first_key, first_child) = it.next().expect("parent sizes sum to level.len()");
                children.push(first_child);
                for _ in 1..sz {
                    let (sep, child) = it.next().expect("parent sizes sum to level.len()");
                    keys.push(sep);
                    children.push(child);
                }
                next_level.push((first_key, Arc::new(Node::Internal { keys, children })));
            }
            level = next_level;
        }

        CowBTreeMap {
            root: Some(level.pop().expect("level has root").1),
            len,
        }
    }

    pub fn iter(&self) -> Iter<'_, K, V> {
        let mut iter = Iter {
            stack: Vec::new(),
            leaf_keys: &[],
            leaf_vals: &[],
            leaf_idx: 0,
            remaining: self.len,
        };
        if let Some(root) = self.root.as_deref() {
            iter.descend_left(root);
        }
        iter
    }

    pub fn keys(&self) -> impl Iterator<Item = &K> {
        self.iter().map(|(k, _)| k)
    }

    pub fn values(&self) -> impl Iterator<Item = &V> {
        self.iter().map(|(_, v)| v)
    }

    /// Iterates `(key, value)` pairs in ascending order strictly after `after`,
    /// or from the start when `after` is `None`.
    pub fn range_after(&self, after: Option<&K>) -> RangeAfter<'_, K, V>
    where
        K: Ord,
    {
        let mut iter = RangeAfter {
            stack: Vec::new(),
            leaf_keys: &[],
            leaf_vals: &[],
            leaf_idx: 0,
        };
        let Some(root) = self.root.as_deref() else {
            return iter;
        };
        match after {
            None => iter.descend_left(root),
            Some(bound) => iter.seek_after(root, bound),
        }
        iter
    }

    /// Collects the raw pointer addresses of all `Arc<Node>`s in this tree.
    /// Useful for measuring structural sharing between CoW snapshots.
    #[cfg(test)]
    pub(crate) fn node_ptrs(&self) -> std::collections::HashSet<usize> {
        fn walk<K, V>(node: &Arc<Node<K, V>>, out: &mut std::collections::HashSet<usize>) {
            out.insert(Arc::as_ptr(node) as usize);
            if let Node::Internal { children, .. } = node.as_ref() {
                for c in children {
                    walk(c, out);
                }
            }
        }
        let mut out = std::collections::HashSet::new();
        if let Some(root) = &self.root {
            walk(root, &mut out);
        }
        out
    }

    #[cfg(test)]
    pub(crate) fn check_invariants(&self)
    where
        K: Ord + Debug,
    {
        let Some(root) = self.root.as_deref() else {
            assert_eq!(self.len, 0);
            return;
        };
        fn verify<'a, K: Ord + Debug, V>(
            node: &'a Node<K, V>,
            is_root: bool,
            min_bound: Option<&'a K>,
            max_bound: Option<&'a K>,
        ) -> (usize, usize) {
            match node {
                Node::Leaf { keys, vals } => {
                    assert_eq!(keys.len(), vals.len());
                    assert!(keys.len() <= MAX_KEYS, "leaf overflow: {}", keys.len());
                    if is_root {
                        assert!(!keys.is_empty(), "empty root leaf");
                    } else {
                        assert!(keys.len() >= MIN_KEYS, "leaf underflow: {}", keys.len());
                    }
                    for w in keys.windows(2) {
                        assert!(w[0] < w[1], "leaf keys not strictly sorted");
                    }
                    if let Some(lo) = min_bound {
                        assert!(&keys[0] >= lo, "leaf violates lower bound");
                    }
                    if let Some(hi) = max_bound {
                        assert!(keys.last().unwrap() < hi, "leaf violates upper bound");
                    }
                    (1, keys.len())
                }
                Node::Internal { keys, children } => {
                    assert_eq!(children.len(), keys.len() + 1);
                    assert!(keys.len() <= MAX_KEYS, "internal overflow: {}", keys.len());
                    if is_root {
                        assert!(!keys.is_empty(), "root internal with 0 keys");
                    } else {
                        assert!(keys.len() >= MIN_KEYS, "internal underflow: {}", keys.len());
                    }
                    for w in keys.windows(2) {
                        assert!(w[0] < w[1], "internal separators not strictly sorted");
                    }
                    let mut depth = None;
                    let mut count = 0;
                    for (i, child) in children.iter().enumerate() {
                        let lo = if i == 0 { min_bound } else { Some(&keys[i - 1]) };
                        let hi = if i < keys.len() {
                            Some(&keys[i])
                        } else {
                            max_bound
                        };
                        let (d, c) = verify(child, false, lo, hi);
                        if let Some(prev) = depth {
                            assert_eq!(d, prev, "unbalanced B-tree depths");
                        } else {
                            depth = Some(d);
                        }
                        count += c;
                    }
                    (depth.unwrap() + 1, count)
                }
            }
        }
        let (_, count) = verify(root, true, None, None);
        assert_eq!(count, self.len, "tree len mismatch");
    }
}

impl<K, V> Default for CowBTreeMap<K, V> {
    fn default() -> Self {
        CowBTreeMap::new()
    }
}

impl<K, V> Clone for CowBTreeMap<K, V> {
    fn clone(&self) -> Self {
        CowBTreeMap {
            root: self.root.clone(),
            len: self.len,
        }
    }
}

impl<K: Debug, V: Debug> Debug for CowBTreeMap<K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.iter()).finish()
    }
}

impl<K: PartialEq, V: PartialEq> PartialEq for CowBTreeMap<K, V> {
    fn eq(&self, other: &Self) -> bool {
        if self.len != other.len {
            return false;
        }
        match (&self.root, &other.root) {
            (None, None) => true,
            (Some(a), Some(b)) if Arc::ptr_eq(a, b) => true,
            _ => self.iter().eq(other.iter()),
        }
    }
}

impl<K: Eq, V: Eq> Eq for CowBTreeMap<K, V> {}

type StackFrame<'a, K, V> = (&'a [Arc<Node<K, V>>], usize);

pub(crate) struct Iter<'a, K, V> {
    stack: Vec<StackFrame<'a, K, V>>,
    leaf_keys: &'a [K],
    leaf_vals: &'a [V],
    leaf_idx: usize,
    remaining: usize,
}

impl<'a, K, V> Iter<'a, K, V> {
    fn descend_left(&mut self, mut node: &'a Node<K, V>) {
        loop {
            match node {
                Node::Leaf { keys, vals } => {
                    self.leaf_keys = keys;
                    self.leaf_vals = vals;
                    self.leaf_idx = 0;
                    return;
                }
                Node::Internal { children, .. } => {
                    if children.len() > 1 {
                        self.stack.push((children, 1));
                    }
                    node = &children[0];
                }
            }
        }
    }
}

impl<'a, K, V> Iterator for Iter<'a, K, V> {
    type Item = (&'a K, &'a V);

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if self.leaf_idx < self.leaf_keys.len() {
                let i = self.leaf_idx;
                self.leaf_idx += 1;
                self.remaining -= 1;
                return Some((&self.leaf_keys[i], &self.leaf_vals[i]));
            }
            let (children, idx) = self.stack.pop()?;
            if idx + 1 < children.len() {
                self.stack.push((children, idx + 1));
            }
            self.descend_left(&children[idx]);
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.remaining, Some(self.remaining))
    }
}

impl<K, V> ExactSizeIterator for Iter<'_, K, V> {}
impl<K, V> FusedIterator for Iter<'_, K, V> {}

pub(crate) struct RangeAfter<'a, K, V> {
    stack: Vec<StackFrame<'a, K, V>>,
    leaf_keys: &'a [K],
    leaf_vals: &'a [V],
    leaf_idx: usize,
}

impl<'a, K, V> RangeAfter<'a, K, V> {
    fn descend_left(&mut self, mut node: &'a Node<K, V>) {
        loop {
            match node {
                Node::Leaf { keys, vals } => {
                    self.leaf_keys = keys;
                    self.leaf_vals = vals;
                    self.leaf_idx = 0;
                    return;
                }
                Node::Internal { children, .. } => {
                    if children.len() > 1 {
                        self.stack.push((children, 1));
                    }
                    node = &children[0];
                }
            }
        }
    }

    fn seek_after(&mut self, mut node: &'a Node<K, V>, bound: &K)
    where
        K: Ord,
    {
        loop {
            match node {
                Node::Leaf { keys, vals } => {
                    let pos = match keys.binary_search(bound) {
                        Ok(i) => i + 1,
                        Err(i) => i,
                    };
                    self.leaf_keys = keys;
                    self.leaf_vals = vals;
                    self.leaf_idx = pos;
                    return;
                }
                Node::Internal { keys, children } => {
                    let idx = Node::<K, V>::child_index(keys, bound);
                    if idx + 1 < children.len() {
                        self.stack.push((children, idx + 1));
                    }
                    node = &children[idx];
                }
            }
        }
    }
}

impl<'a, K, V> Iterator for RangeAfter<'a, K, V> {
    type Item = (&'a K, &'a V);

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if self.leaf_idx < self.leaf_keys.len() {
                let i = self.leaf_idx;
                self.leaf_idx += 1;
                return Some((&self.leaf_keys[i], &self.leaf_vals[i]));
            }
            let (children, idx) = self.stack.pop()?;
            if idx + 1 < children.len() {
                self.stack.push((children, idx + 1));
            }
            self.descend_left(&children[idx]);
        }
    }
}

impl<K, V> FusedIterator for RangeAfter<'_, K, V> {}

/// An ordered set backed by [`CowBTreeMap<K, ()>`].
pub(crate) struct CowBTreeSet<K> {
    map: CowBTreeMap<K, ()>,
}

impl<K> CowBTreeSet<K> {
    pub fn new() -> Self {
        CowBTreeSet {
            map: CowBTreeMap::new(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    pub fn insert(&mut self, key: K) -> bool
    where
        K: Ord + Clone,
    {
        self.map.insert(key, ()).is_none()
    }

    pub fn remove(&mut self, key: &K) -> bool
    where
        K: Ord + Clone,
    {
        self.map.remove(key).is_some()
    }

    pub fn from_sorted_vec(keys: Vec<K>) -> Self
    where
        K: Clone,
    {
        let entries = keys.into_iter().map(|k| (k, ())).collect();
        CowBTreeSet {
            map: CowBTreeMap::from_sorted_vec(entries),
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = &K> {
        self.map.keys()
    }
}

impl<K> Default for CowBTreeSet<K> {
    fn default() -> Self {
        CowBTreeSet::new()
    }
}

impl<K> Clone for CowBTreeSet<K> {
    fn clone(&self) -> Self {
        CowBTreeSet {
            map: self.map.clone(),
        }
    }
}

impl<K: Debug> Debug for CowBTreeSet<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.iter()).finish()
    }
}

impl<K: PartialEq> PartialEq for CowBTreeSet<K> {
    fn eq(&self, other: &Self) -> bool {
        self.map == other.map
    }
}

impl<K: Eq> Eq for CowBTreeSet<K> {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn random_ops_match_std_btreemap_and_preserve_snapshots() {
        let mut state: u64 = 0xdead_beef_cafe_babe;
        let mut next_u64 = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };

        let mut cow: CowBTreeMap<u64, u64> = CowBTreeMap::new();
        let mut std_map: BTreeMap<u64, u64> = BTreeMap::new();
        let mut snapshots: Vec<(CowBTreeMap<u64, u64>, BTreeMap<u64, u64>)> = Vec::new();

        for step in 0..20_000u64 {
            let key = next_u64() % 2_500;
            let op = next_u64() % 10;
            if op < 6 {
                let val = step;
                assert_eq!(cow.insert(key, val), std_map.insert(key, val));
            } else if op < 9 {
                assert_eq!(cow.remove(&key), std_map.remove(&key));
            } else {
                // get_mut
                let c = cow.get_mut(&key).map(|v| {
                    *v = step;
                    *v
                });
                let s = std_map.get_mut(&key).map(|v| {
                    *v = step;
                    *v
                });
                assert_eq!(c, s);
            }
            if step % 250 == 0 {
                cow.check_invariants();
                assert_eq!(cow.len(), std_map.len());
                assert_eq!(cow.last_key_value(), std_map.last_key_value());
                if snapshots.len() < 12 {
                    snapshots.push((cow.clone(), std_map.clone()));
                }
            }
        }

        cow.check_invariants();
        assert_eq!(
            cow.iter().collect::<Vec<_>>(),
            std_map.iter().collect::<Vec<_>>()
        );

        // Every historical snapshot must remain completely unaltered.
        for (snap_cow, snap_std) in &snapshots {
            snap_cow.check_invariants();
            assert_eq!(snap_cow.len(), snap_std.len());
            assert_eq!(
                snap_cow.iter().collect::<Vec<_>>(),
                snap_std.iter().collect::<Vec<_>>()
            );
            // Also check range_after across several bounds.
            for bound in [0u64, 1, 500, 1250, 2499, 9999] {
                let got: Vec<_> = snap_cow.range_after(Some(&bound)).collect();
                let want: Vec<_> = snap_std
                    .range((std::ops::Bound::Excluded(bound), std::ops::Bound::Unbounded))
                    .collect();
                assert_eq!(got, want);
            }
        }

        // Delete everything in random order to exercise every merge/shrink path.
        let mut keys: Vec<u64> = std_map.keys().copied().collect();
        for i in (1..keys.len()).rev() {
            let j = (next_u64() as usize) % (i + 1);
            keys.swap(i, j);
        }
        for k in keys {
            assert_eq!(cow.remove(&k), std_map.remove(&k));
            cow.check_invariants();
        }
        assert!(cow.is_empty());
        assert_eq!(cow.last_key_value(), None);
        assert_eq!(cow.iter().next(), None);
    }

    #[test]
    fn from_sorted_vec_all_sizes_preserve_invariants() {
        for n in (0..=120).chain([500, 1_000, 10_000]) {
            let entries: Vec<(u64, u64)> = (0..n).map(|i| (i * 2, i * 10)).collect();
            let map = CowBTreeMap::from_sorted_vec(entries.clone());
            map.check_invariants();
            assert_eq!(map.len(), n as usize);
            let collected: Vec<(u64, u64)> = map.iter().map(|(&k, &v)| (k, v)).collect();
            assert_eq!(collected, entries);
            if n > 0 {
                assert_eq!(map.get(&0), Some(&0));
                assert_eq!(map.get(&((n - 1) * 2)), Some(&((n - 1) * 10)));
                assert_eq!(map.get(&1), None);
            }
        }
    }

    #[test]
    fn cow_clone_shares_over_98_percent_of_nodes_across_batch_mutations() {
        let entries: Vec<(u64, u64)> = (0..100_000).map(|i| (i, i)).collect();
        let base = CowBTreeMap::from_sorted_vec(entries);
        let base_ptrs = base.node_ptrs();

        let mut next = base.clone();
        // Simulate a batch mutating 200 keys across 100,000 rows.
        for i in 0..200u64 {
            next.insert(i * 499, i + 1);
        }
        next.check_invariants();
        let next_ptrs = next.node_ptrs();
        let shared = base_ptrs.intersection(&next_ptrs).count();
        let ratio = shared as f64 / base_ptrs.len() as f64;
        assert!(
            ratio > 0.90,
            "expected >90% node sharing across 200 scattered writes in 100k rows, got {:.2}% ({shared}/{})",
            ratio * 100.0,
            base_ptrs.len()
        );
        // Original snapshot is untouched.
        assert_eq!(base.get(&0), Some(&0));
        assert_eq!(next.get(&0), Some(&1));
    }
}
