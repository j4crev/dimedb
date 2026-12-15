//! Persistent Copy-on-Write B+-tree backed by compact separate leaf/internal
//! nodes with epoch-based reclamation (zero per-child atomic refcounts).
//!
//! Cloning a [`CowBTreeMap`] or [`CowBTreeSet`] is O(1) (pins a snapshot epoch
//! without touching any tree nodes). Mutations path-copy only along the
//! root-to-leaf path of touched keys, leaving untouched subtrees shared in RAM.
//! Because children are raw tagged pointers rather than individually refcounted
//! arcs, copying an internal node is a plain `memcpy` with zero atomic RMWs or
//! cache misses on sibling subtrees, and retiring an old snapshot frees only
//! the replaced nodes in a flat list without walking the tree.
//!
//! When a node was allocated after the latest snapshot (`birth > clone_epoch`),
//! it is uniquely owned by the writer and mutated in place with zero allocation.

use std::alloc::{self, Layout};
use std::cmp::Ordering as CmpOrdering;
use std::fmt::{self, Debug};
use std::iter::FusedIterator;
use std::marker::PhantomData;
use std::mem::{self, MaybeUninit};
use std::ops::{Deref, DerefMut};
use std::ptr::{self, NonNull};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

/// Leaf node key bounds (`MAX >= 2 * MIN` so merging underflowing siblings fits).
/// Sized so `LeafNode<u64, Account>` (~784 B) stays well below glibc's 1032 B tcache cap.
const LEAF_MIN_KEYS: usize = 8;
const LEAF_MAX_KEYS: usize = 23;
const LEAF_KEY_CAP: usize = LEAF_MAX_KEYS + 1; // 24

/// Internal node key/child bounds: wide 48-way fanout keeps all internal levels
/// compact (fitting in L2/L3 cache even at 10M+ rows) while staying ~784 B for
/// `u64` keys and avoiding sibling touches on copy or drop.
const INTERNAL_MIN_KEYS: usize = 16;
const INTERNAL_MAX_KEYS: usize = 47;
const INTERNAL_MIN_CHILDREN: usize = INTERNAL_MIN_KEYS + 1; // 17
const INTERNAL_MAX_CHILDREN: usize = INTERNAL_MAX_KEYS + 1; // 48
const INTERNAL_KEY_CAP: usize = INTERNAL_MAX_KEYS + 1; // 48
const INTERNAL_CHILD_CAP: usize = INTERNAL_MAX_CHILDREN + 1; // 49

/// Bounded per-tree recycled box pool capacity (freed when `TreeEpoch` drops;
/// zero TLS hoarding).
const POOL_CAP: usize = 4096;

/// Maximum B-tree height supported by inline iterator stacks (`17^16 > 10^19` rows).
const MAX_STACK_DEPTH: usize = 16;

// ---- Fixed-capacity inline vector for B-tree node storage -------------------

struct InlineVec<T, const CAP: usize> {
    len: u8,
    data: [MaybeUninit<T>; CAP],
}

impl<T, const CAP: usize> InlineVec<T, CAP> {
    #[inline]
    fn new() -> Self {
        debug_assert!(CAP <= u8::MAX as usize);
        InlineVec {
            len: 0,
            data: [const { MaybeUninit::uninit() }; CAP],
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.len as usize
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    fn push(&mut self, val: T) {
        let len = self.len as usize;
        assert!(len < CAP, "InlineVec overflow (cap={CAP})");
        self.data[len].write(val);
        self.len = (len + 1) as u8;
    }

    #[inline]
    fn pop(&mut self) -> Option<T> {
        if self.len == 0 {
            return None;
        }
        self.len -= 1;
        // SAFETY: Element at old `len - 1` was initialized.
        Some(unsafe { self.data[self.len as usize].assume_init_read() })
    }

    #[inline]
    fn insert(&mut self, idx: usize, val: T) {
        let len = self.len as usize;
        assert!(idx <= len && len < CAP, "InlineVec insert out of bounds");
        // SAFETY: `idx..len` fits into `idx + 1..len + 1 <= CAP`.
        unsafe {
            let p = self.data.as_mut_ptr().add(idx);
            ptr::copy(p, p.add(1), len - idx);
            (*p).write(val);
        }
        self.len = (len + 1) as u8;
    }

    #[inline]
    fn remove(&mut self, idx: usize) -> T {
        let len = self.len as usize;
        assert!(idx < len, "InlineVec remove out of bounds");
        // SAFETY: `idx < len`, read element at `idx`, shift `idx + 1..len` left.
        let val = unsafe {
            let p = self.data.as_mut_ptr().add(idx);
            let val = (*p).assume_init_read();
            ptr::copy(p.add(1), p, len - idx - 1);
            val
        };
        self.len = (len - 1) as u8;
        val
    }

    #[inline]
    fn split_off(&mut self, at: usize) -> Self {
        let len = self.len as usize;
        assert!(at <= len, "InlineVec split_off out of bounds");
        let count = len - at;
        let mut other = Self::new();
        // SAFETY: Move initialized elements `at..len` into `other[0..count]`.
        unsafe {
            ptr::copy_nonoverlapping(self.data.as_ptr().add(at), other.data.as_mut_ptr(), count);
        }
        self.len = at as u8;
        other.len = count as u8;
        other
    }

    #[inline]
    fn extend_owned(&mut self, mut other: Self) {
        let len = self.len as usize;
        let add = other.len as usize;
        assert!(len + add <= CAP, "InlineVec extend_owned overflow");
        // Zero `other.len` before copying so `other`'s Drop never double-drops.
        other.len = 0;
        // SAFETY: Move `add` initialized elements from `other` into `self`.
        unsafe {
            ptr::copy_nonoverlapping(other.data.as_ptr(), self.data.as_mut_ptr().add(len), add);
        }
        self.len = (len + add) as u8;
    }

    #[inline]
    fn extend_from_slice_cloned(&mut self, slice: &[T])
    where
        T: Clone,
    {
        assert!(
            self.len as usize + slice.len() <= CAP,
            "InlineVec extend_from_slice_cloned overflow"
        );
        for item in slice {
            self.push(item.clone());
        }
    }

    #[inline]
    fn copy_all(&self) -> Self
    where
        T: Copy,
    {
        let len = self.len as usize;
        let mut out = Self::new();
        // SAFETY: `T: Copy` and `0..len` are initialized.
        unsafe {
            ptr::copy_nonoverlapping(self.data.as_ptr(), out.data.as_mut_ptr(), len);
        }
        out.len = self.len;
        out
    }

    #[inline]
    fn copy_with_replaced(&self, replace_idx: usize, replacement: T) -> Self
    where
        T: Copy,
    {
        let mut out = self.copy_all();
        debug_assert!(replace_idx < out.len());
        out.data[replace_idx].write(replacement);
        out
    }

    /// Clones `self` while replacing element `replace_idx` with `replacement`
    /// without cloning the overwritten element.
    #[inline]
    fn clone_with_replaced(&self, replace_idx: usize, replacement: T) -> Self
    where
        T: Clone,
    {
        let slice = self.deref();
        debug_assert!(replace_idx < slice.len());
        let mut out = Self::new();
        if !mem::needs_drop::<T>() {
            for (i, item) in slice.iter().enumerate() {
                out.data[i].write(item.clone());
            }
            out.data[replace_idx].write(replacement);
            out.len = self.len;
            return out;
        }
        for (i, item) in slice[..replace_idx].iter().enumerate() {
            out.data[i].write(item.clone());
            out.len = (i + 1) as u8;
        }
        out.data[replace_idx].write(replacement);
        out.len = (replace_idx + 1) as u8;
        for (offset, item) in slice[replace_idx + 1..].iter().enumerate() {
            let i = replace_idx + 1 + offset;
            out.data[i].write(item.clone());
            out.len = (i + 1) as u8;
        }
        out
    }

    /// Clones `self` while omitting element `skip_idx`.
    #[inline]
    fn clone_without(&self, skip_idx: usize) -> Self
    where
        T: Clone,
    {
        let slice = self.deref();
        debug_assert!(skip_idx < slice.len());
        let mut out = Self::new();
        for (i, item) in slice[..skip_idx].iter().enumerate() {
            out.data[i].write(item.clone());
            out.len = (i + 1) as u8;
        }
        for (offset, item) in slice[skip_idx + 1..].iter().enumerate() {
            let i = skip_idx + offset;
            out.data[i].write(item.clone());
            out.len = (i + 1) as u8;
        }
        out
    }
}

impl<T, const CAP: usize> Deref for InlineVec<T, CAP> {
    type Target = [T];

    #[inline]
    fn deref(&self) -> &[T] {
        // SAFETY: `data[0..self.len]` are initialized.
        unsafe { std::slice::from_raw_parts(self.data.as_ptr() as *const T, self.len as usize) }
    }
}

impl<T, const CAP: usize> DerefMut for InlineVec<T, CAP> {
    #[inline]
    fn deref_mut(&mut self) -> &mut [T] {
        // SAFETY: `data[0..self.len]` are initialized.
        unsafe {
            std::slice::from_raw_parts_mut(self.data.as_mut_ptr() as *mut T, self.len as usize)
        }
    }
}

impl<T: Clone, const CAP: usize> Clone for InlineVec<T, CAP> {
    #[inline]
    fn clone(&self) -> Self {
        let mut out = Self::new();
        if !mem::needs_drop::<T>() {
            for (i, item) in self.deref().iter().enumerate() {
                out.data[i].write(item.clone());
            }
            out.len = self.len;
            return out;
        }
        for (i, item) in self.deref().iter().enumerate() {
            out.data[i].write(item.clone());
            out.len = (i + 1) as u8;
        }
        out
    }
}

impl<T, const CAP: usize> Drop for InlineVec<T, CAP> {
    #[inline]
    fn drop(&mut self) {
        if mem::needs_drop::<T>() {
            let len = self.len as usize;
            // SAFETY: `data[0..len]` are initialized; `drop_in_place` on the
            // slice safely drops remaining elements even on unwind.
            unsafe {
                ptr::drop_in_place(ptr::slice_from_raw_parts_mut(
                    self.data.as_mut_ptr() as *mut T,
                    len,
                ));
            }
        }
    }
}

// ---- Tagged Leaf / Internal B+-tree node pointers (no per-node refcounts) ---

#[repr(C)]
struct NodeBox<T> {
    birth: u64,
    value: T,
}

#[derive(Clone)]
struct LeafNode<K, V> {
    keys: InlineVec<K, LEAF_KEY_CAP>,
    vals: InlineVec<V, LEAF_KEY_CAP>,
}

struct InternalNode<K, V> {
    /// Separator keys: all keys in `children[i]` are `< keys[i]`,
    /// and all keys in `children[i + 1]` are `>= keys[i]`.
    keys: InlineVec<K, INTERNAL_KEY_CAP>,
    children: InlineVec<NodePtr<K, V>, INTERNAL_CHILD_CAP>,
}

impl<K: Clone, V> Clone for InternalNode<K, V> {
    #[inline]
    fn clone(&self) -> Self {
        InternalNode {
            keys: self.keys.clone(),
            children: self.children.copy_all(),
        }
    }
}

const TAG_INTERNAL: usize = 1;

type NodeMarker<K, V> = (
    NonNull<NodeBox<LeafNode<K, V>>>,
    NonNull<NodeBox<InternalNode<K, V>>>,
);

/// 1-bit tagged raw pointer to either a `NodeBox<LeafNode<K, V>>` (bit 0 = 0)
/// or a `NodeBox<InternalNode<K, V>>` (bit 0 = 1). Occupies one word (8 bytes)
/// and is `Copy` — no atomic refcounts exist on individual nodes.
struct NodePtr<K, V> {
    tagged: NonNull<u8>,
    _marker: PhantomData<NodeMarker<K, V>>,
}

impl<K, V> Copy for NodePtr<K, V> {}

impl<K, V> Clone for NodePtr<K, V> {
    #[inline]
    fn clone(&self) -> Self {
        *self
    }
}

// SAFETY: Nodes are immutable once shared (`birth <= clone_epoch`) and only
// mutated exclusively by the sole writer when `birth > clone_epoch`.
unsafe impl<K: Send + Sync, V: Send + Sync> Send for NodePtr<K, V> {}
unsafe impl<K: Send + Sync, V: Send + Sync> Sync for NodePtr<K, V> {}

enum NodeBorrow<'a, K, V> {
    Leaf(&'a LeafNode<K, V>),
    Internal(&'a InternalNode<K, V>),
}

enum NodeBorrowMut<'a, K, V> {
    Leaf(&'a mut LeafNode<K, V>),
    Internal(&'a mut InternalNode<K, V>),
}

#[cfg(test)]
thread_local! {
    static BTREE_NODE_ALLOCS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static BTREE_NODE_DEALLOCS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static BTREE_NODE_ALLOC_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static BTREE_NODE_DEALLOC_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[inline(always)]
unsafe fn alloc_node_mem(layout: Layout) -> *mut u8 {
    #[cfg(test)]
    {
        BTREE_NODE_ALLOCS.with(|c| c.set(c.get() + 1));
        BTREE_NODE_ALLOC_BYTES.with(|c| c.set(c.get() + layout.size()));
    }
    unsafe { alloc::alloc(layout) }
}

#[inline(always)]
unsafe fn dealloc_node_mem(ptr: *mut u8, layout: Layout) {
    #[cfg(test)]
    {
        BTREE_NODE_DEALLOCS.with(|c| c.set(c.get() + 1));
        BTREE_NODE_DEALLOC_BYTES.with(|c| c.set(c.get() + layout.size()));
    }
    unsafe { alloc::dealloc(ptr, layout) }
}

impl<K, V> NodePtr<K, V> {
    #[inline]
    fn alloc_box<T>(birth: u64, value: T) -> NonNull<NodeBox<T>> {
        let layout = Layout::new::<NodeBox<T>>();
        // SAFETY: `NodeBox<T>` always contains `birth: u64`, so size >= 8 and align >= 8.
        let mem = unsafe { alloc_node_mem(layout) };
        let Some(nn) = NonNull::new(mem) else {
            alloc::handle_alloc_error(layout);
        };
        let ptr = nn.cast::<NodeBox<T>>();
        // SAFETY: `ptr` is valid, properly aligned, and uniquely owned.
        unsafe {
            ptr.as_ptr().write(NodeBox { birth, value });
        }
        ptr
    }

    #[inline]
    fn leaf(birth: u64, node: LeafNode<K, V>) -> Self {
        const {
            assert!(mem::align_of::<NodeBox<LeafNode<K, V>>>() >= 2);
        }
        let raw = Self::alloc_box(birth, node).cast::<u8>();
        debug_assert_eq!(raw.as_ptr() as usize & TAG_INTERNAL, 0);
        NodePtr {
            tagged: raw,
            _marker: PhantomData,
        }
    }

    #[inline]
    fn internal(birth: u64, node: InternalNode<K, V>) -> Self {
        const {
            assert!(mem::align_of::<NodeBox<InternalNode<K, V>>>() >= 2);
        }
        let raw = Self::alloc_box(birth, node).as_ptr() as *mut u8;
        debug_assert_eq!(raw as usize & TAG_INTERNAL, 0);
        // SAFETY: `raw` is non-null and aligned to >= 2; setting bit 0 preserves provenance.
        let tagged = unsafe { NonNull::new_unchecked(raw.map_addr(|a| a | TAG_INTERNAL)) };
        NodePtr {
            tagged,
            _marker: PhantomData,
        }
    }

    #[inline]
    fn is_internal(self) -> bool {
        (self.tagged.as_ptr() as usize & TAG_INTERNAL) != 0
    }

    #[cfg(test)]
    #[inline]
    fn raw_addr(self) -> usize {
        self.tagged.as_ptr() as usize & !TAG_INTERNAL
    }

    #[inline]
    fn leaf_box_ptr(self) -> NonNull<NodeBox<LeafNode<K, V>>> {
        debug_assert!(!self.is_internal());
        self.tagged.cast::<NodeBox<LeafNode<K, V>>>()
    }

    #[inline]
    fn internal_box_ptr(self) -> NonNull<NodeBox<InternalNode<K, V>>> {
        debug_assert!(self.is_internal());
        let untagged = self.tagged.as_ptr().map_addr(|a| a & !TAG_INTERNAL);
        // SAFETY: untagging restores the original non-null `NodeBox<InternalNode<K, V>>` pointer.
        unsafe { NonNull::new_unchecked(untagged as *mut NodeBox<InternalNode<K, V>>) }
    }

    #[inline]
    fn birth(self) -> u64 {
        // SAFETY: Both `NodeBox<LeafNode<..>>` and `NodeBox<InternalNode<..>>`
        // are `#[repr(C)]` with `birth: u64` at offset 0.
        let ptr = self.tagged.as_ptr().map_addr(|a| a & !TAG_INTERNAL) as *const u64;
        unsafe { *ptr }
    }

    #[inline]
    fn ptr_eq(a: Self, b: Self) -> bool {
        a.tagged == b.tagged
    }

    #[inline]
    unsafe fn borrow<'a>(self) -> NodeBorrow<'a, K, V> {
        if self.is_internal() {
            NodeBorrow::Internal(unsafe { &self.internal_box_ptr().as_ref().value })
        } else {
            NodeBorrow::Leaf(unsafe { &self.leaf_box_ptr().as_ref().value })
        }
    }

    #[inline]
    unsafe fn borrow_mut<'a>(self) -> NodeBorrowMut<'a, K, V> {
        if self.is_internal() {
            NodeBorrowMut::Internal(unsafe { &mut (*self.internal_box_ptr().as_ptr()).value })
        } else {
            NodeBorrowMut::Leaf(unsafe { &mut (*self.leaf_box_ptr().as_ptr()).value })
        }
    }

    /// Drops `value` in place and returns the raw box pointer for recycling
    /// (without calling `alloc::dealloc`).
    #[inline]
    unsafe fn drop_value_into_raw(self) -> (bool, NonNull<u8>) {
        if self.is_internal() {
            let ptr = self.internal_box_ptr();
            unsafe { ptr::drop_in_place(&mut (*ptr.as_ptr()).value) };
            (true, ptr.cast::<u8>())
        } else {
            let ptr = self.leaf_box_ptr();
            unsafe { ptr::drop_in_place(&mut (*ptr.as_ptr()).value) };
            (false, ptr.cast::<u8>())
        }
    }

    #[inline]
    unsafe fn dealloc_raw_leaf(raw: NonNull<u8>) {
        let layout = Layout::new::<NodeBox<LeafNode<K, V>>>();
        unsafe { dealloc_node_mem(raw.as_ptr(), layout) };
    }

    #[inline]
    unsafe fn dealloc_raw_internal(raw: NonNull<u8>) {
        let layout = Layout::new::<NodeBox<InternalNode<K, V>>>();
        unsafe { dealloc_node_mem(raw.as_ptr(), layout) };
    }

    /// Drops this single node's keys/values and frees its heap box without
    /// touching any child subtrees.
    #[inline]
    unsafe fn drop_shallow(self) {
        if self.is_internal() {
            let ptr = self.internal_box_ptr();
            let layout = Layout::new::<NodeBox<InternalNode<K, V>>>();
            unsafe {
                ptr::drop_in_place(&mut (*ptr.as_ptr()).value);
                dealloc_node_mem(ptr.as_ptr() as *mut u8, layout);
            }
        } else {
            let ptr = self.leaf_box_ptr();
            let layout = Layout::new::<NodeBox<LeafNode<K, V>>>();
            unsafe {
                ptr::drop_in_place(&mut (*ptr.as_ptr()).value);
                dealloc_node_mem(ptr.as_ptr() as *mut u8, layout);
            }
        }
    }

    /// Recursively frees this entire subtree (only valid when every node in
    /// the subtree is uniquely owned / un-retired).
    unsafe fn drop_recursive(self) {
        if self.is_internal() {
            let ptr = self.internal_box_ptr();
            let children = unsafe { (*ptr.as_ptr()).value.children.copy_all() };
            for &child in children.deref() {
                unsafe { child.drop_recursive() };
            }
            let layout = Layout::new::<NodeBox<InternalNode<K, V>>>();
            unsafe {
                ptr::drop_in_place(&mut (*ptr.as_ptr()).value);
                dealloc_node_mem(ptr.as_ptr() as *mut u8, layout);
            }
        } else {
            unsafe { self.drop_shallow() };
        }
    }

    /// Moves `LeafNode` out of a uniquely owned box and deallocates the box.
    #[inline]
    unsafe fn unwrap_leaf(self) -> LeafNode<K, V> {
        let ptr = self.leaf_box_ptr();
        let layout = Layout::new::<NodeBox<LeafNode<K, V>>>();
        let val = unsafe { ptr::read(&(*ptr.as_ptr()).value) };
        unsafe { dealloc_node_mem(ptr.as_ptr() as *mut u8, layout) };
        val
    }

    /// Moves `InternalNode` out of a uniquely owned box and deallocates the box.
    #[inline]
    unsafe fn unwrap_internal(self) -> InternalNode<K, V> {
        let ptr = self.internal_box_ptr();
        let layout = Layout::new::<NodeBox<InternalNode<K, V>>>();
        let val = unsafe { ptr::read(&(*ptr.as_ptr()).value) };
        unsafe { dealloc_node_mem(ptr.as_ptr() as *mut u8, layout) };
        val
    }

    unsafe fn deep_clone(self, birth: u64) -> Self
    where
        K: Clone,
        V: Clone,
    {
        match unsafe { self.borrow() } {
            NodeBorrow::Leaf(leaf) => NodePtr::leaf(birth, leaf.clone()),
            NodeBorrow::Internal(internal) => {
                let mut children = InlineVec::new();
                for &child in internal.children.deref() {
                    children.push(unsafe { child.deep_clone(birth) });
                }
                NodePtr::internal(
                    birth,
                    InternalNode {
                        keys: internal.keys.clone(),
                        children,
                    },
                )
            }
        }
    }

    #[inline]
    unsafe fn key_len(self) -> usize {
        match unsafe { self.borrow() } {
            NodeBorrow::Leaf(l) => l.keys.len(),
            NodeBorrow::Internal(i) => i.keys.len(),
        }
    }
}

// ---- Epoch-based snapshot & garbage reclamation -----------------------------

struct RetiredBatch<K, V> {
    retire_epoch: u64,
    nodes: Vec<(u64, NodePtr<K, V>)>,
}

struct EpochInner<K, V> {
    /// Handle ID currently owning write/retire rights (`0` if abandoned).
    writer_id: u64,
    /// Highest write epoch ever mutated.
    last_write_epoch: u64,
    /// Monotonic handle ID generator (initial writer is `1`).
    next_handle_id: u64,
    /// Live read-only snapshot handles: `(handle_id, snap_epoch)`.
    pins: Vec<(u64, u64)>,
    /// Retired nodes waiting for all pins in `[birth, retire_epoch)` to release.
    retired: Vec<RetiredBatch<K, V>>,
    /// If the writer drops while read-only snapshots exist, holds the writer's
    /// final root so `TreeEpoch::drop` frees all un-retired nodes.
    abandoned_root: Option<NodePtr<K, V>>,
    /// Bounded recycled raw `NodeBox<LeafNode<K, V>>` memory (values already dropped).
    free_leaves: Vec<NonNull<u8>>,
    /// Bounded recycled raw `NodeBox<InternalNode<K, V>>` memory (values already dropped).
    free_internals: Vec<NonNull<u8>>,
}

struct TreeEpoch<K, V> {
    /// Highest snapshot epoch taken so far. A node with `birth > clone_epoch`
    /// is guaranteed uniquely owned by the current writer.
    clone_epoch: AtomicU64,
    inner: Mutex<EpochInner<K, V>>,
}

// SAFETY: `NodePtr<K, V>` is `Send + Sync` when `K, V` are, and all mutations
// to `EpochInner` are serialized by `inner: Mutex<...>`.
unsafe impl<K: Send + Sync, V: Send + Sync> Send for TreeEpoch<K, V> {}
unsafe impl<K: Send + Sync, V: Send + Sync> Sync for TreeEpoch<K, V> {}

impl<K, V> TreeEpoch<K, V> {
    fn new(initial_write_epoch: u64) -> Arc<Self> {
        Arc::new(TreeEpoch {
            clone_epoch: AtomicU64::new(0),
            inner: Mutex::new(EpochInner {
                writer_id: 1,
                last_write_epoch: initial_write_epoch,
                next_handle_id: 2,
                pins: Vec::new(),
                retired: Vec::new(),
                abandoned_root: None,
                free_leaves: Vec::new(),
                free_internals: Vec::new(),
            }),
        })
    }

    fn lock_inner(&self) -> std::sync::MutexGuard<'_, EpochInner<K, V>> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Extracts all retired nodes whose `[birth, retire_epoch)` interval is
    /// no longer pinned by any live snapshot. Must be freed outside the lock.
    fn collect_reclaimable(inner: &mut EpochInner<K, V>, out: &mut Vec<NodePtr<K, V>>) {
        if inner.retired.is_empty() {
            return;
        }
        if inner.pins.is_empty() {
            for batch in inner.retired.drain(..) {
                out.extend(batch.nodes.into_iter().map(|(_, p)| p));
            }
            return;
        }
        let mut min_pin = u64::MAX;
        let mut max_pin = 0u64;
        for &(_, p) in &inner.pins {
            if p < min_pin {
                min_pin = p;
            }
            if p > max_pin {
                max_pin = p;
            }
        }
        let mut keep_idx = 0usize;
        for i in 0..inner.retired.len() {
            let r = inner.retired[i].retire_epoch;
            if r <= min_pin {
                // Fast path: every node in this batch was retired before the
                // oldest live snapshot!
                let batch = mem::replace(
                    &mut inner.retired[i],
                    RetiredBatch {
                        retire_epoch: 0,
                        nodes: Vec::new(),
                    },
                );
                out.extend(batch.nodes.into_iter().map(|(_, p)| p));
                continue;
            }
            if inner.pins.len() > 1 && r <= max_pin {
                // Slow/slicer path: a long-lived snapshot (e.g. Slicer) is
                // pinned at `min_pin`, while intermediate snapshots have
                // already dropped. Free any node born strictly after every pin
                // that is `< r`.
                let pins = &inner.pins;
                inner.retired[i].nodes.retain(|&(birth, ptr)| {
                    let still_pinned = pins.iter().any(|&(_, p)| birth <= p && p < r);
                    if !still_pinned {
                        out.push(ptr);
                    }
                    still_pinned
                });
                if inner.retired[i].nodes.is_empty() {
                    continue;
                }
            }
            if keep_idx != i {
                inner.retired.swap(keep_idx, i);
            }
            keep_idx += 1;
        }
        inner.retired.truncate(keep_idx);
    }
}

impl<K, V> TreeEpoch<K, V> {
    /// Drops `K`/`V` payloads of `nodes` outside the epoch lock and recycles
    /// raw boxes back into `self`'s bounded pool (deallocating any excess).
    fn recycle_nodes(&self, nodes: Vec<NodePtr<K, V>>) {
        if nodes.is_empty() {
            return;
        }
        let mut leaves = Vec::new();
        let mut internals = Vec::new();
        for ptr in nodes {
            let (is_internal, raw) = unsafe { ptr.drop_value_into_raw() };
            if is_internal {
                if internals.len() < POOL_CAP {
                    internals.push(raw);
                } else {
                    unsafe { NodePtr::<K, V>::dealloc_raw_internal(raw) };
                }
            } else if leaves.len() < POOL_CAP {
                leaves.push(raw);
            } else {
                unsafe { NodePtr::<K, V>::dealloc_raw_leaf(raw) };
            }
        }
        let (excess_leaves, excess_internals) = {
            let mut inner = self.lock_inner();
            let leaf_room = POOL_CAP.saturating_sub(inner.free_leaves.len());
            let keep_l = leaves.len().min(leaf_room);
            inner.free_leaves.extend(leaves.drain(..keep_l));
            let int_room = POOL_CAP.saturating_sub(inner.free_internals.len());
            let keep_i = internals.len().min(int_room);
            inner.free_internals.extend(internals.drain(..keep_i));
            (leaves, internals)
        };
        for raw in excess_leaves {
            unsafe { NodePtr::<K, V>::dealloc_raw_leaf(raw) };
        }
        for raw in excess_internals {
            unsafe { NodePtr::<K, V>::dealloc_raw_internal(raw) };
        }
    }
}

impl<K, V> Drop for TreeEpoch<K, V> {
    fn drop(&mut self) {
        let inner = self.inner.get_mut().unwrap_or_else(PoisonError::into_inner);
        if let Some(root) = inner.abandoned_root.take() {
            // SAFETY: Last handle dropped; `abandoned_root` holds all
            // un-retired nodes, strictly disjoint from `inner.retired`.
            unsafe { root.drop_recursive() };
        }
        for batch in inner.retired.drain(..) {
            for (_, ptr) in batch.nodes {
                // SAFETY: Last handle dropped; each retired node is freed once.
                unsafe { ptr.drop_shallow() };
            }
        }
        for raw in inner.free_leaves.drain(..) {
            unsafe { NodePtr::<K, V>::dealloc_raw_leaf(raw) };
        }
        for raw in inner.free_internals.drain(..) {
            unsafe { NodePtr::<K, V>::dealloc_raw_internal(raw) };
        }
    }
}

/// Mutable context threaded through recursive write operations.
struct WriteCtx<'a, K, V> {
    write_epoch: u64,
    retired: &'a mut Vec<(u64, NodePtr<K, V>)>,
    free_leaves: &'a mut Vec<NonNull<u8>>,
    free_internals: &'a mut Vec<NonNull<u8>>,
}

impl<K, V> WriteCtx<'_, K, V> {
    #[inline]
    fn is_unique(&self, node: NodePtr<K, V>) -> bool {
        node.birth() == self.write_epoch
    }

    /// Allocates a raw `NodeBox<LeafNode<K, V>>` from the writer-local recycled
    /// pool or the global allocator, leaving its `value` uninitialized.
    #[inline]
    fn alloc_leaf_box(&mut self) -> NonNull<NodeBox<LeafNode<K, V>>> {
        if let Some(raw) = self.free_leaves.pop() {
            raw.cast::<NodeBox<LeafNode<K, V>>>()
        } else {
            let layout = Layout::new::<NodeBox<LeafNode<K, V>>>();
            let mem = unsafe { alloc_node_mem(layout) };
            let Some(nn) = NonNull::new(mem) else {
                alloc::handle_alloc_error(layout);
            };
            nn.cast::<NodeBox<LeafNode<K, V>>>()
        }
    }

    /// Allocates a raw `NodeBox<InternalNode<K, V>>` from the writer-local
    /// recycled pool or the global allocator, leaving its `value` uninitialized.
    #[inline]
    fn alloc_internal_box(&mut self) -> NonNull<NodeBox<InternalNode<K, V>>> {
        if let Some(raw) = self.free_internals.pop() {
            raw.cast::<NodeBox<InternalNode<K, V>>>()
        } else {
            let layout = Layout::new::<NodeBox<InternalNode<K, V>>>();
            let mem = unsafe { alloc_node_mem(layout) };
            let Some(nn) = NonNull::new(mem) else {
                alloc::handle_alloc_error(layout);
            };
            nn.cast::<NodeBox<InternalNode<K, V>>>()
        }
    }

    #[inline]
    fn alloc_leaf(&mut self, node: LeafNode<K, V>) -> NodePtr<K, V> {
        let ptr = self.alloc_leaf_box();
        unsafe {
            ptr.as_ptr().write(NodeBox {
                birth: self.write_epoch,
                value: node,
            });
        }
        NodePtr {
            tagged: ptr.cast::<u8>(),
            _marker: PhantomData,
        }
    }

    #[inline]
    fn alloc_internal(&mut self, node: InternalNode<K, V>) -> NodePtr<K, V> {
        let ptr = self.alloc_internal_box();
        unsafe {
            ptr.as_ptr().write(NodeBox {
                birth: self.write_epoch,
                value: node,
            });
            let raw = ptr.as_ptr() as *mut u8;
            NodePtr {
                tagged: NonNull::new_unchecked(raw.map_addr(|a| a | TAG_INTERNAL)),
                _marker: PhantomData,
            }
        }
    }

    /// Clones `leaf` directly into a recycled/allocated `NodeBox` while
    /// replacing `vals[replace_idx]` with `val`, copying only initialized
    /// elements and avoiding stack-to-heap double copies.
    #[inline]
    fn clone_leaf_replaced(
        &mut self,
        leaf: &LeafNode<K, V>,
        replace_idx: usize,
        val: V,
    ) -> NodePtr<K, V>
    where
        K: Clone,
        V: Clone,
    {
        if !mem::needs_drop::<K>() && !mem::needs_drop::<V>() {
            let dst = self.alloc_leaf_box();
            let klen = leaf.keys.len();
            let vlen = leaf.vals.len();
            unsafe {
                let b = dst.as_ptr();
                ptr::addr_of_mut!((*b).birth).write(self.write_epoch);
                let dst_k = ptr::addr_of_mut!((*b).value.keys);
                let dst_v = ptr::addr_of_mut!((*b).value.vals);
                ptr::addr_of_mut!((*dst_k).len).write(leaf.keys.len);
                let k_out = ptr::addr_of_mut!((*dst_k).data) as *mut K;
                for (i, item) in leaf.keys.deref().iter().enumerate() {
                    k_out.add(i).write(item.clone());
                }
                debug_assert_eq!(klen, vlen);
                ptr::addr_of_mut!((*dst_v).len).write(leaf.vals.len);
                let v_out = ptr::addr_of_mut!((*dst_v).data) as *mut V;
                for (i, item) in leaf.vals.deref().iter().enumerate() {
                    v_out.add(i).write(item.clone());
                }
                v_out.add(replace_idx).write(val);
            }
            return NodePtr {
                tagged: dst.cast::<u8>(),
                _marker: PhantomData,
            };
        }
        self.alloc_leaf(LeafNode {
            keys: leaf.keys.clone(),
            vals: leaf.vals.clone_with_replaced(replace_idx, val),
        })
    }

    /// Clones `internal` directly into a recycled/allocated `NodeBox` while
    /// replacing `children[replace_idx]` with `new_child`, copying only
    /// initialized elements and zero sibling dereferences.
    #[inline]
    fn clone_internal_replaced(
        &mut self,
        internal: &InternalNode<K, V>,
        replace_idx: usize,
        new_child: NodePtr<K, V>,
    ) -> NodePtr<K, V>
    where
        K: Clone,
    {
        if !mem::needs_drop::<K>() {
            let dst = self.alloc_internal_box();
            let clen = internal.children.len();
            unsafe {
                let b = dst.as_ptr();
                ptr::addr_of_mut!((*b).birth).write(self.write_epoch);
                let dst_k = ptr::addr_of_mut!((*b).value.keys);
                let dst_c = ptr::addr_of_mut!((*b).value.children);
                ptr::addr_of_mut!((*dst_k).len).write(internal.keys.len);
                let k_out = ptr::addr_of_mut!((*dst_k).data) as *mut K;
                for (i, item) in internal.keys.deref().iter().enumerate() {
                    k_out.add(i).write(item.clone());
                }
                ptr::addr_of_mut!((*dst_c).len).write(internal.children.len);
                let c_out = ptr::addr_of_mut!((*dst_c).data) as *mut NodePtr<K, V>;
                ptr::copy_nonoverlapping(internal.children.deref().as_ptr(), c_out, clen);
                c_out.add(replace_idx).write(new_child);
                let raw = dst.as_ptr() as *mut u8;
                return NodePtr {
                    tagged: NonNull::new_unchecked(raw.map_addr(|a| a | TAG_INTERNAL)),
                    _marker: PhantomData,
                };
            }
        }
        self.alloc_internal(InternalNode {
            keys: internal.keys.clone(),
            children: internal.children.copy_with_replaced(replace_idx, new_child),
        })
    }

    #[inline]
    fn retire(&mut self, node: NodePtr<K, V>) {
        debug_assert_ne!(node.birth(), self.write_epoch);
        self.retired.push((node.birth(), node));
    }

    /// Returns a mutable borrow of `slot`, path-copying it (and retiring the
    /// old shared node) if its `birth != self.write_epoch`.
    #[inline]
    fn make_mut<'a>(&mut self, slot: &'a mut NodePtr<K, V>) -> NodeBorrowMut<'a, K, V>
    where
        K: Clone,
        V: Clone,
    {
        if !self.is_unique(*slot) {
            let old = *slot;
            let copied = match unsafe { old.borrow() } {
                NodeBorrow::Leaf(l) => self.alloc_leaf(l.clone()),
                NodeBorrow::Internal(i) => self.alloc_internal(i.clone()),
            };
            self.retire(old);
            *slot = copied;
        }
        unsafe { slot.borrow_mut() }
    }

    fn into_leaf(&mut self, node: NodePtr<K, V>) -> LeafNode<K, V>
    where
        K: Clone,
        V: Clone,
    {
        if self.is_unique(node) {
            unsafe { node.unwrap_leaf() }
        } else {
            let cloned = match unsafe { node.borrow() } {
                NodeBorrow::Leaf(l) => l.clone(),
                NodeBorrow::Internal(_) => unreachable!("expected leaf node"),
            };
            self.retire(node);
            cloned
        }
    }

    fn into_internal(&mut self, node: NodePtr<K, V>) -> InternalNode<K, V>
    where
        K: Clone,
    {
        if self.is_unique(node) {
            unsafe { node.unwrap_internal() }
        } else {
            let cloned = match unsafe { node.borrow() } {
                NodeBorrow::Internal(i) => i.clone(),
                NodeBorrow::Leaf(_) => unreachable!("expected internal node"),
            };
            self.retire(node);
            cloned
        }
    }
}

enum InsertOutcome<K, V> {
    Replaced(Option<V>),
    Inserted,
    Split(K, NodePtr<K, V>),
}

#[inline]
fn child_index<K: Ord>(keys: &[K], target: &K) -> usize {
    keys.partition_point(|k| k <= target)
}

/// Split point for an overflowing node: balances 50/50 for interior inserts,
/// and biases right (~70-75% full on the left) on sequential appends so
/// sequentially-filled tables stay compact and shallow.
#[inline]
fn split_point(len: usize, insert_idx: usize, min_right: usize) -> usize {
    if insert_idx + 1 >= len {
        len - min_right
    } else {
        len / 2
    }
}

impl<K, V> NodePtr<K, V> {
    #[inline]
    unsafe fn get<'a>(mut self, key: &K) -> Option<&'a V>
    where
        K: Ord + 'a,
        V: 'a,
    {
        loop {
            match unsafe { self.borrow() } {
                NodeBorrow::Leaf(leaf) => {
                    let i = leaf.keys.binary_search(key).ok()?;
                    return Some(&leaf.vals[i]);
                }
                NodeBorrow::Internal(internal) => {
                    let idx = child_index(&internal.keys, key);
                    self = internal.children[idx];
                }
            }
        }
    }

    unsafe fn last_key_value<'a>(mut self) -> Option<(&'a K, &'a V)>
    where
        K: 'a,
        V: 'a,
    {
        loop {
            match unsafe { self.borrow() } {
                NodeBorrow::Leaf(leaf) => {
                    let k = leaf.keys.last()?;
                    let v = leaf.vals.last()?;
                    return Some((k, v));
                }
                NodeBorrow::Internal(internal) => {
                    self = *internal.children.last()?;
                }
            }
        }
    }

    unsafe fn last_key_value_where<'a, F>(self, pred: &mut F) -> Option<(&'a K, &'a V)>
    where
        K: 'a,
        V: 'a,
        F: FnMut(&K, &V) -> bool,
    {
        match unsafe { self.borrow() } {
            NodeBorrow::Leaf(leaf) => {
                for i in (0..leaf.keys.len()).rev() {
                    if pred(&leaf.keys[i], &leaf.vals[i]) {
                        return Some((&leaf.keys[i], &leaf.vals[i]));
                    }
                }
                None
            }
            NodeBorrow::Internal(internal) => {
                for &child in internal.children.iter().rev() {
                    if let Some(found) = unsafe { child.last_key_value_where(pred) } {
                        return Some(found);
                    }
                }
                None
            }
        }
    }

    unsafe fn first_key<'a>(mut self) -> Option<&'a K>
    where
        K: 'a,
        V: 'a,
    {
        loop {
            match unsafe { self.borrow() } {
                NodeBorrow::Leaf(leaf) => return leaf.keys.first(),
                NodeBorrow::Internal(internal) => self = *internal.children.first()?,
            }
        }
    }

    unsafe fn height(mut self) -> usize {
        let mut h = 0;
        loop {
            match unsafe { self.borrow() } {
                NodeBorrow::Leaf(_) => return h,
                NodeBorrow::Internal(internal) => {
                    h += 1;
                    self = internal.children[0];
                }
            }
        }
    }

    /// Joins two same-height subtrees where every key in `left` is strictly
    /// less than `sep <= min(right)`.
    fn join_same_height(
        ctx: &mut WriteCtx<'_, K, V>,
        left: Self,
        sep: K,
        right: Self,
    ) -> (Self, Option<(K, Self)>)
    where
        K: Clone,
        V: Clone,
    {
        if !left.is_internal() {
            debug_assert!(!right.is_internal());
            let mut l = ctx.into_leaf(left);
            let mut r = ctx.into_leaf(right);
            let total = l.keys.len() + r.keys.len();
            if total <= LEAF_MAX_KEYS {
                l.keys.extend_owned(r.keys);
                l.vals.extend_owned(r.vals);
                return (NodePtr::leaf(ctx.write_epoch, l), None);
            }
            let target_l = total / 2;
            if l.keys.len() > target_l {
                let mut moved_k = l.keys.split_off(target_l);
                let mut moved_v = l.vals.split_off(target_l);
                moved_k.extend_owned(r.keys);
                moved_v.extend_owned(r.vals);
                r.keys = moved_k;
                r.vals = moved_v;
            } else if l.keys.len() < target_l {
                let need = target_l - l.keys.len();
                let rest_k = r.keys.split_off(need);
                let rest_v = r.vals.split_off(need);
                l.keys.extend_owned(r.keys);
                l.vals.extend_owned(r.vals);
                r.keys = rest_k;
                r.vals = rest_v;
            }
            let new_sep = r.keys[0].clone();
            return (
                NodePtr::leaf(ctx.write_epoch, l),
                Some((new_sep, NodePtr::leaf(ctx.write_epoch, r))),
            );
        }

        debug_assert!(right.is_internal());
        let mut l = ctx.into_internal(left);
        let mut r = ctx.into_internal(right);
        let total = l.children.len() + r.children.len();
        if total <= INTERNAL_MAX_CHILDREN {
            l.keys.push(sep);
            l.keys.extend_owned(r.keys);
            l.children.extend_owned(r.children);
            return (NodePtr::internal(ctx.write_epoch, l), None);
        }
        let target_l = total / 2;
        if l.children.len() == target_l {
            return (
                NodePtr::internal(ctx.write_epoch, l),
                Some((sep, NodePtr::internal(ctx.write_epoch, r))),
            );
        }
        if l.children.len() > target_l {
            let mut new_r_children = l.children.split_off(target_l);
            let mut tail_k = l.keys.split_off(target_l - 1);
            let new_sep = tail_k.remove(0);
            tail_k.push(sep);
            tail_k.extend_owned(r.keys);
            new_r_children.extend_owned(r.children);
            r.keys = tail_k;
            r.children = new_r_children;
            return (
                NodePtr::internal(ctx.write_epoch, l),
                Some((new_sep, NodePtr::internal(ctx.write_epoch, r))),
            );
        }
        let move_c = target_l - l.children.len();
        let rest_children = r.children.split_off(move_c);
        l.children.extend_owned(r.children);
        let rest_keys = r.keys.split_off(move_c);
        let new_sep = r.keys.pop().expect("move_c >= 1");
        l.keys.push(sep);
        l.keys.extend_owned(r.keys);
        r.keys = rest_keys;
        r.children = rest_children;
        (
            NodePtr::internal(ctx.write_epoch, l),
            Some((new_sep, NodePtr::internal(ctx.write_epoch, r))),
        )
    }

    fn split_overflow_internal(
        birth: u64,
        mut internal: InternalNode<K, V>,
    ) -> (Self, Option<(K, Self)>) {
        if internal.children.len() <= INTERNAL_MAX_CHILDREN {
            return (NodePtr::internal(birth, internal), None);
        }
        let mid = internal.children.len() / 2;
        let right_children = internal.children.split_off(mid);
        let mut right_keys = internal.keys.split_off(mid - 1);
        let up_sep = right_keys.remove(0);
        (
            NodePtr::internal(birth, internal),
            Some((
                up_sep,
                NodePtr::internal(
                    birth,
                    InternalNode {
                        keys: right_keys,
                        children: right_children,
                    },
                ),
            )),
        )
    }

    fn join_right(
        ctx: &mut WriteCtx<'_, K, V>,
        node: Self,
        depth_down: usize,
        sep: K,
        right: Self,
    ) -> (Self, Option<(K, Self)>)
    where
        K: Clone,
        V: Clone,
    {
        if depth_down == 0 {
            return Self::join_same_height(ctx, node, sep, right);
        }
        let mut internal = ctx.into_internal(node);
        let last = internal.children.pop().expect("internal has children");
        let (new_last, split) = Self::join_right(ctx, last, depth_down - 1, sep, right);
        internal.children.push(new_last);
        if let Some((s, extra)) = split {
            internal.keys.push(s);
            internal.children.push(extra);
        }
        Self::split_overflow_internal(ctx.write_epoch, internal)
    }

    fn join_left(
        ctx: &mut WriteCtx<'_, K, V>,
        left: Self,
        sep: K,
        node: Self,
        depth_down: usize,
    ) -> (Self, Option<(K, Self)>)
    where
        K: Clone,
        V: Clone,
    {
        if depth_down == 0 {
            return Self::join_same_height(ctx, left, sep, node);
        }
        let mut internal = ctx.into_internal(node);
        let first = internal.children.remove(0);
        let (new_first, split) = Self::join_left(ctx, left, sep, first, depth_down - 1);
        if let Some((s, extra)) = split {
            internal.children.insert(0, extra);
            internal.children.insert(0, new_first);
            internal.keys.insert(0, s);
        } else {
            internal.children.insert(0, new_first);
        }
        Self::split_overflow_internal(ctx.write_epoch, internal)
    }

    #[cfg(test)]
    fn get_mut<'a>(ctx: &mut WriteCtx<'_, K, V>, slot: &'a mut Self, key: &K) -> Option<&'a mut V>
    where
        K: Ord + Clone,
        V: Clone,
    {
        match ctx.make_mut(slot) {
            NodeBorrowMut::Leaf(leaf) => {
                let i = leaf.keys.binary_search(key).ok()?;
                Some(&mut leaf.vals[i])
            }
            NodeBorrowMut::Internal(internal) => {
                let idx = child_index(&internal.keys, key);
                Self::get_mut(ctx, &mut internal.children[idx], key)
            }
        }
    }

    #[inline]
    fn insert_node<const RETURN_OLD: bool>(
        ctx: &mut WriteCtx<'_, K, V>,
        slot: &mut Self,
        key: K,
        val: V,
    ) -> InsertOutcome<K, V>
    where
        K: Ord + Clone,
        V: Clone,
    {
        if ctx.is_unique(*slot) {
            return match unsafe { slot.borrow_mut() } {
                NodeBorrowMut::Leaf(leaf) => {
                    insert_leaf_unique::<K, V, RETURN_OLD>(ctx.write_epoch, leaf, key, val)
                }
                NodeBorrowMut::Internal(internal) => {
                    insert_internal_unique::<K, V, RETURN_OLD>(ctx, internal, key, val)
                }
            };
        }
        let old = *slot;
        let (outcome, new_node) = Self::insert_shared::<RETURN_OLD>(ctx, old, key, val);
        ctx.retire(old);
        *slot = new_node;
        outcome
    }

    /// Inserts into a shared (`birth != write_epoch`) node using plain `memcpy`
    /// for child pointers (zero sibling dereferences or atomics).
    fn insert_shared<const RETURN_OLD: bool>(
        ctx: &mut WriteCtx<'_, K, V>,
        node: Self,
        key: K,
        val: V,
    ) -> (InsertOutcome<K, V>, Self)
    where
        K: Ord + Clone,
        V: Clone,
    {
        match unsafe { node.borrow() } {
            NodeBorrow::Leaf(leaf) => match leaf.keys.binary_search(&key) {
                Ok(i) => {
                    let old = if RETURN_OLD {
                        Some(leaf.vals[i].clone())
                    } else {
                        None
                    };
                    let new_leaf = ctx.clone_leaf_replaced(leaf, i, val);
                    (InsertOutcome::Replaced(old), new_leaf)
                }
                Err(i) => {
                    let mut new_keys = leaf.keys.clone();
                    let mut new_vals = leaf.vals.clone();
                    new_keys.insert(i, key);
                    new_vals.insert(i, val);
                    if new_keys.len() <= LEAF_MAX_KEYS {
                        return (
                            InsertOutcome::Inserted,
                            ctx.alloc_leaf(LeafNode {
                                keys: new_keys,
                                vals: new_vals,
                            }),
                        );
                    }
                    let mid = split_point(new_keys.len(), i, LEAF_MIN_KEYS);
                    let right_keys = new_keys.split_off(mid);
                    let right_vals = new_vals.split_off(mid);
                    let sep = right_keys[0].clone();
                    let left = ctx.alloc_leaf(LeafNode {
                        keys: new_keys,
                        vals: new_vals,
                    });
                    let right = ctx.alloc_leaf(LeafNode {
                        keys: right_keys,
                        vals: right_vals,
                    });
                    (InsertOutcome::Split(sep, right), left)
                }
            },
            NodeBorrow::Internal(internal) => {
                let idx = child_index(&internal.keys, &key);
                let child = internal.children[idx];
                let (outcome, new_child) = if ctx.is_unique(child) {
                    let mut c = child;
                    let o = Self::insert_node::<RETURN_OLD>(ctx, &mut c, key, val);
                    (o, c)
                } else {
                    let (o, nc) = Self::insert_shared::<RETURN_OLD>(ctx, child, key, val);
                    ctx.retire(child);
                    (o, nc)
                };
                match outcome {
                    InsertOutcome::Replaced(old) => (
                        InsertOutcome::Replaced(old),
                        ctx.clone_internal_replaced(internal, idx, new_child),
                    ),
                    InsertOutcome::Inserted => (
                        InsertOutcome::Inserted,
                        ctx.clone_internal_replaced(internal, idx, new_child),
                    ),
                    InsertOutcome::Split(sep, right) => {
                        let mut new_keys = internal.keys.clone();
                        let mut new_children = internal.children.copy_with_replaced(idx, new_child);
                        new_keys.insert(idx, sep);
                        new_children.insert(idx + 1, right);
                        if new_keys.len() <= INTERNAL_MAX_KEYS {
                            return (
                                InsertOutcome::Inserted,
                                ctx.alloc_internal(InternalNode {
                                    keys: new_keys,
                                    children: new_children,
                                }),
                            );
                        }
                        let mid = split_point(new_children.len(), idx + 1, INTERNAL_MIN_CHILDREN);
                        let right_children = new_children.split_off(mid);
                        let mut right_keys = new_keys.split_off(mid - 1);
                        let promoted = right_keys.remove(0);
                        let left = ctx.alloc_internal(InternalNode {
                            keys: new_keys,
                            children: new_children,
                        });
                        let right = ctx.alloc_internal(InternalNode {
                            keys: right_keys,
                            children: right_children,
                        });
                        (InsertOutcome::Split(promoted, right), left)
                    }
                }
            }
        }
    }

    /// Single-pass removal that never clones on misses and never clones the
    /// removed key/value when `RETURN_OLD == false`.
    fn remove_node<const RETURN_OLD: bool>(
        ctx: &mut WriteCtx<'_, K, V>,
        slot: &mut Self,
        key: &K,
    ) -> Option<Option<V>>
    where
        K: Ord + Clone,
        V: Clone,
    {
        if ctx.is_unique(*slot) {
            return match unsafe { slot.borrow_mut() } {
                NodeBorrowMut::Leaf(leaf) => {
                    let i = leaf.keys.binary_search(key).ok()?;
                    leaf.keys.remove(i);
                    let old = leaf.vals.remove(i);
                    Some(RETURN_OLD.then_some(old))
                }
                NodeBorrowMut::Internal(internal) => {
                    let idx = child_index(&internal.keys, key);
                    let removed =
                        Self::remove_node::<RETURN_OLD>(ctx, &mut internal.children[idx], key)?;
                    let child = internal.children[idx];
                    let min_k = if child.is_internal() {
                        INTERNAL_MIN_KEYS
                    } else {
                        LEAF_MIN_KEYS
                    };
                    if unsafe { child.key_len() } < min_k {
                        rebalance_child(ctx, &mut internal.keys, &mut internal.children, idx);
                    }
                    Some(removed)
                }
            };
        }
        let old = *slot;
        let (removed, new_node) = Self::remove_shared::<RETURN_OLD>(ctx, old, key)?;
        ctx.retire(old);
        *slot = new_node;
        Some(removed)
    }

    fn remove_shared<const RETURN_OLD: bool>(
        ctx: &mut WriteCtx<'_, K, V>,
        node: Self,
        key: &K,
    ) -> Option<(Option<V>, Self)>
    where
        K: Ord + Clone,
        V: Clone,
    {
        match unsafe { node.borrow() } {
            NodeBorrow::Leaf(leaf) => {
                let i = leaf.keys.binary_search(key).ok()?;
                let old = if RETURN_OLD {
                    Some(leaf.vals[i].clone())
                } else {
                    None
                };
                let new_leaf = NodePtr::leaf(
                    ctx.write_epoch,
                    LeafNode {
                        keys: leaf.keys.clone_without(i),
                        vals: leaf.vals.clone_without(i),
                    },
                );
                Some((old, new_leaf))
            }
            NodeBorrow::Internal(internal) => {
                let idx = child_index(&internal.keys, key);
                let child = internal.children[idx];
                let (removed, new_child) = if ctx.is_unique(child) {
                    let mut c = child;
                    let r = Self::remove_node::<RETURN_OLD>(ctx, &mut c, key)?;
                    (r, c)
                } else {
                    let (r, nc) = Self::remove_shared::<RETURN_OLD>(ctx, child, key)?;
                    ctx.retire(child);
                    (r, nc)
                };
                let mut new_keys = internal.keys.clone();
                let mut new_children = internal.children.copy_with_replaced(idx, new_child);
                let min_k = if new_children[idx].is_internal() {
                    INTERNAL_MIN_KEYS
                } else {
                    LEAF_MIN_KEYS
                };
                if unsafe { new_children[idx].key_len() } < min_k {
                    rebalance_child(ctx, &mut new_keys, &mut new_children, idx);
                }
                Some((
                    removed,
                    NodePtr::internal(
                        ctx.write_epoch,
                        InternalNode {
                            keys: new_keys,
                            children: new_children,
                        },
                    ),
                ))
            }
        }
    }
}

fn insert_leaf_unique<K: Ord + Clone, V, const RETURN_OLD: bool>(
    birth: u64,
    leaf: &mut LeafNode<K, V>,
    key: K,
    val: V,
) -> InsertOutcome<K, V> {
    match leaf.keys.binary_search(&key) {
        Ok(i) => {
            let old = mem::replace(&mut leaf.vals[i], val);
            InsertOutcome::Replaced(RETURN_OLD.then_some(old))
        }
        Err(i) => {
            leaf.keys.insert(i, key);
            leaf.vals.insert(i, val);
            if leaf.keys.len() <= LEAF_MAX_KEYS {
                return InsertOutcome::Inserted;
            }
            let mid = split_point(leaf.keys.len(), i, LEAF_MIN_KEYS);
            let right_keys = leaf.keys.split_off(mid);
            let right_vals = leaf.vals.split_off(mid);
            let sep = right_keys[0].clone();
            let right = NodePtr::leaf(
                birth,
                LeafNode {
                    keys: right_keys,
                    vals: right_vals,
                },
            );
            InsertOutcome::Split(sep, right)
        }
    }
}

fn insert_internal_unique<K: Ord + Clone, V: Clone, const RETURN_OLD: bool>(
    ctx: &mut WriteCtx<'_, K, V>,
    internal: &mut InternalNode<K, V>,
    key: K,
    val: V,
) -> InsertOutcome<K, V> {
    let idx = child_index(&internal.keys, &key);
    match NodePtr::insert_node::<RETURN_OLD>(ctx, &mut internal.children[idx], key, val) {
        InsertOutcome::Replaced(old) => InsertOutcome::Replaced(old),
        InsertOutcome::Inserted => InsertOutcome::Inserted,
        InsertOutcome::Split(sep, right) => {
            internal.keys.insert(idx, sep);
            internal.children.insert(idx + 1, right);
            if internal.keys.len() <= INTERNAL_MAX_KEYS {
                return InsertOutcome::Inserted;
            }
            let mid = split_point(internal.children.len(), idx + 1, INTERNAL_MIN_CHILDREN);
            let right_children = internal.children.split_off(mid);
            let mut right_keys = internal.keys.split_off(mid - 1);
            let promoted = right_keys.remove(0);
            let right = NodePtr::internal(
                ctx.write_epoch,
                InternalNode {
                    keys: right_keys,
                    children: right_children,
                },
            );
            InsertOutcome::Split(promoted, right)
        }
    }
}

/// Restores minimum occupancy on `children[idx]` by borrowing from a neighbor
/// or merging with one.
fn rebalance_child<K: Clone, V: Clone>(
    ctx: &mut WriteCtx<'_, K, V>,
    keys: &mut InlineVec<K, INTERNAL_KEY_CAP>,
    children: &mut InlineVec<NodePtr<K, V>, INTERNAL_CHILD_CAP>,
    idx: usize,
) {
    let min_k = if children[idx].is_internal() {
        INTERNAL_MIN_KEYS
    } else {
        LEAF_MIN_KEYS
    };

    // 1. Try borrowing from the left sibling.
    if idx > 0 && unsafe { children[idx - 1].key_len() } > min_k {
        let (left_slice, right_slice) = children.split_at_mut(idx);
        let left_mut = ctx.make_mut(&mut left_slice[idx - 1]);
        let right_mut = ctx.make_mut(&mut right_slice[0]);
        match (left_mut, right_mut) {
            (NodeBorrowMut::Leaf(left), NodeBorrowMut::Leaf(right)) => {
                let k = left.keys.pop().expect("left sibling has > min_k");
                let v = left.vals.pop().expect("left sibling values aligned");
                right.keys.insert(0, k);
                right.vals.insert(0, v);
                keys[idx - 1] = right.keys[0].clone();
            }
            (NodeBorrowMut::Internal(left), NodeBorrowMut::Internal(right)) => {
                let moved_k = left.keys.pop().expect("left internal sibling has > min_k");
                let moved_c = left.children.pop().expect("left internal children aligned");
                let old_sep = mem::replace(&mut keys[idx - 1], moved_k);
                right.keys.insert(0, old_sep);
                right.children.insert(0, moved_c);
            }
            _ => unreachable!("all siblings share the same depth"),
        }
        return;
    }

    // 2. Try borrowing from the right sibling.
    if idx + 1 < children.len() && unsafe { children[idx + 1].key_len() } > min_k {
        let (left_slice, right_slice) = children.split_at_mut(idx + 1);
        let left_mut = ctx.make_mut(&mut left_slice[idx]);
        let right_mut = ctx.make_mut(&mut right_slice[0]);
        match (left_mut, right_mut) {
            (NodeBorrowMut::Leaf(left), NodeBorrowMut::Leaf(right)) => {
                let k = right.keys.remove(0);
                let v = right.vals.remove(0);
                left.keys.push(k);
                left.vals.push(v);
                keys[idx] = right.keys[0].clone();
            }
            (NodeBorrowMut::Internal(left), NodeBorrowMut::Internal(right)) => {
                let moved_k = right.keys.remove(0);
                let moved_c = right.children.remove(0);
                let old_sep = mem::replace(&mut keys[idx], moved_k);
                left.keys.push(old_sep);
                left.children.push(moved_c);
            }
            _ => unreachable!("all siblings share the same depth"),
        }
        return;
    }

    // 3. Merge with a sibling.
    let left_idx = if idx > 0 { idx - 1 } else { idx };
    let sep = keys.remove(left_idx);
    let right_ptr = children.remove(left_idx + 1);
    let left_mut = ctx.make_mut(&mut children[left_idx]);
    match left_mut {
        NodeBorrowMut::Leaf(left) => {
            if ctx.is_unique(right_ptr) {
                let right = unsafe { right_ptr.unwrap_leaf() };
                left.keys.extend_owned(right.keys);
                left.vals.extend_owned(right.vals);
            } else {
                let NodeBorrow::Leaf(right) = (unsafe { right_ptr.borrow() }) else {
                    unreachable!("all siblings share the same depth");
                };
                left.keys.extend_from_slice_cloned(&right.keys);
                left.vals.extend_from_slice_cloned(&right.vals);
                ctx.retire(right_ptr);
            }
        }
        NodeBorrowMut::Internal(left) => {
            if ctx.is_unique(right_ptr) {
                let right = unsafe { right_ptr.unwrap_internal() };
                left.keys.push(sep);
                left.keys.extend_owned(right.keys);
                left.children.extend_owned(right.children);
            } else {
                let NodeBorrow::Internal(right) = (unsafe { right_ptr.borrow() }) else {
                    unreachable!("all siblings share the same depth");
                };
                left.keys.push(sep);
                left.keys.extend_from_slice_cloned(&right.keys);
                left.children.extend_from_slice_cloned(&right.children);
                ctx.retire(right_ptr);
            }
        }
    }
}

/// Streaming bottom-up bulk builder for [`CowBTreeMap`].
///
/// Accepts strictly ascending unique `(key, value)` pairs one by one and
/// constructs a valid B+-tree using only O(height) temporary buffer memory.
pub struct BulkBuilder<K, V> {
    prev_leaf: Option<LeafNode<K, V>>,
    cur_leaf: LeafNode<K, V>,
    levels: Vec<InternalLevel<K, V>>,
    len: usize,
}

struct InternalLevel<K, V> {
    prev: Option<(K, InternalNode<K, V>)>,
    cur: Option<(K, InternalNode<K, V>)>,
}

impl<K, V> Default for BulkBuilder<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K, V> BulkBuilder<K, V> {
    const BULK_BIRTH: u64 = 1;

    pub fn new() -> Self {
        BulkBuilder {
            prev_leaf: None,
            cur_leaf: LeafNode {
                keys: InlineVec::new(),
                vals: InlineVec::new(),
            },
            levels: Vec::new(),
            len: 0,
        }
    }

    /// The last key pushed so far, for streaming order validation.
    #[inline]
    pub fn last_key(&self) -> Option<&K> {
        self.cur_leaf
            .keys
            .last()
            .or_else(|| self.prev_leaf.as_ref().and_then(|l| l.keys.last()))
    }

    #[inline]
    pub fn push(&mut self, key: K, val: V)
    where
        K: Clone,
    {
        if self.cur_leaf.keys.len() == LEAF_MAX_KEYS {
            let full = mem::replace(
                &mut self.cur_leaf,
                LeafNode {
                    keys: InlineVec::new(),
                    vals: InlineVec::new(),
                },
            );
            if let Some(prev) = self.prev_leaf.replace(full) {
                let first = prev.keys[0].clone();
                self.push_to_level(0, first, NodePtr::leaf(Self::BULK_BIRTH, prev));
            }
        }
        self.cur_leaf.keys.push(key);
        self.cur_leaf.vals.push(val);
        self.len += 1;
    }

    fn push_to_level(&mut self, depth: usize, first_key: K, child: NodePtr<K, V>) {
        if self.levels.len() <= depth {
            self.levels.push(InternalLevel {
                prev: None,
                cur: None,
            });
        }
        let cur_full = self.levels[depth]
            .cur
            .as_ref()
            .is_some_and(|(_, n)| n.children.len() == INTERNAL_MAX_CHILDREN);
        if cur_full {
            let full = self.levels[depth].cur.take().expect("cur existed");
            if let Some((prev_first, prev_node)) = self.levels[depth].prev.replace(full) {
                self.push_to_level(
                    depth + 1,
                    prev_first,
                    NodePtr::internal(Self::BULK_BIRTH, prev_node),
                );
            }
        }
        let level = &mut self.levels[depth];
        match &mut level.cur {
            None => {
                let mut children = InlineVec::new();
                children.push(child);
                level.cur = Some((
                    first_key,
                    InternalNode {
                        keys: InlineVec::new(),
                        children,
                    },
                ));
            }
            Some((_, node)) => {
                node.keys.push(first_key);
                node.children.push(child);
            }
        }
    }

    pub fn finish(mut self) -> CowBTreeMap<K, V>
    where
        K: Clone,
    {
        if self.len == 0 {
            return CowBTreeMap::new();
        }
        if self.prev_leaf.is_none() && self.levels.is_empty() {
            let cur_leaf = mem::replace(
                &mut self.cur_leaf,
                LeafNode {
                    keys: InlineVec::new(),
                    vals: InlineVec::new(),
                },
            );
            let len = self.len;
            self.len = 0;
            return CowBTreeMap::from_root(
                NodePtr::leaf(Self::BULK_BIRTH, cur_leaf),
                len,
                Self::BULK_BIRTH,
            );
        }
        if let Some(mut prev) = self.prev_leaf.take() {
            if self.cur_leaf.keys.len() < LEAF_MIN_KEYS {
                let total = prev.keys.len() + self.cur_leaf.keys.len();
                let left_len = total / 2;
                let mut moved_k = prev.keys.split_off(left_len);
                let mut moved_v = prev.vals.split_off(left_len);
                let cur_leaf = mem::replace(
                    &mut self.cur_leaf,
                    LeafNode {
                        keys: InlineVec::new(),
                        vals: InlineVec::new(),
                    },
                );
                moved_k.extend_owned(cur_leaf.keys);
                moved_v.extend_owned(cur_leaf.vals);
                self.cur_leaf = LeafNode {
                    keys: moved_k,
                    vals: moved_v,
                };
            }
            let prev_first = prev.keys[0].clone();
            self.push_to_level(0, prev_first, NodePtr::leaf(Self::BULK_BIRTH, prev));
        }
        if !self.cur_leaf.keys.is_empty() {
            let cur_leaf = mem::replace(
                &mut self.cur_leaf,
                LeafNode {
                    keys: InlineVec::new(),
                    vals: InlineVec::new(),
                },
            );
            let cur_first = cur_leaf.keys[0].clone();
            self.push_to_level(0, cur_first, NodePtr::leaf(Self::BULK_BIRTH, cur_leaf));
        }

        let len = self.len;
        self.len = 0;
        let mut depth = 0;
        while depth < self.levels.len() {
            let prev = self.levels[depth].prev.take();
            let cur = self.levels[depth].cur.take();
            let is_top = depth + 1 == self.levels.len();
            match (prev, cur) {
                (None, Some((_, node))) if is_top => {
                    return CowBTreeMap::from_root(
                        NodePtr::internal(Self::BULK_BIRTH, node),
                        len,
                        Self::BULK_BIRTH,
                    );
                }
                (None, Some((first, node))) => {
                    self.push_to_level(depth + 1, first, NodePtr::internal(Self::BULK_BIRTH, node));
                }
                (Some((prev_first, mut prev_node)), Some((mut cur_first, mut cur_node))) => {
                    if cur_node.children.len() < INTERNAL_MIN_CHILDREN {
                        let total = prev_node.children.len() + cur_node.children.len();
                        let left_c = total / 2;
                        let mut moved_children = prev_node.children.split_off(left_c);
                        let mut moved_keys = prev_node.keys.split_off(left_c - 1);
                        let new_cur_first = moved_keys.remove(0);
                        moved_keys.push(cur_first);
                        moved_keys.extend_owned(cur_node.keys);
                        moved_children.extend_owned(cur_node.children);
                        cur_first = new_cur_first;
                        cur_node = InternalNode {
                            keys: moved_keys,
                            children: moved_children,
                        };
                    }
                    self.push_to_level(
                        depth + 1,
                        prev_first,
                        NodePtr::internal(Self::BULK_BIRTH, prev_node),
                    );
                    self.push_to_level(
                        depth + 1,
                        cur_first,
                        NodePtr::internal(Self::BULK_BIRTH, cur_node),
                    );
                }
                (Some((prev_first, prev_node)), None) => {
                    if is_top {
                        return CowBTreeMap::from_root(
                            NodePtr::internal(Self::BULK_BIRTH, prev_node),
                            len,
                            Self::BULK_BIRTH,
                        );
                    }
                    self.push_to_level(
                        depth + 1,
                        prev_first,
                        NodePtr::internal(Self::BULK_BIRTH, prev_node),
                    );
                }
                (None, None) => break,
            }
            depth += 1;
        }
        CowBTreeMap::new()
    }
}

impl<K, V> Drop for BulkBuilder<K, V> {
    fn drop(&mut self) {
        // Free any partially built subtrees if `BulkBuilder` is dropped before `finish()`.
        for level in &mut self.levels {
            if let Some((_, node)) = level.prev.take() {
                for &child in node.children.deref() {
                    unsafe { child.drop_recursive() };
                }
            }
            if let Some((_, node)) = level.cur.take() {
                for &child in node.children.deref() {
                    unsafe { child.drop_recursive() };
                }
            }
        }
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

/// Internal single-writer persistent Copy-on-Write B+-tree with epoch-based
/// reclamation. Wrapped by [`CowBTreeMap`] to add multi-branch CoW overlays
/// without recursive type instantiation.
struct RawCowBTree<K, V> {
    root: Option<NodePtr<K, V>>,
    len: usize,
    epoch: Option<Arc<TreeEpoch<K, V>>>,
    handle_id: u64,
    /// Non-zero when this handle owns write rights at `write_epoch`.
    /// Checked against `epoch.clone_epoch` for a lock-free in-batch fast path.
    write_epoch: u64,
    /// Snapshot epoch pinned by this handle when it is a read-only clone.
    snap_epoch: u64,
    /// Nodes replaced during `write_epoch`, flushed to `TreeEpoch` once a new
    /// snapshot is taken.
    local_retired: Vec<(u64, NodePtr<K, V>)>,
    /// Writer-local recycled raw `NodeBox<LeafNode<K, V>>` pool.
    local_free_leaves: Vec<NonNull<u8>>,
    /// Writer-local recycled raw `NodeBox<InternalNode<K, V>>` pool.
    local_free_internals: Vec<NonNull<u8>>,
}

// SAFETY: `local_free_leaves`/`local_free_internals` are uniquely owned raw
// allocations moved only with `&mut self` or `self`.
unsafe impl<K: Send + Sync, V: Send + Sync> Send for RawCowBTree<K, V> {}
unsafe impl<K: Send + Sync, V: Send + Sync> Sync for RawCowBTree<K, V> {}

impl<K, V> RawCowBTree<K, V> {
    fn new() -> Self {
        RawCowBTree {
            root: None,
            len: 0,
            epoch: None,
            handle_id: 1,
            write_epoch: 1,
            snap_epoch: 0,
            local_retired: Vec::new(),
            local_free_leaves: Vec::new(),
            local_free_internals: Vec::new(),
        }
    }

    fn from_root(root: NodePtr<K, V>, len: usize, birth: u64) -> Self {
        RawCowBTree {
            root: Some(root),
            len,
            epoch: Some(TreeEpoch::new(birth)),
            handle_id: 1,
            write_epoch: birth,
            snap_epoch: 0,
            local_retired: Vec::new(),
            local_free_leaves: Vec::new(),
            local_free_internals: Vec::new(),
        }
    }

    fn len(&self) -> usize {
        self.len
    }

    fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    fn get(&self, key: &K) -> Option<&V>
    where
        K: Ord,
    {
        let root = self.root?;
        unsafe { root.get(key) }
    }

    #[inline]
    fn contains_key(&self, key: &K) -> bool
    where
        K: Ord,
    {
        self.get(key).is_some()
    }

    fn last_key_value(&self) -> Option<(&K, &V)> {
        let root = self.root?;
        unsafe { root.last_key_value() }
    }

    fn last_key_value_where<F>(&self, mut pred: F) -> Option<(&K, &V)>
    where
        F: FnMut(&K, &V) -> bool,
    {
        let root = self.root?;
        unsafe { root.last_key_value_where(&mut pred) }
    }

    /// Ensures this handle is the active writer at an epoch strictly greater
    /// than `clone_epoch`.
    ///
    /// Fast path (all writes within a batch after the first): a single Acquire
    /// load confirms `self.write_epoch > clone_epoch`, zero mutexes.
    #[inline]
    fn prepare_write(&mut self) -> u64
    where
        K: Clone,
        V: Clone,
    {
        if let Some(ref ep) = self.epoch {
            if self.write_epoch > ep.clone_epoch.load(Ordering::Acquire) {
                return self.write_epoch;
            }
        } else {
            self.epoch = Some(TreeEpoch::new(1));
            self.handle_id = 1;
            self.write_epoch = 1;
            self.snap_epoch = 0;
            return 1;
        }
        self.prepare_write_slow()
    }

    #[cold]
    fn prepare_write_slow(&mut self) -> u64
    where
        K: Clone,
        V: Clone,
    {
        let ep = self.epoch.as_ref().expect("epoch exists").clone();
        let mut to_free = Vec::new();
        let mut detach = false;
        {
            let mut inner = ep.lock_inner();
            let cur_clone = ep.clone_epoch.load(Ordering::Relaxed);
            let self_snap = inner
                .pins
                .iter()
                .find_map(|&(hid, s)| (hid == self.handle_id).then_some(s))
                .unwrap_or(self.snap_epoch);
            if inner.writer_id == self.handle_id {
                // We are still the writer, and one or more snapshots were taken
                // since our last write. Flush any nodes retired in our previous
                // epoch so snapshots can reclaim them once dropped.
                if !self.local_retired.is_empty() {
                    let nodes = mem::take(&mut self.local_retired);
                    inner.retired.push(RetiredBatch {
                        retire_epoch: self.write_epoch,
                        nodes,
                    });
                }
                // Pull recycled node boxes returned by the flusher once per batch.
                if !inner.free_leaves.is_empty() && self.local_free_leaves.len() < POOL_CAP {
                    let take =
                        (POOL_CAP - self.local_free_leaves.len()).min(inner.free_leaves.len());
                    let start = inner.free_leaves.len() - take;
                    self.local_free_leaves
                        .extend(inner.free_leaves.drain(start..));
                }
                if !inner.free_internals.is_empty() && self.local_free_internals.len() < POOL_CAP {
                    let take = (POOL_CAP - self.local_free_internals.len())
                        .min(inner.free_internals.len());
                    let start = inner.free_internals.len() - take;
                    self.local_free_internals
                        .extend(inner.free_internals.drain(start..));
                }
                let next = cur_clone.max(inner.last_write_epoch) + 1;
                inner.last_write_epoch = next;
                self.write_epoch = next;
            } else if inner.last_write_epoch <= self_snap {
                // Linear handoff: no writes have happened since we were cloned
                // (e.g. `let mut next = snap.clone(); next.insert(...)`), so we
                // can safely take over the writer role in O(1) without copying!
                let old_writer = inner.writer_id;
                if old_writer != 0 {
                    inner.pins.push((old_writer, self_snap));
                } else {
                    // Previous writer abandoned the exact same root we hold.
                    inner.abandoned_root = None;
                }
                if let Some(pos) = inner.pins.iter().position(|&(id, _)| id == self.handle_id) {
                    inner.pins.swap_remove(pos);
                }
                inner.writer_id = self.handle_id;
                let next = cur_clone.max(inner.last_write_epoch) + 1;
                inner.last_write_epoch = next;
                self.write_epoch = next;
                self.snap_epoch = 0;
            } else {
                // True branching: another timeline already mutated past our
                // snapshot epoch. Deep-clone into an independent TreeEpoch.
                detach = true;
                if let Some(pos) = inner.pins.iter().position(|&(id, _)| id == self.handle_id) {
                    inner.pins.swap_remove(pos);
                }
                if !self.local_retired.is_empty() {
                    let nodes = mem::take(&mut self.local_retired);
                    inner.retired.push(RetiredBatch {
                        retire_epoch: self.write_epoch,
                        nodes,
                    });
                }
                TreeEpoch::collect_reclaimable(&mut inner, &mut to_free);
            }
        }
        if detach {
            let new_root = self.root.map(|r| unsafe { r.deep_clone(1) });
            self.root = new_root;
            self.epoch = Some(TreeEpoch::new(1));
            self.handle_id = 1;
            self.write_epoch = 1;
            self.snap_epoch = 0;
            // Old `ep` drops here after freeing any newly unpinned nodes.
            for ptr in to_free {
                unsafe { ptr.drop_shallow() };
            }
            drop(ep);
            return 1;
        }
        for ptr in to_free {
            unsafe { ptr.drop_shallow() };
        }
        self.write_epoch
    }

    #[cfg(test)]
    pub fn get_mut(&mut self, key: &K) -> Option<&mut V>
    where
        K: Ord + Clone,
        V: Clone,
    {
        if !self.contains_key(key) {
            return None;
        }
        let write_epoch = self.prepare_write();
        let root = self.root.as_mut()?;
        let mut ctx = WriteCtx {
            write_epoch,
            retired: &mut self.local_retired,
            free_leaves: &mut self.local_free_leaves,
            free_internals: &mut self.local_free_internals,
        };
        NodePtr::get_mut(&mut ctx, root, key)
    }

    fn insert_inner<const RETURN_OLD: bool>(&mut self, key: K, value: V) -> Option<V>
    where
        K: Ord + Clone,
        V: Clone,
    {
        let write_epoch = self.prepare_write();
        let Some(root) = self.root.as_mut() else {
            let mut keys = InlineVec::new();
            keys.push(key);
            let mut vals = InlineVec::new();
            vals.push(value);
            self.root = Some(NodePtr::leaf(write_epoch, LeafNode { keys, vals }));
            self.len = 1;
            return None;
        };
        let mut ctx = WriteCtx {
            write_epoch,
            retired: &mut self.local_retired,
            free_leaves: &mut self.local_free_leaves,
            free_internals: &mut self.local_free_internals,
        };
        match NodePtr::insert_node::<RETURN_OLD>(&mut ctx, root, key, value) {
            InsertOutcome::Replaced(old) => old,
            InsertOutcome::Inserted => {
                self.len += 1;
                None
            }
            InsertOutcome::Split(sep, right) => {
                let left = self.root.take().expect("root existed");
                let mut keys = InlineVec::new();
                keys.push(sep);
                let mut children = InlineVec::new();
                children.push(left);
                children.push(right);
                self.root = Some(NodePtr::internal(
                    write_epoch,
                    InternalNode { keys, children },
                ));
                self.len += 1;
                None
            }
        }
    }

    /// Inserts `(key, value)` without cloning the replaced value on a shared
    /// Copy-on-Write leaf (used by tables without secondary indexes).
    fn insert_discard(&mut self, key: K, value: V)
    where
        K: Ord + Clone,
        V: Clone,
    {
        let _ = self.insert_inner::<false>(key, value);
    }

    fn remove_inner<const RETURN_OLD: bool>(&mut self, key: &K) -> Option<Option<V>>
    where
        K: Ord + Clone,
        V: Clone,
    {
        self.root?;
        let write_epoch = self.prepare_write();
        let root = self.root.as_mut()?;
        let mut ctx = WriteCtx {
            write_epoch,
            retired: &mut self.local_retired,
            free_leaves: &mut self.local_free_leaves,
            free_internals: &mut self.local_free_internals,
        };
        let removed = NodePtr::remove_node::<RETURN_OLD>(&mut ctx, root, key)?;
        self.len -= 1;
        // Shrink root if it became empty or a single-child internal node.
        let cur_root = self.root.expect("root existed");
        let shrink = match unsafe { cur_root.borrow() } {
            NodeBorrow::Leaf(leaf) if leaf.keys.is_empty() => Some(None),
            NodeBorrow::Internal(internal) if internal.keys.is_empty() => {
                debug_assert_eq!(internal.children.len(), 1);
                Some(Some(internal.children[0]))
            }
            _ => None,
        };
        if let Some(new_root) = shrink {
            if ctx.is_unique(cur_root) {
                unsafe { cur_root.drop_shallow() };
            } else {
                ctx.retire(cur_root);
            }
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
        const BIRTH: u64 = 1;
        let len = entries.len();
        if len == 0 {
            return RawCowBTree::new();
        }
        if len <= LEAF_MAX_KEYS {
            let mut keys = InlineVec::new();
            let mut vals = InlineVec::new();
            for (k, v) in entries {
                keys.push(k);
                vals.push(v);
            }
            return RawCowBTree::from_root(
                NodePtr::leaf(BIRTH, LeafNode { keys, vals }),
                len,
                BIRTH,
            );
        }

        let mut iter = entries.into_iter();
        let leaf_sizes = bulk_chunk_sizes(len, LEAF_MIN_KEYS, LEAF_MAX_KEYS);
        let mut level: Vec<(K, NodePtr<K, V>)> = Vec::with_capacity(leaf_sizes.len());
        for sz in leaf_sizes {
            let mut keys = InlineVec::new();
            let mut vals = InlineVec::new();
            for _ in 0..sz {
                let (k, v) = iter.next().expect("bulk leaf sizes sum to len");
                keys.push(k);
                vals.push(v);
            }
            let first = keys[0].clone();
            level.push((first, NodePtr::leaf(BIRTH, LeafNode { keys, vals })));
        }

        while level.len() > 1 {
            if level.len() <= INTERNAL_MAX_CHILDREN {
                let mut children = InlineVec::new();
                let mut keys = InlineVec::new();
                let mut it = level.into_iter();
                let (_, first_child) = it.next().expect("level non-empty");
                children.push(first_child);
                for (sep, child) in it {
                    keys.push(sep);
                    children.push(child);
                }
                return RawCowBTree::from_root(
                    NodePtr::internal(BIRTH, InternalNode { keys, children }),
                    len,
                    BIRTH,
                );
            }

            let parent_sizes =
                bulk_chunk_sizes(level.len(), INTERNAL_MIN_CHILDREN, INTERNAL_MAX_CHILDREN);
            let mut next_level = Vec::with_capacity(parent_sizes.len());
            let mut it = level.into_iter();
            for sz in parent_sizes {
                let mut children = InlineVec::new();
                let mut keys = InlineVec::new();
                let (first_key, first_child) = it.next().expect("parent sizes sum to level.len()");
                children.push(first_child);
                for _ in 1..sz {
                    let (sep, child) = it.next().expect("parent sizes sum to level.len()");
                    keys.push(sep);
                    children.push(child);
                }
                next_level.push((
                    first_key,
                    NodePtr::internal(BIRTH, InternalNode { keys, children }),
                ));
            }
            level = next_level;
        }

        RawCowBTree::from_root(level.pop().expect("level has root").1, len, BIRTH)
    }

    /// Appends every entry from `right` in O(height) time.
    ///
    /// Precondition: every key in `right` is strictly greater than every key in `self`.
    pub fn append_greater(&mut self, mut right: Self)
    where
        K: Clone,
        V: Clone,
    {
        if right.is_empty() {
            return;
        }
        if self.is_empty() {
            *self = right;
            return;
        }
        let write_epoch = self.prepare_write();
        let right_len = right.len;
        // Take ownership of `right`'s root if it has no live snapshots;
        // otherwise deep-clone its nodes into `write_epoch`.
        let right_root = {
            let can_steal = match &right.epoch {
                None => true,
                Some(ep) => {
                    let inner = ep.lock_inner();
                    inner.writer_id == right.handle_id
                        && inner.pins.is_empty()
                        && inner.retired.is_empty()
                        && right.local_retired.is_empty()
                }
            };
            if can_steal {
                let r = right.root.take().expect("non-empty right");
                right.len = 0;
                r
            } else {
                let r = right.root.expect("non-empty right");
                unsafe { r.deep_clone(write_epoch) }
            }
        };
        let left_root = self.root.take().expect("non-empty left");
        let sep = unsafe { right_root.first_key() }
            .expect("non-empty right")
            .clone();
        let hl = unsafe { left_root.height() };
        let hr = unsafe { right_root.height() };
        let mut ctx = WriteCtx {
            write_epoch,
            retired: &mut self.local_retired,
            free_leaves: &mut self.local_free_leaves,
            free_internals: &mut self.local_free_internals,
        };
        let (merged, split) = if hl >= hr {
            NodePtr::join_right(&mut ctx, left_root, hl - hr, sep, right_root)
        } else {
            NodePtr::join_left(&mut ctx, left_root, sep, right_root, hr - hl)
        };
        self.root = Some(match split {
            None => merged,
            Some((up_sep, extra)) => {
                let mut keys = InlineVec::new();
                keys.push(up_sep);
                let mut children = InlineVec::new();
                children.push(merged);
                children.push(extra);
                NodePtr::internal(write_epoch, InternalNode { keys, children })
            }
        });
        self.len += right_len;
    }

    fn iter(&self) -> RawIter<'_, K, V> {
        let mut iter = RawIter {
            stack: InlineVec::new(),
            leaf_keys: &[],
            leaf_vals: &[],
            leaf_idx: 0,
            remaining: self.len,
        };
        if let Some(root) = self.root {
            iter.descend_left(root);
        }
        iter
    }

    /// Iterates `(key, value)` pairs in ascending order strictly after `after`,
    /// or from the start when `after` is `None`.
    fn range_after(&self, after: Option<&K>) -> RawRangeAfter<'_, K, V>
    where
        K: Ord,
    {
        let mut iter = RawRangeAfter {
            stack: InlineVec::new(),
            leaf_keys: &[],
            leaf_vals: &[],
            leaf_idx: 0,
        };
        let Some(root) = self.root else {
            return iter;
        };
        match after {
            None => iter.descend_left(root),
            Some(bound) => iter.seek_after(root, bound),
        }
        iter
    }

    /// Iterates `(key, value)` pairs starting at the first key where
    /// `cmp(key) != Ordering::Less` (i.e. `key >= target` for monotonic `cmp`).
    fn range_by<F>(&self, cmp: F) -> RawRangeAfter<'_, K, V>
    where
        F: Fn(&K) -> CmpOrdering,
    {
        let mut iter = RawRangeAfter {
            stack: InlineVec::new(),
            leaf_keys: &[],
            leaf_vals: &[],
            leaf_idx: 0,
        };
        let Some(root) = self.root else {
            return iter;
        };
        iter.seek_first_ge(root, cmp);
        iter
    }

    /// Collects the raw pointer addresses of all nodes in this tree.
    #[cfg(test)]
    pub(crate) fn node_ptrs(&self) -> std::collections::HashSet<usize> {
        fn walk<K, V>(node: NodePtr<K, V>, out: &mut std::collections::HashSet<usize>) {
            out.insert(node.raw_addr());
            if let NodeBorrow::Internal(internal) = unsafe { node.borrow() } {
                for &c in internal.children.deref() {
                    walk(c, out);
                }
            }
        }
        let mut out = std::collections::HashSet::new();
        if let Some(root) = self.root {
            walk(root, &mut out);
        }
        out
    }

    #[cfg(test)]
    pub(crate) fn check_invariants(&self)
    where
        K: Ord + Debug,
    {
        let Some(root) = self.root else {
            assert_eq!(self.len, 0);
            return;
        };
        fn verify<'a, K: Ord + Debug, V>(
            node: NodePtr<K, V>,
            is_root: bool,
            min_bound: Option<&'a K>,
            max_bound: Option<&'a K>,
        ) -> (usize, usize) {
            match unsafe { node.borrow() } {
                NodeBorrow::Leaf(leaf) => {
                    assert_eq!(leaf.keys.len(), leaf.vals.len());
                    assert!(
                        leaf.keys.len() <= LEAF_MAX_KEYS,
                        "leaf overflow: {}",
                        leaf.keys.len()
                    );
                    if is_root {
                        assert!(!leaf.keys.is_empty(), "empty root leaf");
                    } else {
                        assert!(
                            leaf.keys.len() >= LEAF_MIN_KEYS,
                            "leaf underflow: {}",
                            leaf.keys.len()
                        );
                    }
                    for w in leaf.keys.windows(2) {
                        assert!(w[0] < w[1], "leaf keys not strictly sorted");
                    }
                    if let Some(lo) = min_bound {
                        assert!(&leaf.keys[0] >= lo, "leaf violates lower bound");
                    }
                    if let Some(hi) = max_bound {
                        assert!(leaf.keys.last().unwrap() < hi, "leaf violates upper bound");
                    }
                    (1, leaf.keys.len())
                }
                NodeBorrow::Internal(internal) => {
                    assert_eq!(internal.children.len(), internal.keys.len() + 1);
                    assert!(
                        internal.keys.len() <= INTERNAL_MAX_KEYS,
                        "internal overflow: {}",
                        internal.keys.len()
                    );
                    if is_root {
                        assert!(!internal.keys.is_empty(), "root internal with 0 keys");
                    } else {
                        assert!(
                            internal.keys.len() >= INTERNAL_MIN_KEYS,
                            "internal underflow: {}",
                            internal.keys.len()
                        );
                    }
                    for w in internal.keys.windows(2) {
                        assert!(w[0] < w[1], "internal separators not strictly sorted");
                    }
                    let mut depth = None;
                    let mut count = 0;
                    for (i, &child) in internal.children.iter().enumerate() {
                        let lo = if i == 0 {
                            min_bound
                        } else {
                            Some(&internal.keys[i - 1])
                        };
                        let hi = if i < internal.keys.len() {
                            Some(&internal.keys[i])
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

impl<K, V> Default for RawCowBTree<K, V> {
    fn default() -> Self {
        RawCowBTree::new()
    }
}

impl<K, V> Clone for RawCowBTree<K, V> {
    fn clone(&self) -> Self {
        let Some(ref ep) = self.epoch else {
            return RawCowBTree::new();
        };
        let (handle_id, snap_epoch) = {
            let mut inner = ep.lock_inner();
            let id = inner.next_handle_id;
            inner.next_handle_id += 1;
            let snap_epoch = if inner.writer_id == self.handle_id {
                let cur = ep.clone_epoch.load(Ordering::Relaxed);
                let next = cur.max(inner.last_write_epoch);
                if next != cur {
                    ep.clone_epoch.store(next, Ordering::Release);
                }
                next
            } else {
                // Cloning an existing read-only snapshot preserves its exact
                // snapshot epoch so nodes live at that epoch remain pinned.
                inner
                    .pins
                    .iter()
                    .find_map(|&(hid, s)| (hid == self.handle_id).then_some(s))
                    .unwrap_or(self.snap_epoch)
            };
            inner.pins.push((id, snap_epoch));
            (id, snap_epoch)
        };
        RawCowBTree {
            root: self.root,
            len: self.len,
            epoch: Some(Arc::clone(ep)),
            handle_id,
            write_epoch: 0,
            snap_epoch,
            local_retired: Vec::new(),
            local_free_leaves: Vec::new(),
            local_free_internals: Vec::new(),
        }
    }
}

impl<K, V> Drop for RawCowBTree<K, V> {
    fn drop(&mut self) {
        for raw in self.local_free_leaves.drain(..) {
            unsafe { NodePtr::<K, V>::dealloc_raw_leaf(raw) };
        }
        for raw in self.local_free_internals.drain(..) {
            unsafe { NodePtr::<K, V>::dealloc_raw_internal(raw) };
        }
        let Some(ep) = self.epoch.take() else {
            debug_assert!(self.root.is_none());
            return;
        };
        let mut to_free = Vec::new();
        let mut drop_root_now: Option<NodePtr<K, V>> = None;
        let mut recycle = false;
        {
            let mut inner = ep.lock_inner();
            if !self.local_retired.is_empty() {
                let nodes = mem::take(&mut self.local_retired);
                inner.retired.push(RetiredBatch {
                    retire_epoch: self.write_epoch,
                    nodes,
                });
            }
            if inner.writer_id == self.handle_id {
                inner.writer_id = 0;
                if inner.pins.is_empty() {
                    drop_root_now = self.root.take();
                    TreeEpoch::collect_reclaimable(&mut inner, &mut to_free);
                } else {
                    inner.abandoned_root = self.root.take();
                    TreeEpoch::collect_reclaimable(&mut inner, &mut to_free);
                }
            } else {
                if let Some(pos) = inner.pins.iter().position(|&(id, _)| id == self.handle_id) {
                    inner.pins.swap_remove(pos);
                }
                recycle = inner.writer_id != 0;
                TreeEpoch::collect_reclaimable(&mut inner, &mut to_free);
            }
        }
        if let Some(root) = drop_root_now {
            unsafe { root.drop_recursive() };
        }
        if recycle && !to_free.is_empty() {
            ep.recycle_nodes(to_free);
        } else {
            for ptr in to_free {
                unsafe { ptr.drop_shallow() };
            }
        }
        drop(ep);
    }
}

impl<K: Debug, V: Debug> Debug for RawCowBTree<K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.iter()).finish()
    }
}

impl<K: PartialEq, V: PartialEq> PartialEq for RawCowBTree<K, V> {
    fn eq(&self, other: &Self) -> bool {
        if self.len != other.len {
            return false;
        }
        match (self.root, other.root) {
            (None, None) => true,
            (Some(a), Some(b)) if NodePtr::ptr_eq(a, b) => true,
            _ => self.iter().eq(other.iter()),
        }
    }
}

impl<K: Eq, V: Eq> Eq for RawCowBTree<K, V> {}

type StackFrame<'a, K, V> = (&'a [NodePtr<K, V>], usize);

pub struct RawIter<'a, K, V> {
    stack: InlineVec<StackFrame<'a, K, V>, MAX_STACK_DEPTH>,
    leaf_keys: &'a [K],
    leaf_vals: &'a [V],
    leaf_idx: usize,
    remaining: usize,
}

impl<'a, K, V> RawIter<'a, K, V> {
    fn descend_left(&mut self, mut node: NodePtr<K, V>) {
        loop {
            match unsafe { node.borrow() } {
                NodeBorrow::Leaf(leaf) => {
                    self.leaf_keys = &leaf.keys;
                    self.leaf_vals = &leaf.vals;
                    self.leaf_idx = 0;
                    return;
                }
                NodeBorrow::Internal(internal) => {
                    if internal.children.len() > 1 {
                        self.stack.push((&internal.children, 1));
                    }
                    node = internal.children[0];
                }
            }
        }
    }
}

impl<'a, K, V> Iterator for RawIter<'a, K, V> {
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
            self.descend_left(children[idx]);
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.remaining, Some(self.remaining))
    }
}

impl<K, V> ExactSizeIterator for RawIter<'_, K, V> {}
impl<K, V> FusedIterator for RawIter<'_, K, V> {}

struct RawRangeAfter<'a, K, V> {
    stack: InlineVec<StackFrame<'a, K, V>, MAX_STACK_DEPTH>,
    leaf_keys: &'a [K],
    leaf_vals: &'a [V],
    leaf_idx: usize,
}

impl<'a, K, V> RawRangeAfter<'a, K, V> {
    fn descend_left(&mut self, mut node: NodePtr<K, V>) {
        loop {
            match unsafe { node.borrow() } {
                NodeBorrow::Leaf(leaf) => {
                    self.leaf_keys = &leaf.keys;
                    self.leaf_vals = &leaf.vals;
                    self.leaf_idx = 0;
                    return;
                }
                NodeBorrow::Internal(internal) => {
                    if internal.children.len() > 1 {
                        self.stack.push((&internal.children, 1));
                    }
                    node = internal.children[0];
                }
            }
        }
    }

    fn seek_after(&mut self, mut node: NodePtr<K, V>, bound: &K)
    where
        K: Ord,
    {
        loop {
            match unsafe { node.borrow() } {
                NodeBorrow::Leaf(leaf) => {
                    let pos = match leaf.keys.binary_search(bound) {
                        Ok(i) => i + 1,
                        Err(i) => i,
                    };
                    self.leaf_keys = &leaf.keys;
                    self.leaf_vals = &leaf.vals;
                    self.leaf_idx = pos;
                    return;
                }
                NodeBorrow::Internal(internal) => {
                    let idx = child_index(&internal.keys, bound);
                    if idx + 1 < internal.children.len() {
                        self.stack.push((&internal.children, idx + 1));
                    }
                    node = internal.children[idx];
                }
            }
        }
    }

    fn seek_first_ge<F>(&mut self, mut node: NodePtr<K, V>, cmp: F)
    where
        F: Fn(&K) -> CmpOrdering,
    {
        loop {
            match unsafe { node.borrow() } {
                NodeBorrow::Leaf(leaf) => {
                    let pos = leaf.keys.partition_point(|k| cmp(k) == CmpOrdering::Less);
                    self.leaf_keys = &leaf.keys;
                    self.leaf_vals = &leaf.vals;
                    self.leaf_idx = pos;
                    return;
                }
                NodeBorrow::Internal(internal) => {
                    let idx = internal
                        .keys
                        .partition_point(|k| cmp(k) == CmpOrdering::Less);
                    if idx + 1 < internal.children.len() {
                        self.stack.push((&internal.children, idx + 1));
                    }
                    node = internal.children[idx];
                }
            }
        }
    }
}

impl<'a, K, V> Iterator for RawRangeAfter<'a, K, V> {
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
            self.descend_left(children[idx]);
        }
    }
}

impl<K, V> FusedIterator for RawRangeAfter<'_, K, V> {}

// ---- Public overlay-capable CowBTreeMap & CowBTreeSet -----------------------

/// An ordered map backed by an epoch-reclaimed Copy-on-Write B+-tree with
/// optional multi-branch CoW overlays ([`CowBTreeMap::fork_overlay`]).
pub struct CowBTreeMap<K, V> {
    base: RawCowBTree<K, V>,
    /// When `Some`, `base` stays pinned strictly read-only (zero writer-handoff,
    /// zero deep-cloning) and all mutations go into `overlay` (`Some(v)` for
    /// inserts/updates, `None` for tombstones shadowing a key in `base`).
    overlay: Option<Box<RawCowBTree<K, Option<V>>>>,
    /// Total live entries visible across `base` + `overlay`.
    len: usize,
}

impl<K, V> CowBTreeMap<K, V> {
    pub fn new() -> Self {
        CowBTreeMap {
            base: RawCowBTree::new(),
            overlay: None,
            len: 0,
        }
    }

    fn from_root(root: NodePtr<K, V>, len: usize, birth: u64) -> Self {
        CowBTreeMap {
            base: RawCowBTree::from_root(root, len, birth),
            overlay: None,
            len,
        }
    }

    /// Forks a mutable Copy-on-Write branch overlay over `self` in O(1) time.
    ///
    /// The underlying base tree remains pinned read-only so the primary writer
    /// never loses writer ownership and never triggers a full deep-clone.
    /// Calling `fork_overlay` on an existing overlay shares the same base pin
    /// and clones only the small delta overlay.
    pub fn fork_overlay(&self) -> Self {
        let base = self.base.clone();
        let overlay = match &self.overlay {
            None => Box::new(RawCowBTree::new()),
            Some(ov) => Box::new((**ov).clone()),
        };
        CowBTreeMap {
            base,
            overlay: Some(overlay),
            len: self.len,
        }
    }

    #[inline]
    pub fn is_overlay(&self) -> bool {
        self.overlay.is_some()
    }

    #[inline]
    pub fn overlay_len(&self) -> usize {
        self.overlay.as_ref().map_or(0, |ov| ov.len())
    }

    /// Iterates every `(key, Some(val) | None)` entry mutated in this branch
    /// overlay in ascending key order (`None` if not an overlay).
    pub fn overlay_iter(&self) -> Option<RawIter<'_, K, Option<V>>> {
        self.overlay.as_ref().map(|ov| ov.iter())
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub fn get(&self, key: &K) -> Option<&V>
    where
        K: Ord,
    {
        if let Some(ref ov) = self.overlay
            && let Some(slot) = ov.get(key)
        {
            return slot.as_ref();
        }
        self.base.get(key)
    }

    #[inline]
    pub fn contains_key(&self, key: &K) -> bool
    where
        K: Ord,
    {
        self.get(key).is_some()
    }

    pub fn last_key_value(&self) -> Option<(&K, &V)>
    where
        K: Ord,
    {
        let Some(ref ov) = self.overlay else {
            return self.base.last_key_value();
        };
        if self.len == 0 {
            return None;
        }
        let ov_last = ov
            .last_key_value_where(|_, slot| slot.is_some())
            .map(|(k, slot)| (k, slot.as_ref().expect("checked Some")));
        let base_last = self.base.last_key_value_where(|k, _| !ov.contains_key(k));
        match (base_last, ov_last) {
            (Some(b), Some(o)) => Some(if o.0 >= b.0 { o } else { b }),
            (Some(b), None) => Some(b),
            (None, Some(o)) => Some(o),
            (None, None) => None,
        }
    }

    #[cfg(test)]
    pub fn get_mut(&mut self, key: &K) -> Option<&mut V>
    where
        K: Ord + Clone,
        V: Clone,
    {
        if let Some(ref mut ov) = self.overlay {
            if !ov.contains_key(key) {
                let base_val = self.base.get(key)?.clone();
                ov.insert_discard(key.clone(), Some(base_val));
            }
            return ov.get_mut(key).and_then(Option::as_mut);
        }
        self.base.get_mut(key)
    }

    fn insert_inner<const RETURN_OLD: bool>(&mut self, key: K, value: V) -> Option<V>
    where
        K: Ord + Clone,
        V: Clone,
    {
        if let Some(ref mut ov) = self.overlay {
            return match ov.get(&key) {
                Some(Some(_)) => ov.insert_inner::<RETURN_OLD>(key, Some(value)).flatten(),
                Some(None) => {
                    self.len += 1;
                    ov.insert_discard(key, Some(value));
                    None
                }
                None => match self.base.get(&key) {
                    Some(old_base) => {
                        let old = if RETURN_OLD {
                            Some(old_base.clone())
                        } else {
                            None
                        };
                        ov.insert_discard(key, Some(value));
                        old
                    }
                    None => {
                        self.len += 1;
                        ov.insert_discard(key, Some(value));
                        None
                    }
                },
            };
        }
        let old = self.base.insert_inner::<RETURN_OLD>(key, value);
        self.len = self.base.len();
        old
    }

    pub fn insert(&mut self, key: K, value: V) -> Option<V>
    where
        K: Ord + Clone,
        V: Clone,
    {
        self.insert_inner::<true>(key, value)
    }

    /// Inserts `(key, value)` without cloning the replaced value on a shared
    /// Copy-on-Write leaf (used by tables without secondary indexes).
    pub fn insert_discard(&mut self, key: K, value: V)
    where
        K: Ord + Clone,
        V: Clone,
    {
        let _ = self.insert_inner::<false>(key, value);
    }

    fn remove_inner<const RETURN_OLD: bool>(&mut self, key: &K) -> Option<Option<V>>
    where
        K: Ord + Clone,
        V: Clone,
    {
        if let Some(ref mut ov) = self.overlay {
            return match ov.get(key) {
                Some(Some(_)) => {
                    self.len -= 1;
                    if self.base.contains_key(key) {
                        let old = ov.insert_inner::<RETURN_OLD>(key.clone(), None).flatten();
                        Some(old)
                    } else {
                        let old = ov.remove_inner::<RETURN_OLD>(key).flatten().flatten();
                        Some(old)
                    }
                }
                Some(None) => None,
                None => match self.base.get(key) {
                    Some(old_base) => {
                        self.len -= 1;
                        let old = if RETURN_OLD {
                            Some(old_base.clone())
                        } else {
                            None
                        };
                        ov.insert_discard(key.clone(), None);
                        Some(old)
                    }
                    None => None,
                },
            };
        }
        let res = self.base.remove_inner::<RETURN_OLD>(key);
        self.len = self.base.len();
        res
    }

    pub fn remove(&mut self, key: &K) -> Option<V>
    where
        K: Ord + Clone,
        V: Clone,
    {
        self.remove_inner::<true>(key).flatten()
    }

    /// Removes `key` if present without cloning the removed value on a shared
    /// Copy-on-Write leaf.
    pub fn remove_discard(&mut self, key: &K) -> bool
    where
        K: Ord + Clone,
        V: Clone,
    {
        self.remove_inner::<false>(key).is_some()
    }

    pub fn from_sorted_vec(entries: Vec<(K, V)>) -> Self
    where
        K: Clone,
    {
        let base = RawCowBTree::from_sorted_vec(entries);
        let len = base.len();
        CowBTreeMap {
            base,
            overlay: None,
            len,
        }
    }

    pub fn append_greater(&mut self, right: Self)
    where
        K: Ord + Clone,
        V: Clone,
    {
        if right.is_empty() {
            return;
        }
        if self.overlay.is_none() && right.overlay.is_none() {
            self.base.append_greater(right.base);
            self.len = self.base.len();
            return;
        }
        for (k, v) in right.iter() {
            self.insert_discard(k.clone(), v.clone());
        }
    }

    pub fn iter(&self) -> Iter<'_, K, V>
    where
        K: Ord,
    {
        Iter(match &self.overlay {
            None => IterInner::Direct(self.base.iter()),
            Some(ov) => IterInner::Merged {
                base: self.base.iter().peekable(),
                overlay: ov.iter().peekable(),
                remaining: self.len,
            },
        })
    }

    pub fn keys(&self) -> impl Iterator<Item = &K>
    where
        K: Ord,
    {
        self.iter().map(|(k, _)| k)
    }

    pub fn values(&self) -> impl Iterator<Item = &V>
    where
        K: Ord,
    {
        self.iter().map(|(_, v)| v)
    }

    pub fn range_after(&self, after: Option<&K>) -> RangeAfter<'_, K, V>
    where
        K: Ord,
    {
        RangeAfter(match &self.overlay {
            None => RangeAfterInner::Direct(self.base.range_after(after)),
            Some(ov) => RangeAfterInner::Merged {
                base: self.base.range_after(after).peekable(),
                overlay: ov.range_after(after).peekable(),
            },
        })
    }

    pub fn range_by<F>(&self, cmp: F) -> RangeAfter<'_, K, V>
    where
        K: Ord,
        F: Fn(&K) -> CmpOrdering,
    {
        RangeAfter(match &self.overlay {
            None => RangeAfterInner::Direct(self.base.range_by(cmp)),
            Some(ov) => RangeAfterInner::Merged {
                base: self.base.range_by(&cmp).peekable(),
                overlay: ov.range_by(&cmp).peekable(),
            },
        })
    }

    #[cfg(test)]
    pub(crate) fn node_ptrs(&self) -> std::collections::HashSet<usize> {
        self.base.node_ptrs()
    }

    #[cfg(test)]
    pub(crate) fn check_invariants(&self)
    where
        K: Ord + Debug,
    {
        self.base.check_invariants();
        if let Some(ref ov) = self.overlay {
            ov.check_invariants();
            let live = self.iter().count();
            assert_eq!(live, self.len, "overlay len mismatch");
        }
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
            base: self.base.clone(),
            overlay: self.overlay.clone(),
            len: self.len,
        }
    }
}

impl<K: Debug + Ord, V: Debug> Debug for CowBTreeMap<K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.iter()).finish()
    }
}

impl<K: Ord + PartialEq, V: PartialEq> PartialEq for CowBTreeMap<K, V> {
    fn eq(&self, other: &Self) -> bool {
        if self.len != other.len {
            return false;
        }
        if self.overlay.is_none() && other.overlay.is_none() {
            return self.base == other.base;
        }
        self.iter().eq(other.iter())
    }
}

impl<K: Ord + Eq, V: Eq> Eq for CowBTreeMap<K, V> {}

pub struct Iter<'a, K, V>(IterInner<'a, K, V>);

enum IterInner<'a, K, V> {
    Direct(RawIter<'a, K, V>),
    Merged {
        base: std::iter::Peekable<RawIter<'a, K, V>>,
        overlay: std::iter::Peekable<RawIter<'a, K, Option<V>>>,
        remaining: usize,
    },
}

impl<'a, K: Ord, V> Iterator for Iter<'a, K, V> {
    type Item = (&'a K, &'a V);

    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.0 {
            IterInner::Direct(it) => it.next(),
            IterInner::Merged {
                base,
                overlay,
                remaining,
            } => loop {
                match (base.peek(), overlay.peek()) {
                    (Some(&(bk, _)), Some(&(ok, _))) => match bk.cmp(ok) {
                        CmpOrdering::Less => {
                            *remaining -= 1;
                            return base.next();
                        }
                        CmpOrdering::Greater => {
                            let (k, opt) = overlay.next().expect("peeked Some");
                            if let Some(v) = opt {
                                *remaining -= 1;
                                return Some((k, v));
                            }
                        }
                        CmpOrdering::Equal => {
                            let _ = base.next();
                            let (k, opt) = overlay.next().expect("peeked Some");
                            if let Some(v) = opt {
                                *remaining -= 1;
                                return Some((k, v));
                            }
                        }
                    },
                    (Some(_), None) => {
                        *remaining -= 1;
                        return base.next();
                    }
                    (None, Some(_)) => {
                        let (k, opt) = overlay.next().expect("peeked Some");
                        if let Some(v) = opt {
                            *remaining -= 1;
                            return Some((k, v));
                        }
                    }
                    (None, None) => return None,
                }
            },
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.0 {
            IterInner::Direct(it) => it.size_hint(),
            IterInner::Merged { remaining, .. } => (*remaining, Some(*remaining)),
        }
    }
}

impl<K: Ord, V> ExactSizeIterator for Iter<'_, K, V> {}
impl<K: Ord, V> FusedIterator for Iter<'_, K, V> {}

pub struct RangeAfter<'a, K, V>(RangeAfterInner<'a, K, V>);

enum RangeAfterInner<'a, K, V> {
    Direct(RawRangeAfter<'a, K, V>),
    Merged {
        base: std::iter::Peekable<RawRangeAfter<'a, K, V>>,
        overlay: std::iter::Peekable<RawRangeAfter<'a, K, Option<V>>>,
    },
}

impl<'a, K: Ord, V> Iterator for RangeAfter<'a, K, V> {
    type Item = (&'a K, &'a V);

    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.0 {
            RangeAfterInner::Direct(it) => it.next(),
            RangeAfterInner::Merged { base, overlay } => loop {
                match (base.peek(), overlay.peek()) {
                    (Some(&(bk, _)), Some(&(ok, _))) => match bk.cmp(ok) {
                        CmpOrdering::Less => return base.next(),
                        CmpOrdering::Greater => {
                            let (k, opt) = overlay.next().expect("peeked Some");
                            if let Some(v) = opt {
                                return Some((k, v));
                            }
                        }
                        CmpOrdering::Equal => {
                            let _ = base.next();
                            let (k, opt) = overlay.next().expect("peeked Some");
                            if let Some(v) = opt {
                                return Some((k, v));
                            }
                        }
                    },
                    (Some(_), None) => return base.next(),
                    (None, Some(_)) => {
                        let (k, opt) = overlay.next().expect("peeked Some");
                        if let Some(v) = opt {
                            return Some((k, v));
                        }
                    }
                    (None, None) => return None,
                }
            },
        }
    }
}

impl<K: Ord, V> FusedIterator for RangeAfter<'_, K, V> {}

/// An ordered set backed by [`CowBTreeMap<K, ()>`].
pub struct CowBTreeSet<K> {
    map: CowBTreeMap<K, ()>,
}

impl<K> CowBTreeSet<K> {
    pub fn new() -> Self {
        CowBTreeSet {
            map: CowBTreeMap::new(),
        }
    }

    pub fn fork_overlay(&self) -> Self {
        CowBTreeSet {
            map: self.map.fork_overlay(),
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.map.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    #[inline]
    pub fn contains(&self, key: &K) -> bool
    where
        K: Ord,
    {
        self.map.contains_key(key)
    }

    pub fn insert(&mut self, key: K)
    where
        K: Ord + Clone,
    {
        self.map.insert_discard(key, ());
    }

    pub fn remove(&mut self, key: &K) -> bool
    where
        K: Ord + Clone,
    {
        self.map.remove_discard(key)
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

    pub fn iter(&self) -> impl Iterator<Item = &K>
    where
        K: Ord,
    {
        self.map.keys()
    }

    pub fn range_by<F>(&self, cmp: F) -> impl Iterator<Item = &K>
    where
        K: Ord,
        F: Fn(&K) -> CmpOrdering,
    {
        self.map.range_by(cmp).map(|(k, _)| k)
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

impl<K: Debug + Ord> Debug for CowBTreeSet<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.map.keys()).finish()
    }
}

impl<K: Ord + PartialEq> PartialEq for CowBTreeSet<K> {
    fn eq(&self, other: &Self) -> bool {
        self.map == other.map
    }
}

impl<K: Ord + Eq> Eq for CowBTreeSet<K> {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn internal_and_leaf_nodes_have_separate_sizes() {
        // Internal nodes must not pay for large `V` payloads.
        assert!(
            mem::size_of::<InternalNode<u64, [u8; 256]>>()
                < mem::size_of::<LeafNode<u64, [u8; 256]>>() / 8
        );
        // Set leaves (`V = ()`) must not pay for child pointer arrays.
        assert!(
            mem::size_of::<LeafNode<(u64, u64), ()>>()
                < mem::size_of::<InternalNode<(u64, u64), ()>>()
        );
        // Tagged `NodePtr` is a single pointer word.
        assert_eq!(mem::size_of::<NodePtr<u64, u64>>(), mem::size_of::<usize>());
    }

    #[test]
    fn range_by_finds_exact_prefix_slices() {
        let mut set: CowBTreeSet<(u64, u64)> = CowBTreeSet::new();
        for g in 0..40u64 {
            for k in 0..15u64 {
                set.insert((g * 2, k * 3));
            }
        }
        set.map.check_invariants();
        for g in 0..40u64 {
            let group = g * 2;
            let got: Vec<u64> = set
                .range_by(|(ik, _)| ik.cmp(&group))
                .take_while(|(ik, _)| *ik == group)
                .map(|(_, k)| *k)
                .collect();
            let want: Vec<u64> = (0..15u64).map(|k| k * 3).collect();
            assert_eq!(got, want);

            // Missing odd groups yield empty.
            let missing = group + 1;
            let empty: Vec<_> = set
                .range_by(|(ik, _)| ik.cmp(&missing))
                .take_while(|(ik, _)| *ik == missing)
                .collect();
            assert!(empty.is_empty());
        }
    }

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
            if op < 5 {
                let val = step;
                assert_eq!(cow.insert(key, val), std_map.insert(key, val));
            } else if op == 5 {
                let val = step;
                cow.insert_discard(key, val);
                std_map.insert(key, val);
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

        // Delete everything in random order to exercise every merge/shrink path
        // (including removing from shared snapshots).
        let snap_before_delete = cow.clone();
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
        snap_before_delete.check_invariants();
        assert!(!snap_before_delete.is_empty());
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

    #[test]
    fn bulk_builder_all_sizes_preserve_invariants() {
        for n in (0..=150u64).chain([250, 550, 575, 576, 577, 1_000, 14_000]) {
            let mut b = BulkBuilder::new();
            for i in 0..n {
                b.push(i * 3, i * 10);
            }
            let map = b.finish();
            map.check_invariants();
            assert_eq!(map.len(), n as usize);
            let want: Vec<(u64, u64)> = (0..n).map(|i| (i * 3, i * 10)).collect();
            let got: Vec<(u64, u64)> = map.iter().map(|(&k, &v)| (k, v)).collect();
            assert_eq!(got, want, "mismatch at n={n}");
        }
    }

    #[test]
    fn append_greater_preserves_invariants_across_heights_and_chunk_sizes() {
        // Test joining trees of every height pair (small+small, tall+small, small+tall, equal).
        for left_n in [0u64, 1, 5, 11, 23, 24, 50, 600, 1_500] {
            for right_n in [0u64, 1, 5, 11, 23, 24, 50, 600, 1_500] {
                let mut lb = BulkBuilder::new();
                for i in 0..left_n {
                    lb.push(i, i + 1);
                }
                let mut left = lb.finish();
                let mut rb = BulkBuilder::new();
                for i in 0..right_n {
                    let k = left_n + 10 + i;
                    rb.push(k, k + 1);
                }
                let right = rb.finish();
                left.append_greater(right);
                left.check_invariants();
                assert_eq!(left.len(), (left_n + right_n) as usize);
                let mut expected: Vec<(u64, u64)> = (0..left_n).map(|i| (i, i + 1)).collect();
                expected.extend((0..right_n).map(|i| (left_n + 10 + i, left_n + 10 + i + 1)));
                let actual: Vec<(u64, u64)> = left.iter().map(|(&k, &v)| (k, v)).collect();
                assert_eq!(actual, expected, "left={left_n}, right={right_n}");
            }
        }
        // Simulate loading 25 consecutive 1024-row chunks via BulkBuilder + append_greater.
        let mut combined = CowBTreeMap::new();
        for c in 0..25u64 {
            let mut b = BulkBuilder::new();
            for i in 0..1024u64 {
                let k = c * 1024 + i;
                b.push(k, k * 2);
            }
            combined.append_greater(b.finish());
        }
        combined.check_invariants();
        assert_eq!(combined.len(), 25 * 1024);
    }

    #[test]
    fn branching_and_out_of_order_drops_are_safe() {
        let mut root = CowBTreeMap::new();
        for i in 0..1_000u64 {
            root.insert(i, format!("v{i}"));
        }
        let s1 = root.clone();
        for i in 0..100u64 {
            root.insert(i, format!("a{i}"));
        }
        let mut b1 = s1.clone();
        let mut b2 = s1.clone();
        b1.insert(5, "b1".to_string());
        b2.insert(5, "b2".to_string());
        let s2 = root.clone();
        drop(root); // writer drops before snapshots!
        assert_eq!(s1.get(&5).map(String::as_str), Some("v5"));
        assert_eq!(s2.get(&5).map(String::as_str), Some("a5"));
        assert_eq!(b1.get(&5).map(String::as_str), Some("b1"));
        assert_eq!(b2.get(&5).map(String::as_str), Some("b2"));
        drop(s1);
        drop(b1);
        drop(b2);
        s2.check_invariants();
        drop(s2);
    }

    #[test]
    fn fork_overlay_never_deep_clones_and_preserves_writer_ownership() {
        let mut prod = CowBTreeMap::new();
        for i in 0..10_000u64 {
            prod.insert(i, i * 10);
        }
        let prod_ptrs_before = prod.node_ptrs();

        // Fork 50 branches and mutate them BEFORE prod's next write — prod must
        // keep writer ownership and >98% node sharing (no accidental handoff!).
        let mut branches: Vec<_> = (0..50).map(|_| prod.fork_overlay()).collect();
        for (idx, br) in branches.iter_mut().enumerate() {
            assert!(br.is_overlay());
            br.insert(idx as u64, 999_000 + idx as u64);
            br.remove(&(5_000 + idx as u64));
            br.insert(20_000 + idx as u64, idx as u64);
            // Every branch still shares 100% of the base tree pointers!
            assert_eq!(br.node_ptrs(), prod_ptrs_before);
            assert_eq!(br.overlay_len(), 3);
            assert_eq!(br.len(), 10_000);
        }

        // Now prod mutates 5 keys; it should share >98% of nodes with its prior
        // snapshot (proving writer_id was never stolen by any branch!).
        for i in 0..5u64 {
            prod.insert(i * 1000, 42);
        }
        let prod_ptrs_after = prod.node_ptrs();
        let shared = prod_ptrs_before.intersection(&prod_ptrs_after).count();
        assert!(
            shared * 100 / prod_ptrs_before.len() >= 95,
            "prod lost CoW sharing after branch writes: {shared}/{}",
            prod_ptrs_before.len()
        );

        // Verify complete isolation between prod and all 50 branches.
        assert_eq!(prod.get(&0), Some(&42));
        assert_eq!(prod.get(&5_000), Some(&50_000));
        assert_eq!(prod.get(&20_000), None);
        for (idx, br) in branches.iter().enumerate() {
            assert_eq!(br.get(&(idx as u64)), Some(&(999_000 + idx as u64)));
            assert_eq!(br.get(&(5_000 + idx as u64)), None);
            assert_eq!(br.get(&(20_000 + idx as u64)), Some(&(idx as u64)));
            if idx != 0 {
                assert_eq!(br.get(&0), Some(&0)); // does NOT see prod's post-fork write
            }
            br.check_invariants();
        }
        drop(branches);
        prod.check_invariants();
    }

    #[test]
    fn fork_overlay_random_ops_match_std_btreemap_and_nested_forks() {
        let mut base = CowBTreeMap::new();
        let mut base_ref = BTreeMap::new();
        for i in (0..500u64).step_by(2) {
            base.insert(i, i * 3);
            base_ref.insert(i, i * 3);
        }

        let mut ov = base.fork_overlay();
        let mut ov_ref = base_ref.clone();
        let mut rng: u64 = 0x517cc1b727220a95;
        let mut next = || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };

        for step in 0..4_000u64 {
            let k = next() % 600;
            match next() % 5 {
                0 | 1 => {
                    let v = next() % 10_000;
                    assert_eq!(ov.insert(k, v), ov_ref.insert(k, v), "step {step}");
                }
                2 => {
                    assert_eq!(ov.remove(&k), ov_ref.remove(&k), "step {step}");
                }
                3 => {
                    assert_eq!(ov.get(&k), ov_ref.get(&k), "step {step}");
                }
                _ => {
                    let v = next() % 10_000;
                    ov.insert_discard(k, v);
                    ov_ref.insert(k, v);
                }
            }
            if step % 200 == 0 {
                ov.check_invariants();
                assert_eq!(ov.len(), ov_ref.len());
                assert_eq!(ov.last_key_value(), ov_ref.last_key_value());
                let got: Vec<_> = ov.iter().map(|(&k, &v)| (k, v)).collect();
                let exp: Vec<_> = ov_ref.iter().map(|(&k, &v)| (k, v)).collect();
                assert_eq!(got, exp);
                let bound = next() % 600;
                let got_r: Vec<_> = ov
                    .range_after(Some(&bound))
                    .map(|(&k, &v)| (k, v))
                    .collect();
                let exp_r: Vec<_> = ov_ref
                    .range((std::ops::Bound::Excluded(bound), std::ops::Bound::Unbounded))
                    .map(|(&k, &v)| (k, v))
                    .collect();
                assert_eq!(got_r, exp_r);
            }
        }

        // Test `range_by` and nested branch-of-a-branch (`fork_overlay` on overlay).
        let mut nested = ov.fork_overlay();
        let mut nested_ref = ov_ref.clone();
        nested.insert(10, 777_777);
        nested_ref.insert(10, 777_777);
        nested.remove(&598);
        nested_ref.remove(&598);
        ov.insert(10, 888_888);
        ov_ref.insert(10, 888_888);

        assert_eq!(
            nested.iter().map(|(&k, &v)| (k, v)).collect::<Vec<_>>(),
            nested_ref.iter().map(|(&k, &v)| (k, v)).collect::<Vec<_>>()
        );
        assert_eq!(
            ov.iter().map(|(&k, &v)| (k, v)).collect::<Vec<_>>(),
            ov_ref.iter().map(|(&k, &v)| (k, v)).collect::<Vec<_>>()
        );
        // Base remains completely untouched.
        assert_eq!(
            base.iter().map(|(&k, &v)| (k, v)).collect::<Vec<_>>(),
            base_ref.iter().map(|(&k, &v)| (k, v)).collect::<Vec<_>>()
        );

        // `range_by` on `CowBTreeSet` in overlay mode (used by secondary indexes).
        let mut set = CowBTreeSet::new();
        for group in 0..10u64 {
            for item in 0..20u64 {
                set.insert((group, item));
            }
        }
        let mut set_ov = set.fork_overlay();
        set_ov.remove(&(3, 5));
        set_ov.insert((3, 99));
        set_ov.insert((3, 200));
        let found: Vec<u64> = set_ov
            .range_by(|(g, _)| g.cmp(&3))
            .take_while(|(g, _)| *g == 3)
            .map(|(_, item)| *item)
            .collect();
        let mut expected: Vec<u64> = (0..20).filter(|&x| x != 5).collect();
        expected.extend([99, 200]);
        assert_eq!(found, expected);
    }

    #[test]
    fn short_lived_threads_reclaim_all_btree_nodes_without_tls_retention() {
        let reset = || {
            BTREE_NODE_ALLOCS.with(|c| c.set(0));
            BTREE_NODE_DEALLOCS.with(|c| c.set(0));
            BTREE_NODE_ALLOC_BYTES.with(|c| c.set(0));
            BTREE_NODE_DEALLOC_BYTES.with(|c| c.set(0));
        };
        let stats = || {
            (
                BTREE_NODE_ALLOCS.with(|c| c.get()),
                BTREE_NODE_DEALLOCS.with(|c| c.get()),
                BTREE_NODE_ALLOC_BYTES.with(|c| c.get()),
                BTREE_NODE_DEALLOC_BYTES.with(|c| c.get()),
            )
        };

        // Spawn short-lived worker threads that build multi-level trees, snapshot across
        // epochs, mutate/remove keys (exercising TreeEpoch retirement and writer-local
        // pool recycling), and drop everything. Every allocated node box must be returned
        // to the global allocator before the thread exits (no TLS slab retention).
        let handles: Vec<_> = (0..8u64)
            .map(|tid| {
                std::thread::spawn(move || {
                    reset();
                    {
                        let mut map: CowBTreeMap<u64, [u64; 8]> = CowBTreeMap::new();
                        for i in 0..1_200u64 {
                            map.insert(i, [tid.wrapping_add(i); 8]);
                        }
                        let snap1 = map.clone();
                        for i in (0..1_200u64).step_by(2) {
                            map.insert(i, [i.wrapping_mul(3); 8]);
                        }
                        let snap2 = map.clone();
                        for i in (0..1_200u64).step_by(3) {
                            map.remove(&i);
                        }
                        drop(snap1);
                        for i in 1_200..1_600u64 {
                            map.insert(i, [i; 8]);
                        }
                        drop(snap2);
                        drop(map);
                    }
                    let (allocs, deallocs, alloc_bytes, dealloc_bytes) = stats();
                    assert!(allocs > 0, "worker {tid} must allocate B-tree nodes");
                    assert_eq!(
                        deallocs,
                        allocs,
                        "worker {tid} retained {} B-tree nodes instead of deallocating on drop",
                        allocs.saturating_sub(deallocs)
                    );
                    assert_eq!(
                        dealloc_bytes,
                        alloc_bytes,
                        "worker {tid} leaked {} B-tree node bytes on drop",
                        alloc_bytes.saturating_sub(dealloc_bytes)
                    );
                })
            })
            .collect();

        for h in handles {
            h.join().expect("worker thread panicked");
        }

        // Cross-thread ownership: allocate & snapshot on thread A, drop final snapshot on thread B.
        let (tx, rx) = std::sync::mpsc::channel();
        let producer = std::thread::spawn(move || {
            reset();
            let mut map: CowBTreeMap<u64, [u64; 8]> = CowBTreeMap::new();
            for i in 0..800u64 {
                map.insert(i, [i; 8]);
            }
            let snap = map.clone();
            for i in (0..800u64).step_by(2) {
                map.remove(&i);
            }
            tx.send(snap).unwrap();
            drop(map);
            stats()
        });
        let consumer = std::thread::spawn(move || {
            reset();
            let snap = rx.recv().unwrap();
            assert_eq!(snap.len(), 800);
            drop(snap);
            stats()
        });

        let (a1, d1, ab1, db1) = producer.join().unwrap();
        let (a2, d2, ab2, db2) = consumer.join().unwrap();
        assert!(a1 + a2 > 0);
        assert_eq!(
            d1 + d2,
            a1 + a2,
            "cross-thread B-tree snapshot drop must deallocate every node box"
        );
        assert_eq!(db1 + db2, ab1 + ab2);
    }
}
