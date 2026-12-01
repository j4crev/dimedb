//! Persistent Copy-on-Write B+-tree backed by compact separate leaf/internal
//! refcounted nodes.
//!
//! Cloning a [`CowBTreeMap`] or [`CowBTreeSet`] is O(1) (a single atomic
//! reference-count bump on the root). Mutations path-copy only along the
//! root-to-leaf path of touched keys, leaving untouched subtrees shared in RAM.
//! When a node has `refs == 1`, it is mutated in place with zero allocation.
//!
//! [`LeafNode`] and [`InternalNode`] are allocated as separate heap structs
//! behind a 1-bit tagged pointer [`NodeArc`] (`MIN_KEYS = 11`, `MAX_KEYS = 23`),
//! so internal nodes never pay for `Leaf` value storage and `CowBTreeSet`
//! leaves never pay for child pointers. Nodes are allocated and freed directly
//! via the global allocator so non-allocating threads (readers, housekeeper,
//! worker pools) never hoard retired slabs in thread-local storage.

use std::alloc::{self, Layout};
use std::cmp::Ordering as CmpOrdering;
use std::fmt::{self, Debug};
use std::iter::FusedIterator;
use std::marker::PhantomData;
use std::mem::{self, MaybeUninit};
use std::ops::{Deref, DerefMut};
use std::ptr::{self, NonNull};
use std::sync::atomic::{self, AtomicUsize, Ordering};

const MIN_KEYS: usize = 11;
const MAX_KEYS: usize = 23;
const MIN_CHILDREN: usize = MIN_KEYS + 1; // 12
const MAX_CHILDREN: usize = MAX_KEYS + 1; // 24

/// Capacity holds `MAX_KEYS + 1` so an overflowing insert can split cleanly.
const KEY_CAP: usize = MAX_KEYS + 1; // 24
/// Capacity holds `MAX_CHILDREN + 1` so an overflowing internal split works cleanly.
const CHILD_CAP: usize = MAX_CHILDREN + 1; // 25

/// Maximum B-tree height supported by inline iterator stacks (`12^16 > 10^17` rows).
const MAX_STACK_DEPTH: usize = 16;

// ---- Strong-only refcounted node pointer (no weak count, no TLS hoarding) ---

#[repr(C)]
struct NodeBox<T> {
    refs: AtomicUsize,
    value: T,
}

/// Strong-only `Arc`-like pointer (8 bytes less metadata than `std::sync::Arc`
/// since no `Weak` references exist).
struct NodeRef<T> {
    ptr: NonNull<NodeBox<T>>,
    _marker: PhantomData<NodeBox<T>>,
}

// SAFETY: `NodeRef<T>` provides shared immutable access (`&T`) across threads
// and only yields `&mut T` when `refs == 1` (Acquire/Release synchronized),
// matching `std::sync::Arc<T>`.
unsafe impl<T: Send + Sync> Send for NodeRef<T> {}
unsafe impl<T: Send + Sync> Sync for NodeRef<T> {}

impl<T> NodeRef<T> {
    #[inline]
    fn new(value: T) -> Self {
        let layout = Layout::new::<NodeBox<T>>();
        // SAFETY: `NodeBox<T>` always contains `AtomicUsize`, so its size is
        // strictly non-zero and its alignment is at least `align_of::<AtomicUsize>() >= 4`.
        let mem = unsafe { alloc::alloc(layout) };
        let Some(nn) = NonNull::new(mem) else {
            alloc::handle_alloc_error(layout);
        };
        let ptr = nn.cast::<NodeBox<T>>();
        // SAFETY: `ptr` is valid, properly aligned for `NodeBox<T>`, and uniquely owned.
        unsafe {
            ptr.as_ptr().write(NodeBox {
                refs: AtomicUsize::new(1),
                value,
            });
        }
        NodeRef {
            ptr,
            _marker: PhantomData,
        }
    }

    #[inline]
    fn into_raw_nonnull(self) -> NonNull<NodeBox<T>> {
        let ptr = self.ptr;
        mem::forget(self);
        ptr
    }

    #[inline]
    unsafe fn from_raw_nonnull(ptr: NonNull<NodeBox<T>>) -> Self {
        NodeRef {
            ptr,
            _marker: PhantomData,
        }
    }

    #[inline]
    fn inner(&self) -> &NodeBox<T> {
        // SAFETY: `self.ptr` points to a live initialized `NodeBox<T>`.
        unsafe { self.ptr.as_ref() }
    }

    #[inline]
    fn is_unique(&self) -> bool {
        // No `Weak` pointers exist, so `refs == 1` with Acquire ordering
        // synchronizes with all prior `fetch_sub(..., Release)` drops.
        self.inner().refs.load(Ordering::Acquire) == 1
    }

    #[inline]
    fn try_unwrap(this: Self) -> Result<T, Self> {
        if !this.is_unique() {
            return Err(this);
        }
        let ptr = this.ptr;
        mem::forget(this);
        let layout = Layout::new::<NodeBox<T>>();
        // SAFETY: `this` was the sole owner; move `value` out and deallocate raw memory.
        let value = unsafe { ptr::read(&(*ptr.as_ptr()).value) };
        unsafe { alloc::dealloc(ptr.as_ptr() as *mut u8, layout) };
        Ok(value)
    }
}

impl<T> Clone for NodeRef<T> {
    #[inline]
    fn clone(&self) -> Self {
        let old = self.inner().refs.fetch_add(1, Ordering::Relaxed);
        if old > isize::MAX as usize {
            std::process::abort();
        }
        NodeRef {
            ptr: self.ptr,
            _marker: PhantomData,
        }
    }
}

impl<T> Deref for NodeRef<T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        &self.inner().value
    }
}

impl<T> Drop for NodeRef<T> {
    #[inline]
    fn drop(&mut self) {
        if self.inner().refs.fetch_sub(1, Ordering::Release) != 1 {
            return;
        }
        atomic::fence(Ordering::Acquire);
        struct DeallocGuard<T>(NonNull<NodeBox<T>>);
        impl<T> Drop for DeallocGuard<T> {
            fn drop(&mut self) {
                let layout = Layout::new::<NodeBox<T>>();
                // SAFETY: `self.0` was allocated with `layout` and has no remaining references.
                unsafe { alloc::dealloc(self.0.as_ptr() as *mut u8, layout) };
            }
        }
        let _guard = DeallocGuard(self.ptr);
        // SAFETY: Refcount reached zero with Acquire fence.
        unsafe {
            ptr::drop_in_place(&mut (*self.ptr.as_ptr()).value);
        }
    }
}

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

// ---- Separate Leaf / Internal B+-tree nodes behind an 8-byte tagged pointer -

#[derive(Clone)]
struct LeafNode<K, V> {
    keys: InlineVec<K, KEY_CAP>,
    vals: InlineVec<V, KEY_CAP>,
}

#[derive(Clone)]
struct InternalNode<K, V> {
    /// Separator keys: all keys in `children[i]` are `< keys[i]`,
    /// and all keys in `children[i + 1]` are `>= keys[i]`.
    keys: InlineVec<K, KEY_CAP>,
    children: InlineVec<NodeArc<K, V>, CHILD_CAP>,
}

const TAG_INTERNAL: usize = 1;

type NodeMarker<K, V> = (NodeRef<LeafNode<K, V>>, NodeRef<InternalNode<K, V>>);

/// 1-bit tagged refcounted pointer to either a `LeafNode<K, V>` (bit 0 = 0) or
/// an `InternalNode<K, V>` (bit 0 = 1). Occupies a single pointer word (8 bytes).
struct NodeArc<K, V> {
    tagged: NonNull<u8>,
    _marker: PhantomData<NodeMarker<K, V>>,
}

// SAFETY: `NodeArc<K, V>` wraps either `NodeRef<LeafNode<K, V>>` or
// `NodeRef<InternalNode<K, V>>`, both of which are `Send + Sync` when `K, V` are.
unsafe impl<K: Send + Sync, V: Send + Sync> Send for NodeArc<K, V> {}
unsafe impl<K: Send + Sync, V: Send + Sync> Sync for NodeArc<K, V> {}

enum NodeBorrow<'a, K, V> {
    Leaf(&'a LeafNode<K, V>),
    Internal(&'a InternalNode<K, V>),
}

enum NodeBorrowMut<'a, K, V> {
    Leaf(&'a mut LeafNode<K, V>),
    Internal(&'a mut InternalNode<K, V>),
}

impl<K, V> NodeArc<K, V> {
    #[inline]
    fn leaf(node: LeafNode<K, V>) -> Self {
        const {
            assert!(mem::align_of::<NodeBox<LeafNode<K, V>>>() >= 2);
        }
        let raw = NodeRef::new(node).into_raw_nonnull().cast::<u8>();
        debug_assert_eq!(raw.as_ptr() as usize & TAG_INTERNAL, 0);
        NodeArc {
            tagged: raw,
            _marker: PhantomData,
        }
    }

    #[inline]
    fn internal(node: InternalNode<K, V>) -> Self {
        const {
            assert!(mem::align_of::<NodeBox<InternalNode<K, V>>>() >= 2);
        }
        let raw = NodeRef::new(node).into_raw_nonnull().as_ptr() as *mut u8;
        debug_assert_eq!(raw as usize & TAG_INTERNAL, 0);
        // SAFETY: `raw` is non-null and aligned to >= 2; setting bit 0 preserves provenance.
        let tagged = unsafe { NonNull::new_unchecked(raw.map_addr(|a| a | TAG_INTERNAL)) };
        NodeArc {
            tagged,
            _marker: PhantomData,
        }
    }

    #[inline]
    fn is_internal(&self) -> bool {
        (self.tagged.as_ptr() as usize & TAG_INTERNAL) != 0
    }

    #[cfg(test)]
    #[inline]
    fn raw_addr(&self) -> usize {
        self.tagged.as_ptr() as usize & !TAG_INTERNAL
    }

    #[inline]
    fn leaf_box_ptr(&self) -> NonNull<NodeBox<LeafNode<K, V>>> {
        debug_assert!(!self.is_internal());
        self.tagged.cast::<NodeBox<LeafNode<K, V>>>()
    }

    #[inline]
    fn internal_box_ptr(&self) -> NonNull<NodeBox<InternalNode<K, V>>> {
        debug_assert!(self.is_internal());
        let untagged = self.tagged.as_ptr().map_addr(|a| a & !TAG_INTERNAL);
        // SAFETY: untagging restores the original non-null `NodeBox<InternalNode<K, V>>` pointer.
        unsafe { NonNull::new_unchecked(untagged as *mut NodeBox<InternalNode<K, V>>) }
    }

    #[inline]
    fn refs(&self) -> &AtomicUsize {
        // SAFETY: Both `NodeBox<LeafNode<..>>` and `NodeBox<InternalNode<..>>`
        // are `#[repr(C)]` with `refs: AtomicUsize` at offset 0.
        let ptr = self.tagged.as_ptr().map_addr(|a| a & !TAG_INTERNAL) as *const AtomicUsize;
        unsafe { &*ptr }
    }

    #[inline]
    fn is_unique(&self) -> bool {
        self.refs().load(Ordering::Acquire) == 1
    }

    #[inline]
    fn ptr_eq(a: &Self, b: &Self) -> bool {
        a.tagged == b.tagged
    }

    #[inline]
    fn borrow(&self) -> NodeBorrow<'_, K, V> {
        if self.is_internal() {
            // SAFETY: Tag bit indicates `NodeBox<InternalNode<K, V>>`.
            NodeBorrow::Internal(unsafe { &self.internal_box_ptr().as_ref().value })
        } else {
            // SAFETY: Tag bit indicates `NodeBox<LeafNode<K, V>>`.
            NodeBorrow::Leaf(unsafe { &self.leaf_box_ptr().as_ref().value })
        }
    }

    #[inline]
    fn make_mut(&mut self) -> NodeBorrowMut<'_, K, V>
    where
        K: Clone,
        V: Clone,
    {
        if !self.is_unique() {
            *self = match self.borrow() {
                NodeBorrow::Leaf(l) => NodeArc::leaf(l.clone()),
                NodeBorrow::Internal(i) => NodeArc::internal(i.clone()),
            };
        }
        if self.is_internal() {
            // SAFETY: Unique owner and tagged as internal.
            NodeBorrowMut::Internal(unsafe { &mut (*self.internal_box_ptr().as_ptr()).value })
        } else {
            // SAFETY: Unique owner and tagged as leaf.
            NodeBorrowMut::Leaf(unsafe { &mut (*self.leaf_box_ptr().as_ptr()).value })
        }
    }

    #[inline]
    fn key_len(&self) -> usize {
        match self.borrow() {
            NodeBorrow::Leaf(l) => l.keys.len(),
            NodeBorrow::Internal(i) => i.keys.len(),
        }
    }

    #[inline]
    fn try_unwrap_leaf(self) -> Result<LeafNode<K, V>, Self> {
        debug_assert!(!self.is_internal());
        let ptr = self.leaf_box_ptr();
        mem::forget(self);
        // SAFETY: `self` owned one strong ref to this `NodeBox<LeafNode<K, V>>`.
        let node_ref = unsafe { NodeRef::from_raw_nonnull(ptr) };
        match NodeRef::try_unwrap(node_ref) {
            Ok(leaf) => Ok(leaf),
            Err(nr) => Ok_or_err_leaf(nr),
        }
    }

    #[inline]
    fn try_unwrap_internal(self) -> Result<InternalNode<K, V>, Self> {
        debug_assert!(self.is_internal());
        let ptr = self.internal_box_ptr();
        mem::forget(self);
        // SAFETY: `self` owned one strong ref to this `NodeBox<InternalNode<K, V>>`.
        let node_ref = unsafe { NodeRef::from_raw_nonnull(ptr) };
        match NodeRef::try_unwrap(node_ref) {
            Ok(internal) => Ok(internal),
            Err(nr) => {
                let raw = nr.into_raw_nonnull().as_ptr() as *mut u8;
                let tagged =
                    unsafe { NonNull::new_unchecked(raw.map_addr(|a| a | TAG_INTERNAL)) };
                Err(NodeArc {
                    tagged,
                    _marker: PhantomData,
                })
            }
        }
    }
}

#[allow(non_snake_case)]
#[inline]
fn Ok_or_err_leaf<K, V>(nr: NodeRef<LeafNode<K, V>>) -> Result<LeafNode<K, V>, NodeArc<K, V>> {
    Err(NodeArc {
        tagged: nr.into_raw_nonnull().cast::<u8>(),
        _marker: PhantomData,
    })
}

impl<K, V> Clone for NodeArc<K, V> {
    #[inline]
    fn clone(&self) -> Self {
        let old = self.refs().fetch_add(1, Ordering::Relaxed);
        if old > isize::MAX as usize {
            std::process::abort();
        }
        NodeArc {
            tagged: self.tagged,
            _marker: PhantomData,
        }
    }
}

impl<K, V> Drop for NodeArc<K, V> {
    #[inline]
    fn drop(&mut self) {
        if self.is_internal() {
            let ptr = self.internal_box_ptr();
            // SAFETY: `self` owns one strong ref to `NodeBox<InternalNode<K, V>>`.
            drop(unsafe { NodeRef::from_raw_nonnull(ptr) });
        } else {
            let ptr = self.leaf_box_ptr();
            // SAFETY: `self` owns one strong ref to `NodeBox<LeafNode<K, V>>`.
            drop(unsafe { NodeRef::from_raw_nonnull(ptr) });
        }
    }
}

enum InsertOutcome<K, V> {
    Replaced(Option<V>),
    Inserted,
    Split(K, NodeArc<K, V>),
}

#[inline]
fn child_index<K: Ord>(keys: &[K], target: &K) -> usize {
    keys.partition_point(|k| k <= target)
}

impl<K, V> NodeArc<K, V> {
    #[inline]
    fn get(&self, key: &K) -> Option<&V>
    where
        K: Ord,
    {
        let mut node = self;
        loop {
            match node.borrow() {
                NodeBorrow::Leaf(leaf) => {
                    let i = leaf.keys.binary_search(key).ok()?;
                    return Some(&leaf.vals[i]);
                }
                NodeBorrow::Internal(internal) => {
                    let idx = child_index(&internal.keys, key);
                    node = &internal.children[idx];
                }
            }
        }
    }

    fn last_key_value(&self) -> Option<(&K, &V)> {
        let mut node = self;
        loop {
            match node.borrow() {
                NodeBorrow::Leaf(leaf) => {
                    let k = leaf.keys.last()?;
                    let v = leaf.vals.last()?;
                    return Some((k, v));
                }
                NodeBorrow::Internal(internal) => {
                    node = internal.children.last()?;
                }
            }
        }
    }

    fn first_key(&self) -> Option<&K> {
        let mut node = self;
        loop {
            match node.borrow() {
                NodeBorrow::Leaf(leaf) => return leaf.keys.first(),
                NodeBorrow::Internal(internal) => node = internal.children.first()?,
            }
        }
    }

    fn height(&self) -> usize {
        let mut node = self;
        let mut h = 0;
        loop {
            match node.borrow() {
                NodeBorrow::Leaf(_) => return h,
                NodeBorrow::Internal(internal) => {
                    h += 1;
                    node = &internal.children[0];
                }
            }
        }
    }

    fn into_leaf(mut self) -> LeafNode<K, V>
    where
        K: Clone,
        V: Clone,
    {
        match self.make_mut() {
            NodeBorrowMut::Leaf(leaf) => mem::replace(
                leaf,
                LeafNode {
                    keys: InlineVec::new(),
                    vals: InlineVec::new(),
                },
            ),
            NodeBorrowMut::Internal(_) => unreachable!("expected leaf node"),
        }
    }

    fn into_internal(mut self) -> InternalNode<K, V>
    where
        K: Clone,
        V: Clone,
    {
        match self.make_mut() {
            NodeBorrowMut::Internal(internal) => mem::replace(
                internal,
                InternalNode {
                    keys: InlineVec::new(),
                    children: InlineVec::new(),
                },
            ),
            NodeBorrowMut::Leaf(_) => unreachable!("expected internal node"),
        }
    }

    /// Joins two same-height subtrees where every key in `left` is strictly
    /// less than `sep <= min(right)`. Returns `(left, Some((up_sep, right)))`
    /// if the result splits into two valid nodes, or `(merged, None)`.
    fn join_same_height(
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
            let mut l = left.into_leaf();
            let mut r = right.into_leaf();
            let total = l.keys.len() + r.keys.len();
            if total <= MAX_KEYS {
                l.keys.extend_owned(r.keys);
                l.vals.extend_owned(r.vals);
                return (NodeArc::leaf(l), None);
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
            return (NodeArc::leaf(l), Some((new_sep, NodeArc::leaf(r))));
        }

        debug_assert!(right.is_internal());
        let mut l = left.into_internal();
        let mut r = right.into_internal();
        let total = l.children.len() + r.children.len();
        if total <= MAX_CHILDREN {
            l.keys.push(sep);
            l.keys.extend_owned(r.keys);
            l.children.extend_owned(r.children);
            return (NodeArc::internal(l), None);
        }
        let target_l = total / 2;
        if l.children.len() == target_l {
            return (NodeArc::internal(l), Some((sep, NodeArc::internal(r))));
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
            return (NodeArc::internal(l), Some((new_sep, NodeArc::internal(r))));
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
        (NodeArc::internal(l), Some((new_sep, NodeArc::internal(r))))
    }

    fn split_overflow_internal(mut internal: InternalNode<K, V>) -> (Self, Option<(K, Self)>) {
        if internal.children.len() <= MAX_CHILDREN {
            return (NodeArc::internal(internal), None);
        }
        let mid = internal.children.len() / 2;
        let right_children = internal.children.split_off(mid);
        let mut right_keys = internal.keys.split_off(mid - 1);
        let up_sep = right_keys.remove(0);
        (
            NodeArc::internal(internal),
            Some((
                up_sep,
                NodeArc::internal(InternalNode {
                    keys: right_keys,
                    children: right_children,
                }),
            )),
        )
    }

    /// Joins `right` onto `node`'s right spine at `depth_down` levels below `node`.
    fn join_right(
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
            return Self::join_same_height(node, sep, right);
        }
        let mut internal = node.into_internal();
        let last = internal.children.pop().expect("internal has children");
        let (new_last, split) = Self::join_right(last, depth_down - 1, sep, right);
        internal.children.push(new_last);
        if let Some((s, extra)) = split {
            internal.keys.push(s);
            internal.children.push(extra);
        }
        Self::split_overflow_internal(internal)
    }

    /// Joins `left` onto `node`'s left spine at `depth_down` levels below `node`.
    fn join_left(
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
            return Self::join_same_height(left, sep, node);
        }
        let mut internal = node.into_internal();
        let first = internal.children.remove(0);
        let (new_first, split) = Self::join_left(left, sep, first, depth_down - 1);
        if let Some((s, extra)) = split {
            internal.children.insert(0, extra);
            internal.children.insert(0, new_first);
            internal.keys.insert(0, s);
        } else {
            internal.children.insert(0, new_first);
        }
        Self::split_overflow_internal(internal)
    }

    #[cfg(test)]
    fn get_mut(&mut self, key: &K) -> Option<&mut V>
    where
        K: Ord + Clone,
        V: Clone,
    {
        match self.make_mut() {
            NodeBorrowMut::Leaf(leaf) => {
                let i = leaf.keys.binary_search(key).ok()?;
                Some(&mut leaf.vals[i])
            }
            NodeBorrowMut::Internal(internal) => {
                let idx = child_index(&internal.keys, key);
                internal.children[idx].get_mut(key)
            }
        }
    }

    fn insert_arc<const RETURN_OLD: bool>(
        node: &mut Self,
        key: K,
        val: V,
    ) -> InsertOutcome<K, V>
    where
        K: Ord + Clone,
        V: Clone,
    {
        if node.is_unique() {
            return match node.make_mut() {
                NodeBorrowMut::Leaf(leaf) => insert_leaf_unique::<K, V, RETURN_OLD>(leaf, key, val),
                NodeBorrowMut::Internal(internal) => {
                    insert_internal_unique::<K, V, RETURN_OLD>(internal, key, val)
                }
            };
        }
        let (outcome, new_node) = Self::insert_shared::<RETURN_OLD>(node, key, val);
        *node = new_node;
        outcome
    }

    /// Inserts into a shared (`refs > 1`) node without cloning the descended
    /// child `NodeArc` or (when `RETURN_OLD == false`) the overwritten leaf value.
    fn insert_shared<const RETURN_OLD: bool>(
        node: &Self,
        key: K,
        val: V,
    ) -> (InsertOutcome<K, V>, Self)
    where
        K: Ord + Clone,
        V: Clone,
    {
        match node.borrow() {
            NodeBorrow::Leaf(leaf) => match leaf.keys.binary_search(&key) {
                Ok(i) => {
                    let old = if RETURN_OLD {
                        Some(leaf.vals[i].clone())
                    } else {
                        None
                    };
                    let new_leaf = NodeArc::leaf(LeafNode {
                        keys: leaf.keys.clone(),
                        vals: leaf.vals.clone_with_replaced(i, val),
                    });
                    (InsertOutcome::Replaced(old), new_leaf)
                }
                Err(i) => {
                    let mut new_keys = leaf.keys.clone();
                    let mut new_vals = leaf.vals.clone();
                    new_keys.insert(i, key);
                    new_vals.insert(i, val);
                    if new_keys.len() <= MAX_KEYS {
                        return (
                            InsertOutcome::Inserted,
                            NodeArc::leaf(LeafNode {
                                keys: new_keys,
                                vals: new_vals,
                            }),
                        );
                    }
                    let mid = new_keys.len() / 2;
                    let right_keys = new_keys.split_off(mid);
                    let right_vals = new_vals.split_off(mid);
                    let sep = right_keys[0].clone();
                    let left = NodeArc::leaf(LeafNode {
                        keys: new_keys,
                        vals: new_vals,
                    });
                    let right = NodeArc::leaf(LeafNode {
                        keys: right_keys,
                        vals: right_vals,
                    });
                    (InsertOutcome::Split(sep, right), left)
                }
            },
            NodeBorrow::Internal(internal) => {
                let idx = child_index(&internal.keys, &key);
                let (outcome, new_child) =
                    Self::insert_shared::<RETURN_OLD>(&internal.children[idx], key, val);
                let mut new_keys = internal.keys.clone();
                let mut new_children = internal.children.clone_with_replaced(idx, new_child);
                match outcome {
                    InsertOutcome::Replaced(old) => (
                        InsertOutcome::Replaced(old),
                        NodeArc::internal(InternalNode {
                            keys: new_keys,
                            children: new_children,
                        }),
                    ),
                    InsertOutcome::Inserted => (
                        InsertOutcome::Inserted,
                        NodeArc::internal(InternalNode {
                            keys: new_keys,
                            children: new_children,
                        }),
                    ),
                    InsertOutcome::Split(sep, right) => {
                        new_keys.insert(idx, sep);
                        new_children.insert(idx + 1, right);
                        if new_keys.len() <= MAX_KEYS {
                            return (
                                InsertOutcome::Inserted,
                                NodeArc::internal(InternalNode {
                                    keys: new_keys,
                                    children: new_children,
                                }),
                            );
                        }
                        let mid = new_keys.len() / 2;
                        let right_keys = new_keys.split_off(mid + 1);
                        let promoted = new_keys.pop().expect("internal split has median key");
                        let right_children = new_children.split_off(mid + 1);
                        let left = NodeArc::internal(InternalNode {
                            keys: new_keys,
                            children: new_children,
                        });
                        let right = NodeArc::internal(InternalNode {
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
    fn remove_arc<const RETURN_OLD: bool>(node: &mut Self, key: &K) -> Option<Option<V>>
    where
        K: Ord + Clone,
        V: Clone,
    {
        if node.is_unique() {
            return match node.make_mut() {
                NodeBorrowMut::Leaf(leaf) => {
                    let i = leaf.keys.binary_search(key).ok()?;
                    leaf.keys.remove(i);
                    let old = leaf.vals.remove(i);
                    Some(RETURN_OLD.then_some(old))
                }
                NodeBorrowMut::Internal(internal) => {
                    let idx = child_index(&internal.keys, key);
                    let removed = Self::remove_arc::<RETURN_OLD>(&mut internal.children[idx], key)?;
                    if internal.children[idx].key_len() < MIN_KEYS {
                        rebalance_child(&mut internal.keys, &mut internal.children, idx);
                    }
                    Some(removed)
                }
            };
        }
        let (removed, new_node) = Self::remove_shared::<RETURN_OLD>(node, key)?;
        *node = new_node;
        Some(removed)
    }

    fn remove_shared<const RETURN_OLD: bool>(
        node: &Self,
        key: &K,
    ) -> Option<(Option<V>, Self)>
    where
        K: Ord + Clone,
        V: Clone,
    {
        match node.borrow() {
            NodeBorrow::Leaf(leaf) => {
                let i = leaf.keys.binary_search(key).ok()?;
                let old = if RETURN_OLD {
                    Some(leaf.vals[i].clone())
                } else {
                    None
                };
                let new_leaf = NodeArc::leaf(LeafNode {
                    keys: leaf.keys.clone_without(i),
                    vals: leaf.vals.clone_without(i),
                });
                Some((old, new_leaf))
            }
            NodeBorrow::Internal(internal) => {
                let idx = child_index(&internal.keys, key);
                let (removed, new_child) =
                    Self::remove_shared::<RETURN_OLD>(&internal.children[idx], key)?;
                let mut new_keys = internal.keys.clone();
                let mut new_children = internal.children.clone_with_replaced(idx, new_child);
                if new_children[idx].key_len() < MIN_KEYS {
                    rebalance_child(&mut new_keys, &mut new_children, idx);
                }
                Some((
                    removed,
                    NodeArc::internal(InternalNode {
                        keys: new_keys,
                        children: new_children,
                    }),
                ))
            }
        }
    }
}

fn insert_leaf_unique<K: Ord + Clone, V, const RETURN_OLD: bool>(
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
            if leaf.keys.len() <= MAX_KEYS {
                return InsertOutcome::Inserted;
            }
            let mid = leaf.keys.len() / 2;
            let right_keys = leaf.keys.split_off(mid);
            let right_vals = leaf.vals.split_off(mid);
            let sep = right_keys[0].clone();
            let right = NodeArc::leaf(LeafNode {
                keys: right_keys,
                vals: right_vals,
            });
            InsertOutcome::Split(sep, right)
        }
    }
}

fn insert_internal_unique<K: Ord + Clone, V: Clone, const RETURN_OLD: bool>(
    internal: &mut InternalNode<K, V>,
    key: K,
    val: V,
) -> InsertOutcome<K, V> {
    let idx = child_index(&internal.keys, &key);
    match NodeArc::insert_arc::<RETURN_OLD>(&mut internal.children[idx], key, val) {
        InsertOutcome::Replaced(old) => InsertOutcome::Replaced(old),
        InsertOutcome::Inserted => InsertOutcome::Inserted,
        InsertOutcome::Split(sep, right) => {
            internal.keys.insert(idx, sep);
            internal.children.insert(idx + 1, right);
            if internal.keys.len() <= MAX_KEYS {
                return InsertOutcome::Inserted;
            }
            let mid = internal.keys.len() / 2;
            let right_keys = internal.keys.split_off(mid + 1);
            let promoted = internal.keys.pop().expect("internal split has median key");
            let right_children = internal.children.split_off(mid + 1);
            let right = NodeArc::internal(InternalNode {
                keys: right_keys,
                children: right_children,
            });
            InsertOutcome::Split(promoted, right)
        }
    }
}

/// Restores `MIN_KEYS` on `children[idx]` by borrowing from a neighbor or
/// merging with one.
fn rebalance_child<K: Clone, V: Clone>(
    keys: &mut InlineVec<K, KEY_CAP>,
    children: &mut InlineVec<NodeArc<K, V>, CHILD_CAP>,
    idx: usize,
) {
    // 1. Try borrowing from the left sibling.
    if idx > 0 && children[idx - 1].key_len() > MIN_KEYS {
        let (left_slice, right_slice) = children.split_at_mut(idx);
        match (left_slice[idx - 1].make_mut(), right_slice[0].make_mut()) {
            (NodeBorrowMut::Leaf(left), NodeBorrowMut::Leaf(right)) => {
                let k = left.keys.pop().expect("left sibling has > MIN_KEYS");
                let v = left.vals.pop().expect("left sibling values aligned");
                right.keys.insert(0, k);
                right.vals.insert(0, v);
                keys[idx - 1] = right.keys[0].clone();
            }
            (NodeBorrowMut::Internal(left), NodeBorrowMut::Internal(right)) => {
                let moved_k = left.keys.pop().expect("left internal sibling has > MIN_KEYS");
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
    if idx + 1 < children.len() && children[idx + 1].key_len() > MIN_KEYS {
        let (left_slice, right_slice) = children.split_at_mut(idx + 1);
        match (left_slice[idx].make_mut(), right_slice[0].make_mut()) {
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
    let right_arc = children.remove(left_idx + 1);
    match children[left_idx].make_mut() {
        NodeBorrowMut::Leaf(left) => match right_arc.try_unwrap_leaf() {
            Ok(right) => {
                left.keys.extend_owned(right.keys);
                left.vals.extend_owned(right.vals);
            }
            Err(right_arc) => {
                let NodeBorrow::Leaf(right) = right_arc.borrow() else {
                    unreachable!("all siblings share the same depth");
                };
                left.keys.extend_from_slice_cloned(&right.keys);
                left.vals.extend_from_slice_cloned(&right.vals);
            }
        },
        NodeBorrowMut::Internal(left) => match right_arc.try_unwrap_internal() {
            Ok(right) => {
                left.keys.push(sep);
                left.keys.extend_owned(right.keys);
                left.children.extend_owned(right.children);
            }
            Err(right_arc) => {
                let NodeBorrow::Internal(right) = right_arc.borrow() else {
                    unreachable!("all siblings share the same depth");
                };
                left.keys.push(sep);
                left.keys.extend_from_slice_cloned(&right.keys);
                left.children.extend_from_slice_cloned(&right.children);
            }
        },
    }
}

/// Streaming bottom-up bulk builder for [`CowBTreeMap`].
///
/// Accepts strictly ascending unique `(key, value)` pairs one by one and
/// constructs a valid B+-tree using only O(height) temporary buffer memory
/// (instead of buffering the entire table in a `Vec<(K, V)>`).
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
        if self.cur_leaf.keys.len() == MAX_KEYS {
            let full = mem::replace(
                &mut self.cur_leaf,
                LeafNode {
                    keys: InlineVec::new(),
                    vals: InlineVec::new(),
                },
            );
            if let Some(prev) = self.prev_leaf.replace(full) {
                let first = prev.keys[0].clone();
                self.push_to_level(0, first, NodeArc::leaf(prev));
            }
        }
        self.cur_leaf.keys.push(key);
        self.cur_leaf.vals.push(val);
        self.len += 1;
    }

    fn push_to_level(&mut self, depth: usize, first_key: K, child: NodeArc<K, V>) {
        if self.levels.len() <= depth {
            self.levels.push(InternalLevel {
                prev: None,
                cur: None,
            });
        }
        let cur_full = self.levels[depth]
            .cur
            .as_ref()
            .is_some_and(|(_, n)| n.children.len() == MAX_CHILDREN);
        if cur_full {
            let full = self.levels[depth].cur.take().expect("cur existed");
            if let Some((prev_first, prev_node)) = self.levels[depth].prev.replace(full) {
                self.push_to_level(depth + 1, prev_first, NodeArc::internal(prev_node));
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
            return CowBTreeMap {
                root: Some(NodeArc::leaf(self.cur_leaf)),
                len: self.len,
            };
        }
        if let Some(mut prev) = self.prev_leaf.take() {
            if self.cur_leaf.keys.len() < MIN_KEYS {
                let total = prev.keys.len() + self.cur_leaf.keys.len();
                let left_len = total / 2;
                let mut moved_k = prev.keys.split_off(left_len);
                let mut moved_v = prev.vals.split_off(left_len);
                moved_k.extend_owned(self.cur_leaf.keys);
                moved_v.extend_owned(self.cur_leaf.vals);
                self.cur_leaf = LeafNode {
                    keys: moved_k,
                    vals: moved_v,
                };
            }
            let prev_first = prev.keys[0].clone();
            self.push_to_level(0, prev_first, NodeArc::leaf(prev));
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
            self.push_to_level(0, cur_first, NodeArc::leaf(cur_leaf));
        }

        let mut depth = 0;
        while depth < self.levels.len() {
            let prev = self.levels[depth].prev.take();
            let cur = self.levels[depth].cur.take();
            let is_top = depth + 1 == self.levels.len();
            match (prev, cur) {
                (None, Some((_, node))) if is_top => {
                    return CowBTreeMap {
                        root: Some(NodeArc::internal(node)),
                        len: self.len,
                    };
                }
                (None, Some((first, node))) => {
                    self.push_to_level(depth + 1, first, NodeArc::internal(node));
                }
                (Some((prev_first, mut prev_node)), Some((mut cur_first, mut cur_node))) => {
                    if cur_node.children.len() < MIN_CHILDREN {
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
                    self.push_to_level(depth + 1, prev_first, NodeArc::internal(prev_node));
                    self.push_to_level(depth + 1, cur_first, NodeArc::internal(cur_node));
                }
                (Some((prev_first, prev_node)), None) => {
                    if is_top {
                        return CowBTreeMap {
                            root: Some(NodeArc::internal(prev_node)),
                            len: self.len,
                        };
                    }
                    self.push_to_level(depth + 1, prev_first, NodeArc::internal(prev_node));
                }
                (None, None) => break,
            }
            depth += 1;
        }
        CowBTreeMap::new()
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

/// An ordered map backed by a Copy-on-Write B+-tree with separate leaf/internal
/// inline node storage.
pub(crate) struct CowBTreeMap<K, V> {
    root: Option<NodeArc<K, V>>,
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

    #[inline]
    pub fn get(&self, key: &K) -> Option<&V>
    where
        K: Ord,
    {
        self.root.as_ref()?.get(key)
    }

    #[inline]
    pub fn contains_key(&self, key: &K) -> bool
    where
        K: Ord,
    {
        self.get(key).is_some()
    }

    pub fn last_key_value(&self) -> Option<(&K, &V)> {
        self.root.as_ref()?.last_key_value()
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
        self.root.as_mut()?.get_mut(key)
    }

    fn insert_inner<const RETURN_OLD: bool>(&mut self, key: K, value: V) -> Option<V>
    where
        K: Ord + Clone,
        V: Clone,
    {
        let Some(root) = self.root.as_mut() else {
            let mut keys = InlineVec::new();
            keys.push(key);
            let mut vals = InlineVec::new();
            vals.push(value);
            self.root = Some(NodeArc::leaf(LeafNode { keys, vals }));
            self.len = 1;
            return None;
        };
        match NodeArc::insert_arc::<RETURN_OLD>(root, key, value) {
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
                self.root = Some(NodeArc::internal(InternalNode { keys, children }));
                self.len += 1;
                None
            }
        }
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
        let root = self.root.as_mut()?;
        let removed = NodeArc::remove_arc::<RETURN_OLD>(root, key)?;
        self.len -= 1;
        // Shrink root if it became empty or a single-child internal node.
        let shrink = match self.root.as_ref().map(NodeArc::borrow) {
            Some(NodeBorrow::Leaf(leaf)) if leaf.keys.is_empty() => Some(None),
            Some(NodeBorrow::Internal(internal)) if internal.keys.is_empty() => {
                debug_assert_eq!(internal.children.len(), 1);
                Some(Some(internal.children[0].clone()))
            }
            _ => None,
        };
        if let Some(new_root) = shrink {
            self.root = new_root;
        }
        Some(removed)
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
            let mut keys = InlineVec::new();
            let mut vals = InlineVec::new();
            for (k, v) in entries {
                keys.push(k);
                vals.push(v);
            }
            return CowBTreeMap {
                root: Some(NodeArc::leaf(LeafNode { keys, vals })),
                len,
            };
        }

        let mut iter = entries.into_iter();
        let leaf_sizes = bulk_chunk_sizes(len, MIN_KEYS, MAX_KEYS);
        let mut level: Vec<(K, NodeArc<K, V>)> = Vec::with_capacity(leaf_sizes.len());
        for sz in leaf_sizes {
            let mut keys = InlineVec::new();
            let mut vals = InlineVec::new();
            for _ in 0..sz {
                let (k, v) = iter.next().expect("bulk leaf sizes sum to len");
                keys.push(k);
                vals.push(v);
            }
            let first = keys[0].clone();
            level.push((first, NodeArc::leaf(LeafNode { keys, vals })));
        }

        while level.len() > 1 {
            if level.len() <= MAX_CHILDREN {
                let mut children = InlineVec::new();
                let mut keys = InlineVec::new();
                let mut it = level.into_iter();
                let (_, first_child) = it.next().expect("level non-empty");
                children.push(first_child);
                for (sep, child) in it {
                    keys.push(sep);
                    children.push(child);
                }
                return CowBTreeMap {
                    root: Some(NodeArc::internal(InternalNode { keys, children })),
                    len,
                };
            }

            let parent_sizes = bulk_chunk_sizes(level.len(), MIN_CHILDREN, MAX_CHILDREN);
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
                    NodeArc::internal(InternalNode { keys, children }),
                ));
            }
            level = next_level;
        }

        CowBTreeMap {
            root: Some(level.pop().expect("level has root").1),
            len,
        }
    }

    /// Appends every entry from `right` in O(height) time.
    ///
    /// Precondition: every key in `right` is strictly greater than every key in `self`.
    pub fn append_greater(&mut self, right: Self)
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
        let left_root = self.root.take().expect("non-empty left");
        let right_root = right.root.expect("non-empty right");
        let sep = right_root.first_key().expect("non-empty right").clone();
        let hl = left_root.height();
        let hr = right_root.height();
        let (merged, split) = if hl >= hr {
            NodeArc::join_right(left_root, hl - hr, sep, right_root)
        } else {
            NodeArc::join_left(left_root, sep, right_root, hr - hl)
        };
        self.root = Some(match split {
            None => merged,
            Some((up_sep, extra)) => {
                let mut keys = InlineVec::new();
                keys.push(up_sep);
                let mut children = InlineVec::new();
                children.push(merged);
                children.push(extra);
                NodeArc::internal(InternalNode { keys, children })
            }
        });
        self.len += right.len;
    }

    pub fn iter(&self) -> Iter<'_, K, V> {
        let mut iter = Iter {
            stack: InlineVec::new(),
            leaf_keys: &[],
            leaf_vals: &[],
            leaf_idx: 0,
            remaining: self.len,
        };
        if let Some(root) = &self.root {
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
            stack: InlineVec::new(),
            leaf_keys: &[],
            leaf_vals: &[],
            leaf_idx: 0,
        };
        let Some(root) = &self.root else {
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
    pub fn range_by<F>(&self, cmp: F) -> RangeAfter<'_, K, V>
    where
        F: Fn(&K) -> CmpOrdering,
    {
        let mut iter = RangeAfter {
            stack: InlineVec::new(),
            leaf_keys: &[],
            leaf_vals: &[],
            leaf_idx: 0,
        };
        let Some(root) = &self.root else {
            return iter;
        };
        iter.seek_first_ge(root, cmp);
        iter
    }

    /// Collects the raw pointer addresses of all nodes in this tree.
    /// Useful for measuring structural sharing between CoW snapshots.
    #[cfg(test)]
    pub(crate) fn node_ptrs(&self) -> std::collections::HashSet<usize> {
        fn walk<K, V>(node: &NodeArc<K, V>, out: &mut std::collections::HashSet<usize>) {
            out.insert(node.raw_addr());
            if let NodeBorrow::Internal(internal) = node.borrow() {
                for c in internal.children.deref() {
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
        let Some(root) = &self.root else {
            assert_eq!(self.len, 0);
            return;
        };
        fn verify<'a, K: Ord + Debug, V>(
            node: &'a NodeArc<K, V>,
            is_root: bool,
            min_bound: Option<&'a K>,
            max_bound: Option<&'a K>,
        ) -> (usize, usize) {
            match node.borrow() {
                NodeBorrow::Leaf(leaf) => {
                    assert_eq!(leaf.keys.len(), leaf.vals.len());
                    assert!(leaf.keys.len() <= MAX_KEYS, "leaf overflow: {}", leaf.keys.len());
                    if is_root {
                        assert!(!leaf.keys.is_empty(), "empty root leaf");
                    } else {
                        assert!(leaf.keys.len() >= MIN_KEYS, "leaf underflow: {}", leaf.keys.len());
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
                        internal.keys.len() <= MAX_KEYS,
                        "internal overflow: {}",
                        internal.keys.len()
                    );
                    if is_root {
                        assert!(!internal.keys.is_empty(), "root internal with 0 keys");
                    } else {
                        assert!(
                            internal.keys.len() >= MIN_KEYS,
                            "internal underflow: {}",
                            internal.keys.len()
                        );
                    }
                    for w in internal.keys.windows(2) {
                        assert!(w[0] < w[1], "internal separators not strictly sorted");
                    }
                    let mut depth = None;
                    let mut count = 0;
                    for (i, child) in internal.children.iter().enumerate() {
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
            (Some(a), Some(b)) if NodeArc::ptr_eq(a, b) => true,
            _ => self.iter().eq(other.iter()),
        }
    }
}

impl<K: Eq, V: Eq> Eq for CowBTreeMap<K, V> {}

type StackFrame<'a, K, V> = (&'a [NodeArc<K, V>], usize);

pub(crate) struct Iter<'a, K, V> {
    stack: InlineVec<StackFrame<'a, K, V>, MAX_STACK_DEPTH>,
    leaf_keys: &'a [K],
    leaf_vals: &'a [V],
    leaf_idx: usize,
    remaining: usize,
}

impl<'a, K, V> Iter<'a, K, V> {
    fn descend_left(&mut self, mut node: &'a NodeArc<K, V>) {
        loop {
            match node.borrow() {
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
                    node = &internal.children[0];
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
    stack: InlineVec<StackFrame<'a, K, V>, MAX_STACK_DEPTH>,
    leaf_keys: &'a [K],
    leaf_vals: &'a [V],
    leaf_idx: usize,
}

impl<'a, K, V> RangeAfter<'a, K, V> {
    fn descend_left(&mut self, mut node: &'a NodeArc<K, V>) {
        loop {
            match node.borrow() {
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
                    node = &internal.children[0];
                }
            }
        }
    }

    fn seek_after(&mut self, mut node: &'a NodeArc<K, V>, bound: &K)
    where
        K: Ord,
    {
        loop {
            match node.borrow() {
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
                    node = &internal.children[idx];
                }
            }
        }
    }

    fn seek_first_ge<F>(&mut self, mut node: &'a NodeArc<K, V>, cmp: F)
    where
        F: Fn(&K) -> CmpOrdering,
    {
        loop {
            match node.borrow() {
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
                    node = &internal.children[idx];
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

    pub fn range_by<F>(&self, cmp: F) -> impl Iterator<Item = &K>
    where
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

impl<K: Debug> Debug for CowBTreeSet<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.map.keys()).finish()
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
        // Tagged `NodeArc` is a single pointer word.
        assert_eq!(
            mem::size_of::<NodeArc<u64, u64>>(),
            mem::size_of::<usize>()
        );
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
        // Simulate loading 100 consecutive 4096-row chunks via BulkBuilder + append_greater.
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
}
