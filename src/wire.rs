//! A tiny little-endian encoder and decoder. Decoding never panics and never
//! allocates from a length it read.
//!
//! A program's state, commands, changes and replies implement [`Encode`] and
//! [`Decode`], usually by deriving them:
//!
//! ```
//! use dimedb::{Decode, Encode};
//!
//! #[derive(Debug, PartialEq, Encode, Decode)]
//! enum Change {
//!     #[dimedb(tag = 1)]
//!     Deposit { account: u64, amount: u64 },
//!     #[dimedb(tag = 2)]
//!     Close(u64),
//! }
//!
//! let change = Change::Deposit { account: 7, amount: 30 };
//! let mut bytes = Vec::new();
//! change.encode(&mut bytes);
//! // The tag, then the fields in the order declared.
//! assert_eq!(bytes.len(), 1 + 8 + 8);
//! let read = Change::decode(&mut dimedb::wire::Reader::new(&bytes));
//! assert_eq!(read, Some(change));
//! ```
//!
//! A struct is its fields, in the order declared. An enum is its variant's tag,
//! one byte, then that variant's fields. Every variant must name its tag:
//!
//! ```compile_fail
//! #[derive(dimedb::Encode)]
//! enum Change {
//!     Close(u64),
//! }
//! ```
//!
//! and no two the same one:
//!
//! ```compile_fail
//! #[derive(dimedb::Encode)]
//! enum Change {
//!     #[dimedb(tag = 1)]
//!     Open(u64),
//!     #[dimedb(tag = 1)]
//!     Close(u64),
//! }
//! ```
//!
//! Reordering, adding, removing or retyping fields, or changing a tag, changes
//! the format. If the type is stored, raise [`crate::Program::VERSION`] when
//! that happens. A type can also implement the traits by hand, as the example
//! application's `State` does.

use std::collections::{BTreeMap, BTreeSet};

pub fn put_u8(out: &mut Vec<u8>, v: u8) {
    out.push(v);
}

pub fn put_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}

pub fn put_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}

pub fn put_u128(out: &mut Vec<u8>, v: u128) {
    out.extend_from_slice(&v.to_le_bytes());
}

/// Reads values off the front of a byte slice. `None` means the input ran out.
#[derive(Clone, Copy)]
pub struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        Reader(bytes)
    }

    fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (head, tail) = self.0.split_first_chunk::<N>()?;
        self.0 = tail;
        Some(*head)
    }

    pub fn u8(&mut self) -> Option<u8> {
        self.array().map(u8::from_le_bytes)
    }

    pub fn u32(&mut self) -> Option<u32> {
        self.array().map(u32::from_le_bytes)
    }

    pub fn u64(&mut self) -> Option<u64> {
        self.array().map(u64::from_le_bytes)
    }

    pub fn u128(&mut self) -> Option<u128> {
        self.array().map(u128::from_le_bytes)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Bytes left to read.
    pub fn remaining(&self) -> usize {
        self.0.len()
    }

    /// The next `n` bytes, if there are that many.
    pub fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let (head, tail) = self.0.split_at_checked(n)?;
        self.0 = tail;
        Some(head)
    }
}

/// FNV-1a, 64 bits, usable in `const` contexts to fingerprint wire layouts.
pub const fn layout_hash_bytes(mut h: u64, bytes: &[u8]) -> u64 {
    const PRIME: u64 = 0x00000100000001b3;
    let mut i = 0;
    while i < bytes.len() {
        h ^= bytes[i] as u64;
        h = h.wrapping_mul(PRIME);
        i += 1;
    }
    h
}

/// Starts a 64-bit FNV-1a layout fingerprint from a tag string.
pub const fn layout_hash_init(tag: &str) -> u64 {
    layout_hash_bytes(0xcbf29ce484222325, tag.as_bytes())
}

/// Mixes a 64-bit value into a layout fingerprint.
pub const fn layout_hash_u64(h: u64, v: u64) -> u64 {
    layout_hash_bytes(h, &v.to_le_bytes())
}

/// A value as dimeDB stores it. Usually derived: see the [module](self).
pub trait Encode {
    /// A deterministic fingerprint of this type's wire layout. `0` means
    /// unspecified (for hand-written implementations). Derived implementations
    /// compute it from the fields, types, and variant tags so format changes
    /// are caught automatically.
    const LAYOUT_HASH: u64 = 0;

    fn encode(&self, out: &mut Vec<u8>);
}

/// A value read back. `None` if the bytes do not hold one.
///
/// Must not panic, or allocate from a count it has not seen the bytes for: the
/// bytes may be damaged.
pub trait Decode: Sized {
    fn decode(input: &mut Reader<'_>) -> Option<Self>;
}

macro_rules! numbers {
    ($($t:ty),*) => {$(
        impl Encode for $t {
            const LAYOUT_HASH: u64 = layout_hash_init(stringify!($t));

            fn encode(&self, out: &mut Vec<u8>) {
                out.extend_from_slice(&self.to_le_bytes());
            }
        }

        impl Decode for $t {
            fn decode(input: &mut Reader<'_>) -> Option<Self> {
                input.array().map(<$t>::from_le_bytes)
            }
        }
    )*};
}

numbers!(u8, u16, u32, u64, u128, i8, i16, i32, i64, i128);

impl Encode for bool {
    const LAYOUT_HASH: u64 = layout_hash_init("bool");

    fn encode(&self, out: &mut Vec<u8>) {
        out.push(u8::from(*self));
    }
}

impl Decode for bool {
    fn decode(input: &mut Reader<'_>) -> Option<Self> {
        match input.u8()? {
            0 => Some(false),
            1 => Some(true),
            _ => None,
        }
    }
}

impl<T: Encode> Encode for Option<T> {
    const LAYOUT_HASH: u64 = layout_hash_u64(layout_hash_init("Option"), T::LAYOUT_HASH);

    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            None => out.push(0),
            Some(value) => {
                out.push(1);
                value.encode(out);
            }
        }
    }
}

impl<T: Decode> Decode for Option<T> {
    fn decode(input: &mut Reader<'_>) -> Option<Self> {
        match input.u8()? {
            0 => Some(None),
            1 => Some(Some(T::decode(input)?)),
            _ => None,
        }
    }
}

impl<T: Encode + ?Sized> Encode for &T {
    const LAYOUT_HASH: u64 = T::LAYOUT_HASH;

    fn encode(&self, out: &mut Vec<u8>) {
        (**self).encode(out);
    }
}

impl<T: Encode + ?Sized> Encode for Box<T> {
    const LAYOUT_HASH: u64 = T::LAYOUT_HASH;

    fn encode(&self, out: &mut Vec<u8>) {
        (**self).encode(out);
    }
}

impl<T: Decode> Decode for Box<T> {
    fn decode(input: &mut Reader<'_>) -> Option<Self> {
        T::decode(input).map(Box::new)
    }
}

const MAX_ZST_VEC_LEN: usize = 1 << 20;

/// How many items a byte-backed collection holds, if the bytes left could hold
/// that many.
pub(crate) fn count(input: &mut Reader<'_>) -> Option<usize> {
    let count = usize::try_from(input.u64()?).ok()?;
    (count <= input.remaining()).then_some(count)
}

/// Element count for `Vec<T>`, supporting zero-sized `T` (such as `()`) up to a
/// safe bound while still bounding non-ZST counts by `input.remaining()`.
pub(crate) fn count_items<T>(input: &mut Reader<'_>) -> Option<usize> {
    let count = usize::try_from(input.u64()?).ok()?;
    if std::mem::size_of::<T>() == 0 {
        (count <= MAX_ZST_VEC_LEN).then_some(count)
    } else {
        (count <= input.remaining()).then_some(count)
    }
}

/// Entry count for unique-keyed collections (`BTreeSet<K>`, `BTreeMap<K, V>`,
/// `Table<K, V>`): a zero-sized key type `K` has at most 1 distinct key!
pub(crate) fn count_unique<K, V>(input: &mut Reader<'_>) -> Option<usize> {
    let count = usize::try_from(input.u64()?).ok()?;
    if std::mem::size_of::<K>() == 0 && std::mem::size_of::<V>() == 0 {
        (count <= 1).then_some(count)
    } else {
        (count <= input.remaining()).then_some(count)
    }
}

impl Encode for str {
    const LAYOUT_HASH: u64 = layout_hash_init("String");

    fn encode(&self, out: &mut Vec<u8>) {
        (self.len() as u64).encode(out);
        out.extend_from_slice(self.as_bytes());
    }
}

impl Encode for String {
    const LAYOUT_HASH: u64 = layout_hash_init("String");

    fn encode(&self, out: &mut Vec<u8>) {
        self.as_str().encode(out);
    }
}

impl Decode for String {
    fn decode(input: &mut Reader<'_>) -> Option<Self> {
        let len = count(input)?;
        let bytes = input.take(len)?;
        String::from_utf8(bytes.to_vec()).ok()
    }
}

/// A count, then the items: each must encode to at least one byte.
impl<T: Encode> Encode for [T] {
    const LAYOUT_HASH: u64 = layout_hash_u64(layout_hash_init("Vec"), T::LAYOUT_HASH);

    fn encode(&self, out: &mut Vec<u8>) {
        (self.len() as u64).encode(out);
        for item in self {
            item.encode(out);
        }
    }
}

impl<T: Encode> Encode for Vec<T> {
    const LAYOUT_HASH: u64 = layout_hash_u64(layout_hash_init("Vec"), T::LAYOUT_HASH);

    fn encode(&self, out: &mut Vec<u8>) {
        self.as_slice().encode(out);
    }
}

impl<T: Decode> Decode for Vec<T> {
    fn decode(input: &mut Reader<'_>) -> Option<Self> {
        let count = count_items::<T>(input)?;
        let mut items = Vec::new();
        for _ in 0..count {
            items.push(T::decode(input)?);
        }
        Some(items)
    }
}

/// A count, then the keys and values in order. Decoding refuses a key that
/// comes twice: encoding never writes one.
impl<K: Encode, V: Encode> Encode for BTreeMap<K, V> {
    const LAYOUT_HASH: u64 = layout_hash_u64(
        layout_hash_u64(layout_hash_init("BTreeMap"), K::LAYOUT_HASH),
        V::LAYOUT_HASH,
    );

    fn encode(&self, out: &mut Vec<u8>) {
        (self.len() as u64).encode(out);
        for (key, value) in self {
            key.encode(out);
            value.encode(out);
        }
    }
}

impl<K: Decode + Ord, V: Decode> Decode for BTreeMap<K, V> {
    fn decode(input: &mut Reader<'_>) -> Option<Self> {
        let mut map = BTreeMap::new();
        for _ in 0..count_unique::<K, V>(input)? {
            let key = K::decode(input)?;
            if map.insert(key, V::decode(input)?).is_some() {
                return None;
            }
        }
        Some(map)
    }
}

impl<T: Encode> Encode for BTreeSet<T> {
    const LAYOUT_HASH: u64 = layout_hash_u64(layout_hash_init("BTreeSet"), T::LAYOUT_HASH);

    fn encode(&self, out: &mut Vec<u8>) {
        (self.len() as u64).encode(out);
        for item in self {
            item.encode(out);
        }
    }
}

impl<T: Decode + Ord> Decode for BTreeSet<T> {
    fn decode(input: &mut Reader<'_>) -> Option<Self> {
        let mut set = BTreeSet::new();
        for _ in 0..count_unique::<T, ()>(input)? {
            if !set.insert(T::decode(input)?) {
                return None;
            }
        }
        Some(set)
    }
}

macro_rules! tuples {
    ($(($($t:ident $i:tt),*)),*) => {$(
        impl<$($t: Encode),*> Encode for ($($t,)*) {
            const LAYOUT_HASH: u64 = {
                let mut h = layout_hash_init("tuple");
                $(h = layout_hash_u64(h, $t::LAYOUT_HASH);)*
                h
            };

            fn encode(&self, out: &mut Vec<u8>) {
                $(self.$i.encode(out);)*
            }
        }

        impl<$($t: Decode),*> Decode for ($($t,)*) {
            fn decode(input: &mut Reader<'_>) -> Option<Self> {
                Some(($($t::decode(input)?,)*))
            }
        }
    )*};
}

tuples!((A 0, B 1), (A 0, B 1, C 2), (A 0, B 1, C 2, D 3));

/// Nothing: the key of a table with one row.
impl Encode for () {
    const LAYOUT_HASH: u64 = layout_hash_init("()");

    fn encode(&self, _out: &mut Vec<u8>) {}
}

impl Decode for () {
    fn decode(_input: &mut Reader<'_>) -> Option<Self> {
        Some(())
    }
}

/// FNV-1a, 128 bits. Used to tell whether a retried request ID carries the same
/// command. It is stable across builds; it is not resistant to a client who
/// deliberately crafts a collision.
pub fn hash128(bytes: &[u8]) -> u128 {
    const PRIME: u128 = 0x0000000001000000000000000000013b;
    bytes
        .iter()
        .fold(0x6c62272e07bb014262b821756295c58d, |h, &b| {
            (h ^ u128::from(b)).wrapping_mul(PRIME)
        })
}
