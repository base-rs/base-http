// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use std::{fmt, ops::Deref, sync::Arc};

/// Bytes shared without copying: an immutable handle, cheap to clone, which
/// many frames and bodies can hold at once, as a frozen string is shared.
///
/// A `Shared` is built without copying its bytes, from a `Vec<u8>`, which it
/// keeps behind an `Arc`, a static slice, an `Arc<[u8]>`, or any owner of
/// bytes behind an `Arc` with [`from_owner`](Self::from_owner). A cached or
/// static response body holds its bytes as `Shared`, so that each response
/// gives them to its writer's frame without a copy.
///
/// ```rust
/// use base_http::body::Shared;
///
/// let shared = Shared::from(b"hello".to_vec());
/// let clone = shared.clone();
/// assert_eq!(&clone[..], b"hello");
/// assert_eq!(Shared::from_static(b"hello"), shared);
/// ```
#[derive(Clone)]
pub struct Shared {
    owner: Owner,
    address: Address,
    length: usize,
}

/// Whoever owns a `Shared`'s bytes. Moving the owner's handle does not move
/// the bytes, which are on the heap, inside an `Arc`'s allocation, or static,
/// and every owner is `Send` and `Sync`.
#[derive(Clone)]
enum Owner {
    Static,
    Vec(Arc<Vec<u8>>),
    // Held only to keep the bytes alive, which are read through the address.
    Slice(#[allow(dead_code)] Arc<[u8]>),
    Any(#[allow(dead_code)] Arc<dyn AsRef<[u8]> + Send + Sync>),
}

/// The address of bytes an owner beside it keeps alive.
#[derive(Clone, Copy)]
pub(super) struct Address(pub(super) *const u8);

// SAFETY: an `Address` only refers to bytes that an owner beside it keeps
// alive and unchanged, and every such owner is `Send` and `Sync`, so the
// address may be sent and shared as the owner may. A value holding an owner
// that is not `Send` or `Sync` is not, since it holds the owner too.
#[allow(unsafe_code)]
unsafe impl Send for Address {}
// SAFETY: as for `Send`.
#[allow(unsafe_code)]
unsafe impl Sync for Address {}

impl Address {
    pub(super) const DANGLING: Self = Self(std::ptr::NonNull::<u8>::dangling().as_ptr());
}

// The owners, and so `Shared`, must be `Send` and `Sync`, which the compiler
// checks here.
pub(super) struct ThreadSafe<T: Send + Sync + ?Sized>(pub(super) std::marker::PhantomData<T>);
const _: ThreadSafe<Owner> = ThreadSafe(std::marker::PhantomData);
const _: ThreadSafe<Shared> = ThreadSafe(std::marker::PhantomData);

impl Shared {
    /// Bytes that live for the program, as a static response's.
    pub const fn from_static(bytes: &'static [u8]) -> Self {
        Self {
            owner: Owner::Static,
            address: Address(bytes.as_ptr()),
            length: bytes.len(),
        }
    }

    /// Bytes an owner keeps, such as `Bytes`, a `String` or a pooled buffer,
    /// which every clone shares.
    pub fn from_owner<T: AsRef<[u8]> + Send + Sync + 'static>(owner: Arc<T>) -> Self {
        let bytes = (*owner).as_ref();
        let (address, length) = (bytes.as_ptr(), bytes.len());
        Self::new(Owner::Any(owner), address, length)
    }

    // The owner holds the bytes at `address`, which its handle's moves do not
    // move.
    fn new(owner: Owner, address: *const u8, length: usize) -> Self {
        Self {
            owner,
            address: Address(address),
            length,
        }
    }

    /// The bytes.
    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: the owner keeps these bytes alive and unchanged while it is
        // held, and moving its handle does not move them: a vector's bytes
        // are on the heap, an `Arc`'s are inside its allocation, and a static
        // slice's are static. An owner's
        // `as_ref` may return other bytes later, but the bytes it returned
        // stay valid while it lives, since they were reached through a shared
        // reference to a `Sync` value that nothing can mutate meanwhile.
        #[allow(unsafe_code)]
        unsafe {
            std::slice::from_raw_parts(self.address.0, self.length)
        }
    }

    /// Drop `n` bytes from the front, keeping the owner.
    #[inline]
    pub(crate) fn advance(&mut self, n: usize) {
        assert!(n <= self.length);
        // SAFETY: within the bytes the address refers to, as just checked.
        #[allow(unsafe_code)]
        let address = unsafe { self.address.0.add(n) };
        self.address = Address(address);
        self.length -= n;
    }

    /// Keep only the first `n` bytes, keeping the owner.
    #[inline]
    pub(crate) fn truncate(&mut self, n: usize) {
        self.length = self.length.min(n);
    }

    /// Copy the bytes into an owned buffer, or take the vector when nothing
    /// else shares it and these are all its bytes.
    pub fn into_vec(self) -> Vec<u8> {
        if let Owner::Vec(vector) = &self.owner
            && self.address.0 == vector.as_ptr()
            && self.length == vector.len()
        {
            let Owner::Vec(vector) = self.owner else {
                unreachable!()
            };
            return Arc::try_unwrap(vector).unwrap_or_else(|vector| vector.as_ref().clone());
        }
        self.as_slice().to_vec()
    }
}

impl Deref for Shared {
    type Target = [u8];
    #[inline]
    fn deref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl AsRef<[u8]> for Shared {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl From<Vec<u8>> for Shared {
    /// Keep the vector behind an `Arc`, without copying its bytes.
    fn from(bytes: Vec<u8>) -> Self {
        Self::from(Arc::new(bytes))
    }
}

impl From<&'static [u8]> for Shared {
    fn from(bytes: &'static [u8]) -> Self {
        Self::from_static(bytes)
    }
}

impl<const N: usize> From<&'static [u8; N]> for Shared {
    fn from(bytes: &'static [u8; N]) -> Self {
        Self::from_static(bytes)
    }
}

impl From<&'static str> for Shared {
    fn from(text: &'static str) -> Self {
        Self::from_static(text.as_bytes())
    }
}

impl From<String> for Shared {
    fn from(text: String) -> Self {
        Self::from(text.into_bytes())
    }
}

impl From<Arc<[u8]>> for Shared {
    fn from(bytes: Arc<[u8]>) -> Self {
        let (address, length) = (bytes.as_ptr(), bytes.len());
        Self::new(Owner::Slice(bytes), address, length)
    }
}

impl From<Arc<Vec<u8>>> for Shared {
    fn from(bytes: Arc<Vec<u8>>) -> Self {
        let (address, length) = (bytes.as_ptr(), bytes.len());
        Self::new(Owner::Vec(bytes), address, length)
    }
}

impl Default for Shared {
    fn default() -> Self {
        Self::from_static(&[])
    }
}

impl PartialEq for Shared {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl Eq for Shared {}

impl PartialEq<[u8]> for Shared {
    fn eq(&self, other: &[u8]) -> bool {
        self.as_slice() == other
    }
}

impl PartialEq<&[u8]> for Shared {
    fn eq(&self, other: &&[u8]) -> bool {
        self.as_slice() == *other
    }
}

impl<const N: usize> PartialEq<&[u8; N]> for Shared {
    fn eq(&self, other: &&[u8; N]) -> bool {
        self.as_slice() == &other[..]
    }
}

impl PartialEq<Vec<u8>> for Shared {
    fn eq(&self, other: &Vec<u8>) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl fmt::Debug for Shared {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("Shared")
            .field(&self.as_slice())
            .finish()
    }
}
