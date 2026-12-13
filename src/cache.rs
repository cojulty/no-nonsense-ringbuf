//! Cache-line padding for the producer and consumer cursors.

use core::ops::Deref;
use core::sync::atomic::AtomicUsize;

/// Aligns a value to a 64-byte boundary.
///
/// The two cursors of the ring buffer are written by different threads. Without
/// padding they share a cache line, and every `push`/`pop` pair turns into
/// cache-line ping-pong between cores. `x86_64` prefetches cache lines in
/// 128-byte pairs, so each cursor gets two lines of padding by construction.
#[repr(align(128))]
pub(crate) struct CachePadded<T>(pub(crate) T);

impl CachePadded<AtomicUsize> {
    pub(crate) const fn new(value: usize) -> Self {
        Self(AtomicUsize::new(value))
    }
}

impl<T> Deref for CachePadded<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}
