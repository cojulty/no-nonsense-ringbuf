//! The ring buffer itself. See the crate docs for the memory-ordering contract.

use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::cell::UnsafeCell;
use core::mem::MaybeUninit;
use core::sync::atomic::{AtomicUsize, Ordering};

use crate::cache::CachePadded;

/// The un-split buffer. Construct it, then call [`RingBuffer::split`].
pub struct RingBuffer<T> {
    pub(crate) shared: Arc<Shared<T>>,
}

pub(crate) struct Shared<T> {
    pub(crate) slots: Box<[UnsafeCell<MaybeUninit<T>>]>,
    pub(crate) mask: usize,
    /// Written by the producer only.
    pub(crate) head: CachePadded<AtomicUsize>,
    /// Written by the consumer only.
    pub(crate) tail: CachePadded<AtomicUsize>,
}

// SAFETY: access to the slots is handed out to exactly one producer and one
// consumer, and every slot access is fenced by the release/acquire pairs on
// `head` and `tail`. `T: Send` is therefore sufficient.
unsafe impl<T: Send> Send for Shared<T> {}
unsafe impl<T: Send> Sync for Shared<T> {}

impl<T> RingBuffer<T> {
    /// Creates a buffer with `capacity` slots.
    ///
    /// # Panics
    ///
    /// Panics if `capacity` is zero or not a power of two.
    pub fn with_capacity(capacity: usize) -> Self {
        assert!(capacity > 0, "capacity must be non-zero");
        assert!(
            capacity.is_power_of_two(),
            "capacity must be a power of two, got {capacity}"
        );

        let mut slots = Vec::with_capacity(capacity);
        slots.resize_with(capacity, || UnsafeCell::new(MaybeUninit::uninit()));

        Self {
            shared: Arc::new(Shared {
                slots: slots.into_boxed_slice(),
                mask: capacity - 1,
                head: CachePadded::new(0),
                tail: CachePadded::new(0),
            }),
        }
    }

    /// Number of slots, i.e. the maximum number of queued items.
    pub fn capacity(&self) -> usize {
        self.shared.mask + 1
    }

    /// Detaches the producer and the consumer halves and gives up the shared
    /// ownership. The backing allocation lives until both halves are dropped.
    pub fn split(self) -> (Producer<T>, Consumer<T>) {
        (
            Producer {
                shared: Arc::clone(&self.shared),
            },
            Consumer {
                shared: Arc::clone(&self.shared),
            },
        )
    }
}

/// The writing end. Only one may exist per buffer, and it is meant to be moved
/// to the producer thread.
pub struct Producer<T> {
    pub(crate) shared: Arc<Shared<T>>,
}

impl<T> Producer<T> {
    /// Appends `item`.
    ///
    /// Returns the item back if the buffer is full. The push is a single
    /// `Release` store, so an observing [`Consumer::pop`] sees the slot fully
    /// written.
    pub fn push(&mut self, item: T) -> Result<(), T> {
        let head = self.shared.head.load(Ordering::Relaxed);
        let tail = self.shared.tail.load(Ordering::Acquire);

        if head.wrapping_sub(tail) == self.shared.mask + 1 {
            return Err(item);
        }

        // SAFETY: `head..head + 1` is outside the initialised range, so the slot
        // is uninitialised and unpublished. The producer is the only writer.
        unsafe {
            (*self.shared.slots[head & self.shared.mask].get()).write(item);
        }

        self.shared.head.store(head.wrapping_add(1), Ordering::Release);
        Ok(())
    }

    /// Returns `true` when the buffer has no free slot.
    pub fn is_full(&self) -> bool {
        let head = self.shared.head.load(Ordering::Relaxed);
        let tail = self.shared.tail.load(Ordering::Acquire);
        head.wrapping_sub(tail) == self.shared.mask + 1
    }

    /// Number of queued items at the time of the call. A snapshot only.
    pub fn len(&self) -> usize {
        let head = self.shared.head.load(Ordering::Relaxed);
        let tail = self.shared.tail.load(Ordering::Acquire);
        head.wrapping_sub(tail)
    }
}

/// The reading end.
pub struct Consumer<T> {
    pub(crate) shared: Arc<Shared<T>>,
}

impl<T> Consumer<T> {
    /// Removes the oldest item, or returns `None` if the buffer is empty.
    ///
    /// The slot is released with `Release` after the value is moved out, so a
    /// [`Producer::push`] that reuses it cannot overwrite a live value.
    pub fn pop(&mut self) -> Option<T> {
        let tail = self.shared.tail.load(Ordering::Relaxed);
        let head = self.shared.head.load(Ordering::Acquire);

        if head == tail {
            return None;
        }

        // SAFETY: `tail != head`, so the slot at `tail` is initialised and
        // published. The consumer is the only reader, and the slot is not
        // republished before `tail` advances.
        let item =
            unsafe { (*self.shared.slots[tail & self.shared.mask].get()).assume_init_read() };

        self.shared.tail.store(tail.wrapping_add(1), Ordering::Release);
        Some(item)
    }

    /// Returns `true` when the buffer holds no items.
    pub fn is_empty(&self) -> bool {
        let tail = self.shared.tail.load(Ordering::Relaxed);
        let head = self.shared.head.load(Ordering::Acquire);
        head == tail
    }

    /// Number of queued items at the time of the call. A snapshot only.
    pub fn len(&self) -> usize {
        let tail = self.shared.tail.load(Ordering::Relaxed);
        let head = self.shared.head.load(Ordering::Acquire);
        head.wrapping_sub(tail)
    }
}

impl<T> Drop for Shared<T> {
    /// Drops the items that were never popped.
    fn drop(&mut self) {
        let head = self.head.load(Ordering::Relaxed);
        let mut tail = self.tail.load(Ordering::Relaxed);

        while tail != head {
            // SAFETY: `tail..head` holds initialised items, and no handle exists
            // any more, so no slot is read or written concurrently.
            unsafe {
                (*self.slots[tail & self.mask].get()).assume_init_drop();
            }
            tail = tail.wrapping_add(1);
        }
    }
}
