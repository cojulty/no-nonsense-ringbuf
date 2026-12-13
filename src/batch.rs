//! Bulk variants of [`Producer::push`] and [`Consumer::pop`].
//!
//! Moving one item at a time pays a release store plus an acquire load for
//! every value. Batching lets the cursor advance once for a whole run of
//! items, which is the difference between one fence per item and one fence per
//! batch. The single-item API stays the same and remains the right choice for
//! low-rate traffic.

use core::sync::atomic::Ordering;

use crate::ring::{Consumer, Producer};

impl<T: Clone> Producer<T> {
    /// Appends as many items from `items` as fit and returns that count.
    ///
    /// The run stops at the first item that does not fit, so the accepted
    /// prefix is always contiguous, and `head` is published once at the end of
    /// the loop. Items that do not fit stay owned by the caller.
    pub fn push_slice(&mut self, items: &[T]) -> usize {
        let capacity = self.shared.mask + 1;
        let head = self.shared.head.load(Ordering::Relaxed);
        let tail = self.shared.tail.load(Ordering::Acquire);

        let free = capacity - head.wrapping_sub(tail);
        let count = free.min(items.len());
        if count == 0 {
            return 0;
        }

        for (offset, item) in items[..count].iter().enumerate() {
            // SAFETY: `head..head + count` is outside the published range, so
            // the slots are uninitialised and unpublished.
            unsafe {
                (*self.shared.slots[head.wrapping_add(offset) & self.shared.mask].get())
                    .write(item.clone());
            }
        }

        self.shared
            .head
            .store(head.wrapping_add(count), Ordering::Release);
        count
    }
}

impl<T: Copy> Consumer<T> {
    /// Moves up to `out.len()` items into `out` and returns how many were moved.
    ///
    /// The run stops at empty, so `out[..returned]` is exactly the values
    /// removed in FIFO order. `tail` is published once at the end.
    pub fn pop_into(&mut self, out: &mut [T]) -> usize {
        let tail = self.shared.tail.load(Ordering::Relaxed);
        let head = self.shared.head.load(Ordering::Acquire);

        let count = head.wrapping_sub(tail).min(out.len());
        if count == 0 {
            return 0;
        }

        for (offset, slot) in out[..count].iter_mut().enumerate() {
            // SAFETY: `tail..tail + count` holds published, initialised items,
            // and the consumer is the only reader.
            *slot = unsafe {
                (*self.shared.slots[tail.wrapping_add(offset) & self.shared.mask].get())
                    .assume_init_read()
            };
        }

        self.shared
            .tail
            .store(tail.wrapping_add(count), Ordering::Release);
        count
    }
}
