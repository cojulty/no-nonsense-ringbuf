//! A fixed-capacity, lock-free single-producer/single-consumer ring buffer.
//!
//! The buffer allocates once, up front. `push` and `pop` never allocate, never
//! block and never touch a lock: the producer only stores to the `head` cursor
//! and the consumer only stores to the `tail` cursor, both padded onto separate
//! cache lines.
//!
//! # Invariants
//!
//! * The capacity is a non-zero power of two, so slot selection is `index & mask`.
//! * `head` is only written by the [`Producer`], `tail` only by the [`Consumer`].
//! * `head.wrapping_sub(tail)` is always in `0..=capacity`. Slots in
//!   `tail..head` are initialised, slots in `head..tail + capacity` are not.
//! * A slot is written before `head` is published with `Release`, and read only
//!   after `head` is observed with `Acquire`. The same holds for `tail`.
//! * Both cursors are `usize` counters that wrap; wrapping is handled with
//!   `wrapping_sub`, never with a plain subtraction.
//!
//! # Failure modes
//!
//! * [`Producer::push`] returns the item back when the buffer is full. Nothing
//!   is overwritten and nothing blocks.
//! * [`Consumer::pop`] returns `None` when the buffer is empty.
//! * `with_capacity(0)` panics, as does a non-power-of-two capacity. Both are
//!   programmer errors, so they fail at construction rather than silently
//!   rounding.
//! * `T` is dropped exactly once: by the consumer on `pop`, or by the buffer
//!   when the last handle is dropped with items still queued.
//! * The buffer is `Send` when `T: Send` and deliberately not `Sync`: split it,
//!   then hand the two halves to the two threads.
//!
//! # Example
//!
//! ```
//! use no_nonsense_ringbuf::RingBuffer;
//!
//! let (mut tx, mut rx) = RingBuffer::<u32>::with_capacity(4).split();
//! tx.push(7).unwrap();
//! assert_eq!(rx.pop(), Some(7));
//! assert_eq!(rx.pop(), None);
//! ```
//!
//! For bulk movement use [`Producer::push_slice`] and [`Consumer::pop_into`],
//! which publish the cursor once per run instead of once per item.

#![no_std]

extern crate alloc;

mod batch;
mod cache;
mod ring;

pub use ring::{Consumer, Producer, RingBuffer};
