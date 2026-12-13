# no-nonsense-ringbuf

Fixed-capacity, lock-free single-producer/single-consumer ring buffer. One
allocation up front, no dependencies, no `unsafe` outside this crate's core.

The job is narrow on purpose: move values from exactly one writer to exactly one
reader without a mutex and without allocating on the hot path. That shape covers
log shippers, metrics pipelines, device interrupt to task handoff, and audio
callbacks. Anything fancier (MPMC, growable, async-aware) belongs in a different
crate.

```rust
use no_nonsense_ringbuf::RingBuffer;

let (mut tx, mut rx) = RingBuffer::<u32>::with_capacity(1024).split();

tx.push(7).unwrap();
assert_eq!(rx.pop(), Some(7));
assert_eq!(rx.pop(), None);
```

## API surface

| Item | Behaviour |
| --- | --- |
| `RingBuffer::with_capacity(n)` | `n` must be a non-zero power of two |
| `RingBuffer::split()` | yields one `Producer` and one `Consumer` |
| `Producer::push(item)` | `Err(item)` when full, never overwrites |
| `Consumer::pop()` | `None` when empty |
| `Producer::push_slice(&[T])` | fills what fits, returns the accepted count |
| `Consumer::pop_into(&mut [T])` | moves what is queued, returns the moved count |
| `Producer::is_full()` / `Consumer::is_empty()` | hint, may be stale by the next instruction |
| `Producer::len()` / `Consumer::len()` | snapshot of the queue depth |

Built for `no_std` plus `alloc`. The crate itself has no `std` dependency; the
tests and the example do.

## Invariants

These hold for every build and are what the `unsafe` blocks rely on:

1. Capacity is a power of two, so a slot is `index & (capacity - 1)`.
2. `head` is written only by the producer, `tail` only by the consumer.
3. `head.wrapping_sub(tail)` stays in `0..=capacity`. Slots in `tail..head` are
   initialised and published; slots in `head..tail + capacity` are free.
4. A slot is written before `head` is published with `Release` and read only
   after `head` is observed with `Acquire`. The mirror rule holds for `tail`.
5. Both cursors are wrapping `usize` counters. Every distance is computed with
   `wrapping_sub`, never with `-`.
6. `T` is dropped exactly once: by the consumer on `pop`, or by the buffer when
   the last handle goes away.

Cursors live on separate 128-byte aligned fields. Without that, a `push` from
one core invalidates the consumer's cache line on every item.

## Batching

The bulk variants (`push_slice`, `pop_into`) move the same items with one
release store per run instead of one per item, which is usually what a log or
metrics sink wants. Both stop at the capacity or empty boundary and return the
count, so the caller always knows how much of the run was accepted and the
prefix stays in FIFO order. They clone (`push_slice`) or require `Copy`
(`pop_into`); the single-item API does neither.

## Failure modes

* **Full buffer.** `push` returns the item. There is no overwrite mode and no
  blocking; the caller decides whether to drop, spin, or back off.
* **Empty buffer.** `pop` returns `None`.
* **Bad capacity.** `with_capacity(0)` and non-power-of-two capacities panic at
  construction instead of being silently rounded.
* **Wrong thread count.** Nothing checks it. Two producers on one `Producer`
  need external synchronisation, and the same for two consumers.
* **`T: !Send`.** The buffer is `Send` only when `T: Send` and is not `Sync`, so
  moving a `RingBuffer` into a single thread and splitting it there is fine.
* **Backpressure stalls.** A producer that spins on `Err` will starve if the
  consumer is gone; drop the buffer to wake nothing, there is no signal.

## Install

`no-nonsense-ringbuf` is a plain path or git dependency:

```toml
[dependencies]
no-nonsense-ringbuf = { git = "https://github.com/cojulty/no-nonsense-ringbuf" }
```

then

```sh
cargo build --release
cargo test --release
```

## Layout

```
src/lib.rs      crate docs, invariants, re-exports
src/ring.rs     cursors, push/pop, drop handling
src/batch.rs    bulk push_slice/pop_into transfers
src/cache.rs    128-byte padding wrapper for the cursors
tests/spsc.rs   FIFO, full/empty, wrap-around, drop count, cross-thread order
tests/batch.rs  bulk prefix, capacity and wrap behaviour
examples/throughput.rs  local round-trip timing
```

## Benchmarks

`cargo run --release --example throughput` does 5,000,000 push/pop round trips
against an empty-queue spin, on the calling core, with a hot cache.

Measured on one Intel Xeon (Cascadelake) vCPU, Rust 1.75, `u64` payload,
capacity 1024:

```
5000000 push/pop round trips in 15.37ms
3.07 ns per round trip, 325.4 M round trips/s
```

Same-core numbers show the arithmetic and the fence pair, not the cross-core
cache-line traffic. For the latter, pin producer and consumer to different cores
and run under `perf stat -e cache-misses,cycles`; expect the release/acquire
pair to dominate once the payloads exceed the L1 working set.

## License

MIT, see `LICENSE`.
