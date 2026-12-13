//! Round-trip throughput of the buffer on the local machine.
//!
//! Run with `cargo run --release --example throughput`. Numbers are for one
//! producer and one consumer on the same core; cross-core runs are dominated by
//! the release/acquire pairs, so measure those separately with `perf stat`.

use std::time::Instant;

use no_nonsense_ringbuf::RingBuffer;

const ITEMS: usize = 5_000_000;

fn main() {
    let (mut tx, mut rx) = RingBuffer::<u64>::with_capacity(1024).split();

    let start = Instant::now();
    for i in 0..ITEMS as u64 {
        while tx.push(i).is_err() {
            std::hint::spin_loop();
        }
        while rx.pop().is_none() {
            std::hint::spin_loop();
        }
    }
    let elapsed = start.elapsed();

    println!("{ITEMS} push/pop round trips in {elapsed:?}");
    println!(
        "{:.2} ns per round trip, {:.1} M round trips/s",
        elapsed.as_nanos() as f64 / ITEMS as f64,
        ITEMS as f64 / elapsed.as_secs_f64() / 1e6,
    );
}
