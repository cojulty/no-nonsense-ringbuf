use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;

use no_nonsense_ringbuf::RingBuffer;

#[test]
fn fifo_order_is_preserved() {
    let (mut tx, mut rx) = RingBuffer::<u32>::with_capacity(8).split();
    for i in 0..8 {
        tx.push(i).unwrap();
    }

    assert!(tx.is_full());
    for i in 0..8 {
        assert_eq!(rx.pop(), Some(i));
    }
    assert!(rx.is_empty());
}

#[test]
fn push_hands_the_item_back_when_full() {
    let (mut tx, mut rx) = RingBuffer::<String>::with_capacity(1).split();
    tx.push(String::from("first")).unwrap();

    let rejected = tx.push(String::from("second")).unwrap_err();
    assert_eq!(rejected, "second");
    assert_eq!(tx.len(), 1);

    assert_eq!(rx.pop().as_deref(), Some("first"));
    tx.push(rejected).unwrap();
    assert_eq!(rx.pop().as_deref(), Some("second"));
}

#[test]
fn cursors_wrap_without_losing_order() {
    let (mut tx, mut rx) = RingBuffer::<usize>::with_capacity(4).split();

    for i in 0..100_000 {
        tx.push(i).unwrap();
        assert_eq!(rx.pop(), Some(i));
    }
}

#[derive(Debug)]
struct DropCount(Arc<AtomicUsize>);

impl Drop for DropCount {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn queued_items_are_dropped_exactly_once() {
    let drops = Arc::new(AtomicUsize::new(0));
    {
        let (mut tx, mut rx) = RingBuffer::with_capacity(4).split();
        for _ in 0..4 {
            tx.push(DropCount(Arc::clone(&drops))).unwrap();
        }
        assert!(rx.pop().is_some());
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        drop(tx);
    }
    assert_eq!(drops.load(Ordering::SeqCst), 4);
}

#[test]
fn concurrent_producer_and_consumer_see_every_item() {
    const ITEMS: usize = 50_000;
    let (mut tx, mut rx) = RingBuffer::<usize>::with_capacity(64).split();

    let producer = thread::spawn(move || {
        for i in 0..ITEMS {
            let mut item = i;
            loop {
                match tx.push(item) {
                    Ok(()) => break,
                    Err(back) => {
                        item = back;
                        std::hint::spin_loop();
                    }
                }
            }
        }
    });

    for expected in 0..ITEMS {
        let mut observed = rx.pop();
        while observed.is_none() {
            std::hint::spin_loop();
            observed = rx.pop();
        }
        assert_eq!(observed, Some(expected));
    }

    producer.join().unwrap();
    assert!(rx.pop().is_none());
}
