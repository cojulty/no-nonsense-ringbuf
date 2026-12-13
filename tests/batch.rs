use no_nonsense_ringbuf::RingBuffer;

#[test]
fn push_slice_stops_at_capacity_and_keeps_order() {
    let (mut tx, mut rx) = RingBuffer::<u32>::with_capacity(4).split();

    assert_eq!(tx.push_slice(&[10, 11, 12, 13, 14]), 4);
    assert!(tx.is_full());
    assert_eq!(tx.push_slice(&[15]), 0);

    let mut out = [0u32; 4];
    assert_eq!(rx.pop_into(&mut out), 4);
    assert_eq!(out, [10, 11, 12, 13]);

    assert_eq!(tx.push_slice(&[14, 15]), 2);
    assert_eq!(rx.pop_into(&mut out), 2);
    assert_eq!(&out[..2], &[14, 15]);
}

#[test]
fn pop_into_never_passes_the_short_slice() {
    let (mut tx, mut rx) = RingBuffer::<u32>::with_capacity(8).split();
    tx.push_slice(&[1, 2, 3, 4, 5]);

    let mut small = [0u32; 2];
    assert_eq!(rx.pop_into(&mut small), 2);
    assert_eq!(small, [1, 2]);
    assert_eq!(rx.len(), 3);

    let mut empty: [u32; 0] = [];
    assert_eq!(rx.pop_into(&mut empty), 0);
    assert_eq!(rx.len(), 3);
}

#[test]
fn batch_transfers_survive_wraps() {
    let (mut tx, mut rx) = RingBuffer::<u32>::with_capacity(4).split();
    let mut out = [0u32; 2];

    for round in 0..10_000u32 {
        assert_eq!(tx.push_slice(&[round]), 1);
        assert_eq!(rx.pop_into(&mut out), 1);
        assert_eq!(out[0], round);
    }
}
