#![cfg(feature = "std")]
use eba_rs::*;

#[test]
fn worker_pool_holds_slot_then_queue_full() {
    let pool = WorkerPool::new(1);
    assert!(!pool.is_closed());
    let (tx, rx) = std::sync::mpsc::channel::<()>();
    let _token = pool
        .submit(move || {
            let _ = rx.recv();
        })
        .unwrap();
    assert!(matches!(
        pool.submit(|| {}),
        Err(EbaError::Pool(PoolError::PoolQueueFullError))
    ));
    tx.send(()).unwrap();
}

#[test]
fn worker_pool_close_blocks_submit() {
    let pool = WorkerPool::new(2);
    pool.close();
    assert!(pool.is_closed());
    assert!(matches!(
        pool.submit(|| {}),
        Err(EbaError::Pool(PoolError::PoolClosedError))
    ));
}

#[test]
fn worker_token_completes() {
    let pool = WorkerPool::new(2);
    let token = pool.submit(|| {}).unwrap();
    for _ in 0..10_000 {
        if token.is_done() {
            break;
        }
        std::thread::yield_now();
    }
    assert!(token.is_done());
}
