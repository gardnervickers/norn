//! Fixed-work io_uring probe for `perf stat -e instructions:u` comparisons.
//!
//! Usage: `seam_probe <case> <rounds>`. Each round runs 4096 operations, so
//! instructions per operation are the difference between two round counts
//! divided by the extra operations.
//!
//! - `noop1`: one task awaits noops one at a time (one park per operation).
//! - `noop64`: 64 tasks await 64 noops each (parks amortized).
//! - `bp`: a 4-entry ring joins 4096 noops (SQ overflow queue).
//! - `drop`: 4096 noops are polled once and dropped before completing.
use std::future::Future;
use std::hint::black_box;
use std::task::{Context, Poll};

use futures::future::join_all;
use futures::task::noop_waker;
use norn_executor::{spawn, LocalExecutor};
use norn_uring::noop;

const OPS_PER_ROUND: usize = 4096;

fn builder() -> io_uring::Builder {
    let mut builder = io_uring::IoUring::builder();
    builder
        .dontfork()
        .setup_coop_taskrun()
        .setup_defer_taskrun()
        .setup_single_issuer()
        .setup_submit_all();
    builder
}

fn main() {
    let mut args = std::env::args().skip(1);
    let case = args.next().expect("case");
    let rounds: usize = args.next().expect("rounds").parse().unwrap();
    let entries = if case == "bp" { 4 } else { 32 };
    let driver = norn_uring::Driver::new(builder(), entries).unwrap();
    let mut executor = LocalExecutor::new(driver);
    for _ in 0..rounds {
        match case.as_str() {
            "noop1" => executor.block_on(async {
                for _ in 0..OPS_PER_ROUND {
                    black_box(noop().await.unwrap());
                }
            }),
            "noop64" => executor.block_on(async {
                let handles: Vec<_> = (0..64)
                    .map(|_| {
                        spawn(async {
                            for _ in 0..OPS_PER_ROUND / 64 {
                                black_box(noop().await.unwrap());
                            }
                        })
                    })
                    .collect();
                for handle in handles {
                    handle.await.unwrap();
                }
            }),
            "bp" => executor.block_on(async {
                let ops: Vec<_> = (0..OPS_PER_ROUND).map(|_| noop()).collect();
                for result in join_all(ops).await {
                    black_box(result.unwrap());
                }
            }),
            "drop" => executor.block_on(async {
                let waker = noop_waker();
                let mut cx = Context::from_waker(&waker);
                for _ in 0..OPS_PER_ROUND / 16 {
                    let mut ops: Vec<_> = (0..16).map(|_| Box::pin(noop())).collect();
                    for op in &mut ops {
                        assert!(matches!(op.as_mut().poll(&mut cx), Poll::Pending));
                    }
                    drop(ops);
                    // Let the cancellations and completions drain.
                    black_box(noop().await.unwrap());
                }
            }),
            other => panic!("unknown case {other}"),
        }
    }
}
