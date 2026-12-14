//! Temporary probe, not committed: `zz_fixed_read_probe <fixed|plain> <reads>`.
//! Reads 64 bytes from a page-cached file, one read in flight at a time, in a
//! process whose descriptor table is shared with a second thread.
use std::time::Instant;

fn main() {
    let mut args = std::env::args().skip(1);
    let mode = args.next().unwrap_or_else(|| "plain".into());
    let reads: usize = args.next().map_or(200_000, |a| a.parse().unwrap());
    // A second live thread makes the descriptor table shared, as in a
    // multi-threaded server, so plain descriptors are reference-counted.
    let (tx, rx) = std::sync::mpsc::channel::<()>();
    let idle = std::thread::spawn(move || {
        let _ = rx.recv();
    });
    let path = std::env::temp_dir().join(format!("zz-fixed-read-{}", std::process::id()));
    std::fs::write(&path, vec![7_u8; 4096]).unwrap();
    let mut builder = io_uring::IoUring::builder();
    builder
        .setup_coop_taskrun()
        .setup_defer_taskrun()
        .setup_single_issuer();
    let driver = norn_uring::Driver::new(builder, 32).unwrap();
    let mut ex = norn_executor::LocalExecutor::new(driver);
    let start = Instant::now();
    ex.block_on(async {
        let mut buf = Vec::with_capacity(64);
        if mode == "fixed" {
            let table = norn_uring::Handle::current().register_fixed_files(4).unwrap();
            let mut options = norn_uring::fs::OpenOptions::new();
            options.read(true);
            let file = table.open(&path, &options).await.unwrap();
            for _ in 0..reads {
                buf.clear();
                let (n, b) = file.read_at(buf, 0).await;
                assert_eq!(n.unwrap(), 64);
                buf = b;
            }
            file.close().await.unwrap();
        } else {
            let file = norn_uring::fs::File::open(&path).await.unwrap();
            for _ in 0..reads {
                buf.clear();
                let (n, b) = file.read_at(buf, 0).await;
                assert_eq!(n.unwrap(), 64);
                buf = b;
            }
            file.close().await.unwrap();
        }
    });
    let elapsed = start.elapsed();
    drop(tx);
    idle.join().unwrap();
    std::fs::remove_file(&path).unwrap();
    eprintln!("ops={reads} ns/op={:.1}", elapsed.as_nanos() as f64 / reads as f64);
}
