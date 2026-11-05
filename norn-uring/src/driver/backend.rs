//! A ring backend chosen when the driver is built.
//!
//! A production driver has none and talks to the kernel ring directly. A test
//! backend (fault injection over the kernel ring, or a simulated kernel) sits
//! at the SQE-to-CQE boundary: each kernel call site in the driver checks for
//! one and diverts out of line.

use std::io;
use std::mem::MaybeUninit;

use io_uring::{cqueue, squeue, IoUring};
use norn_executor::park::ParkMode;

/// Replaces or observes the driver's calls into the kernel ring.
pub(crate) trait Backend {
    /// Inspect, and possibly rewrite, one entry before it enters the SQ.
    fn on_sqe(&self, sqe: &mut squeue::Entry);

    /// Make the `io_uring_enter` call a park would make.
    fn enter(&self, ring: &mut IoUring, mode: ParkMode) -> io::Result<usize>;

    /// Copy completions out of the ring for dispatch.
    fn fill<'a>(
        &self,
        ring: &mut IoUring,
        entries: &'a mut [MaybeUninit<cqueue::Entry>],
    ) -> (&'a mut [cqueue::Entry], bool);

    /// Cancel every outstanding request synchronously (shutdown).
    fn sync_cancel(&self, ring: &IoUring) -> io::Result<()>;
}

/// A backend that changes nothing: every call goes to the kernel ring.
#[allow(dead_code)]
pub(crate) struct Passthrough;

impl Backend for Passthrough {
    fn on_sqe(&self, _sqe: &mut squeue::Entry) {}

    fn enter(&self, ring: &mut IoUring, mode: ParkMode) -> io::Result<usize> {
        super::Shared::enter_kernel(ring, mode)
    }

    fn fill<'a>(
        &self,
        ring: &mut IoUring,
        entries: &'a mut [MaybeUninit<cqueue::Entry>],
    ) -> (&'a mut [cqueue::Entry], bool) {
        let mut cq = ring.completion();
        let has_more = cq.len() > entries.len();
        (cq.fill(entries), has_more)
    }

    fn sync_cancel(&self, ring: &IoUring) -> io::Result<()> {
        super::Shared::sync_cancel_kernel(ring)
    }
}
