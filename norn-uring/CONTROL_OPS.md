# Control and Setup Opcodes

Status: investigation of `PollRemove`, `AsyncCancel`, `OpenAt`,
`ProvideBuffers`, `RemoveBuffers`, and `UringCmd80` against existing Norn
facilities. One gap was implemented; the rest are redundant or deferred.

## Implemented: descriptor-wide cancellation

`UringFd::cancel_pending` submits `IORING_OP_ASYNC_CANCEL` with
`IORING_ASYNC_CANCEL_FD | IORING_ASYNC_CANCEL_ALL` and resolves to the number
of in-flight requests the kernel matched. Every public descriptor wrapper
reaches it through `as_uring_fd()`.

Caller value. Before this, the only way to cancel a submitted request was to
drop its future or stream. That does not help when another task owns the
request, for example a receive that blocks `close` (which returns
`WouldBlock` while any request holds the descriptor). It also does not help
when a multishot stream should end only after it yields the completions it has
already posted. After `cancel_pending`, each canceled request completes
through its own owner, usually with `ECANCELED`, and then releases its lease.

Lifecycle:

- The request holds a `NornFd` lease, so the descriptor number cannot be
  closed and reused while the kernel resolves it. The SQE references no
  memory.
- The cancellation is pushed after any target already queued in the SQ, so
  the kernel sees those targets first. Prepared requests that have not been
  polled, requests waiting for SQ space, and requests submitted afterwards are
  not affected. Streams that re-arm transparently (`TcpListener::incoming`,
  ring receives that are waiting for buffers) may submit again, so this is a
  point-in-time cancel, not a stop flag.
- The kernel matches by open file description within this ring. Duplicates
  submitted to the same driver are also matched. Other drivers are not
  affected. Norn's internal control requests target `user_data`, not
  descriptors, and its descriptor close runs only when no lease remains, so
  neither can be matched.
- Requires Linux 5.19. Older kernels reject the flags with `EINVAL`.

Tests: `norn-uring/src/fd.rs` (`cancel_configures_descriptor_wide_async_cancel`,
`cancel_completion_reports_matched_request_count`) and
`norn-uring/tests/cancel.rs` (single-shot receives, multishot ring receive,
multishot poll).

## Redundant

`AsyncCancel` by `user_data`. The driver already uses it internally: dropping
a submitted `Op` queues an `AsyncCancel` that holds an `OpTarget`, so the
targeted allocation and its `user_data` cannot be reused before the cancel
completes. If the SQ is full, the cancel is deferred and retried. Shutdown
uses `register_sync_cancel` with `CancelBuilder::any`. Exposing raw
`user_data` would break Norn's ownership of that field.

`PollRemove` (removal). Poll requests are already removed by the drop path
above, since kernel async cancellation includes poll requests, and now also by
`cancel_pending` (see `cancel_pending_removes_multishot_poll`). Readiness is
exposed as `poll_readiness` and `poll_readiness_multi` on TCP and UDP sockets.

`OpenAt`. File opens already use `OpenAt2`, which takes the same flags and mode
plus `RESOLVE_*` controls, and needs the same minimum kernel (5.6).

`ProvideBuffers` and `RemoveBuffers`. These are the legacy provided-buffer
groups. `bufring::RecvBufRing` already supplies kernel-selected receive
buffers through ring-mapped groups (`IORING_REGISTER_PBUF_RING`, 5.19).
Buffers return to the ring without an SQE, and the publication tracker
authenticates every return. Legacy groups would need a second ownership model
(one SQE per refill, and buffers the kernel consumes individually). They also
share the buffer-group ID namespace, and the kernel rejects mixing the two
kinds in one group (`EEXIST` / `EINVAL`). The only gain is support for
kernels before 5.19. Norn's buffer rings (5.19) and shutdown cancellation
(`IORING_REGISTER_SYNC_CANCEL`, 6.0) already depend on newer kernels.

## Deferred

`PollRemove` update mode (`IORING_POLL_UPDATE_EVENTS`). Changing the interest
mask of an armed multishot poll in place saves one re-arm. Callers can drop
the stream and arm a new one today. The pinned `io-uring` 0.7 builder exposes
only removal. If this is ever added, the `user_data` update mode must stay
private, because Norn owns that field.

Explicit cancellation of a single request without dropping it. This would
need a control handle, like `TimeoutControl`, threaded through the
`impl Request` and `impl Stream` return types, plus the queued and
canceled-before-submit lifecycle states that `TimeoutRemove` already models.
Revisit this if fd-wide cancellation proves too coarse for a real caller.

Directory-relative and direct-descriptor opens. `OpenAt2` with a directory
descriptor and `RESOLVE_BENEATH` (or `RESOLVE_IN_ROOT`) would enable sandboxed
path resolution. This needs a directory handle type and a resolution-policy
API, not a different opcode. Opening into the fixed-file table needs a
registered-file subsystem, which Norn does not have.

`UringCmd80`. Using the 80-byte command area requires a ring created with
`IORING_SETUP_SQE128`. Its main consumer, NVMe passthrough, also requires
`IORING_SETUP_CQE32`. `Driver::new` takes the default `io_uring::Builder`
(64-byte SQEs, 16-byte CQEs), and `Operation::configure` returns
`squeue::Entry`. Support would need a driver-wide large-entry mode, which
doubles SQ memory for every request, and either a generic driver or a second
configure path on the unsafe `Operation` trait. 32-byte CQEs would also need
an extended `CQEResult`. That is public API and lifecycle work with no current
caller. The 16-byte `UringCommand16` path, used by `block::Discard`, remains
the supported device-command interface.
