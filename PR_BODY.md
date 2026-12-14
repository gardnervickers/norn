## Intent

This change fixes a review finding against #190. When the runtime had requested cancellation of an explicit close and the close then completed with `-ECANCELED`, #190 treated the close as never having run and closed the descriptor by number. A close can return `-ECANCELED` after it has run: the kernel removes the descriptor before running the file's `->flush`, and `->flush` can return `-ECANCELED` (a FUSE server can reply to FLUSH with it). Closing by number in that case can close an unrelated descriptor that has since reused the number. Leaking a descriptor is acceptable when the outcome is uncertain. Closing another owner's descriptor is not.

The review suggested deciding from the result of the close's own cancellation request. Reading the 6.18 source shows two problems with that. Only a cancellation result of 0 proves the close did not run; `-EALREADY` and `-ENOENT` can both be reported for a close that was stopped before it ran. And io-wq can fail a close with `-ECANCELED` that nobody cancelled. This change therefore stops cancelling explicit closes, and treats every kernel `-ECANCELED` from a close as "may not have run": the descriptor is never closed again, and a warning reports the possible leak.

## Changes

- `NornFd::close` submits its close with a new crate-private `Op::uncancellable` mark. `Shared::cancel_op` declines every per-request cancellation of a marked operation, whether its entry is in the driver's overflow queue, the SQ, or the kernel. As a result, dropping the close future after submission lets the kernel finish the close, and the reap records the result as before.
- The `close_canceled` flag, its `RecordCloseCancel` drop guard, the stale-flag reset, and the `CloseResult::Canceled` path (close by number after a kernel `-ECANCELED`) are removed. The driver's `cancel_all_requested` flag and `Handle::cancel_all_requested`, which #190 added only for this classification, are removed too.
- `classify_close_completion` now depends only on the completion:
  - A success is `Closed`.
  - A synthetic error, which never reached the kernel, is `NeverSubmitted`, and the descriptor is closed directly. This is unchanged.
  - A kernel `-ECANCELED` is `Indeterminate`: the descriptor is marked closed so that nothing closes the number again, the error is returned, and a `close.indeterminate` warning names the descriptor that may have leaked.
  - Any other kernel error is `KernelError`, as before.
- The operation header gains an `uncancellable` cell, which fits in existing padding.
- The driver logs a `close_fd.indeterminate` warning when a close queued by `NornFd` drop (`CLOSE_FD_TOKEN`) reports `-ECANCELED`. That close was already never retried by number. Before this change, its possible leak went unlogged.
- Documentation is updated in `UringFd::close`, `Shared::close_fd`, `Shared::cancel_op`, `Shared::cancel_all`, and AGENTS.md (both operation-lifecycle bullets). The public `close` methods of `File`, the TCP, UDP and Unix sockets, and `Epoll` now point to `UringFd::close` for the `ECANCELED` caveat.
- A test-only `Handle::in_flight` accessor is added.

## Semantics

### Correctness (never close a descriptor number the kernel may have released)

The claim is that the runtime closes a descriptor by number only when the close request is known not to have reached the kernel. A synthetic completion means that configuration or submission failed, or that shutdown failed the entry while it was still in the overflow queue. `CloseFdError::NeverQueued` on the drop path means the same. In those cases this `NornFd` still owns the number, because of the existing ownership invariant: a `NornFd` is the sole owner of its number, and the explicit close requires `strong_count == 1`. Every kernel CQE for the close, whatever its value, ends the runtime's claim on the number. This holds no matter who or what cancelled the request, so it does not depend on any of the assumptions below.

The kernel facts behind it were verified against the Linux v6.18 source (torvalds/linux tag `v6.18`):

- `io_uring/openclose.c` `io_close`: the function removes the descriptor with `file_close_fd_locked` under `files->file_lock`, then calls `filp_close`. If the file has `->flush` and the issue is nonblocking, it returns `-EAGAIN` before removing anything, which punts the close to io-wq.
- `fs/open.c` `filp_close` / `filp_flush`: the `->flush` return value is passed through unchanged. `fs/fuse/file.c` `fuse_flush` returns the server's reply error (only `-ENOSYS` is remapped). An executed close can therefore report `-ECANCELED`.
- `io_uring/io-wq.c` `io_worker_handle_work`: `cur_work` is set while `acct->lock` is still held, so cancellation always finds a work item, either pending or current. `io_wq_cancel_cb` removes a pending item and runs it with `IO_WQ_WORK_CANCEL` (`IO_WQ_CANCEL_OK`, reported as 0). For a current item it only sets `IO_WQ_WORK_CANCEL` and signals the worker (`IO_WQ_CANCEL_RUNNING`).
- `io_uring/io_uring.c` `io_wq_submit_work`: the function checks `IO_WQ_WORK_CANCEL` on entry, before `io_issue_sqe`, and fails the request with `-ECANCELED` if it is set. A close the cancellation found as "running" can therefore be stopped before it runs.
- `io_uring/cancel.c` `io_try_cancel` / `__io_async_cancel`: after `-EALREADY` the lookup falls through to the poll, waitid, futex and timeout lookups, which return `-ENOENT`. The slow path then rechecks every io-wq, so a running close reports `-EALREADY`, or `-ENOENT` if it has finished by then. Neither result proves that it ran.
- `io_uring/io-wq.c` `io_wq_enqueue` and `create_worker_cont`: if io-wq cannot create its first worker, `io_wq_enqueue` cancels the pending work. If the last worker fails to start, `create_worker_cont` cancels everything pending. Either way the work fails with `-ECANCELED` without running. io-wq threads count against `RLIMIT_NPROC`. The second review reproduced this with `RLIMIT_NPROC=1` and `IOSQE_ASYNC`: the close returned `-ECANCELED` without any runtime cancellation, and the descriptor stayed open.
- `fs/overlayfs/file.c` defines `.flush = ovl_flush`, so every regular-file close on overlayfs is punted to io-wq.

The resulting table for a close CQE of `-ECANCELED`:

| Source of `-ECANCELED` | Did the close run? |
| --- | --- |
| `->flush` returned it | Yes. |
| Per-request cancel that returned 0 | No. |
| Per-request cancel that returned `-EALREADY` or `-ENOENT` | Unknown: it ran, or it was stopped at the entry check. |
| Shutdown cancel-all | Unknown. |
| io-wq could not create a worker | No. |

The runtime no longer issues per-request cancellations of a close, but the remaining sources still mix "ran" and "did not run". Every kernel `-ECANCELED` is therefore treated as indeterminate.

### Availability (not leaking descriptors)

A dropped close future now leaves the close to finish in the kernel. Previously a pending close could be cancelled and then repeated by number on the runtime thread, which blocked that thread on the same `->flush`. So dropping a close future no longer leaks or blocks.

A close can still leak, with a `close.indeterminate` or `close_fd.indeterminate` warning, when the kernel reports `-ECANCELED`. That happens in three cases:
- io-wq was still holding the close when shutdown's cancel-all ran.
- io-wq could not create a worker thread.
- `->flush` itself returned `-ECANCELED`. Here the descriptor was in fact released, and the warning is a false alarm.

Only closes of files with `->flush` go through io-wq. That covers FUSE, NFS and CIFS, and also every regular file on overlayfs, so in most containers every regular-file close can hit this. Pipes, sockets, and files on most local filesystems outside overlayfs close inline at submission, and none of these cases can apply to them.

The leak-with-warning outcome is the reviewers' recommendation (pending Gardner's choice; see Known gaps).

### Assumptions

The correctness claim needs none of these. They only bound when a descriptor leaks.
- The close is never part of a linked batch. `NornFd::close` awaits the `Op` directly and does not expose it as a `Request`. If it were linked, a failed predecessor would complete it with `-ECANCELED` without running it, which would be a leak, not a wrong close.
- The concurrency model is the existing one: the runtime is single-threaded, and all close submission, cancellation and reaping happens on the driver's thread.

## Tests

The hazard was first demonstrated on master (172afb7). Two temporary tests were added to master's `fd.rs` and not committed. Each modelled the kernel running the close and reusing the number (`close(read_end); dup2(write_end, read_end)`), then reaped `-ECANCELED`:
- `hazard_runtime_canceled_close_that_ran` set `close_canceled` (the dropped-close-future case).
- `hazard_shutdown_canceled_close_that_ran` called `Park::shutdown` (the cancel-all case).

Running `nix develop -c cargo test -p norn-uring --lib fd::tests::hazard`, both failed in their isolated subprocesses with `reused descriptor was closed`. On this branch neither precondition can cause a close by number.

New or rewritten tests:
- `fd::tests::close_completion_distinguishes_submission_from_kernel_errors`: covers `Closed`, `NeverSubmitted` for a synthetic `EIO` or `ECANCELED`, `KernelError` for a kernel `EIO`, and `Indeterminate` for a kernel `ECANCELED`.
- `fd::tests::executed_close_reporting_ecanceled_does_not_close_reused_descriptor` (isolated): an injected kernel `-ECANCELED` after number reuse returns the error, leaves the reused descriptor open, and logs exactly one `close.indeterminate` warning. The isolated subprocess installs its own capturing logger.
- `fd::tests::terminal_close_error_does_not_close_reused_descriptor` (isolated): a `KernelError` (`EIO`) leaves the reused descriptor open and logs no `close.indeterminate` warning.
- `fd::tests::shutdown_canceled_close_does_not_close_reused_descriptor` (isolated): the same check after a real `Park::shutdown`, and the descriptor is marked closed.
- `fd::tests::dropping_submitted_close_does_not_cancel_it`: with a real driver, dropping a submitted close keeps `in_flight` at 1 (no cancellation pushed). The close then completes in the kernel and releases the descriptor.
- `fd::tests::close_dropped_before_shutdown_still_closes_descriptor`: a submitted close whose future is dropped, followed by driver drop, still closes the pipe.
- `fd::tests::close_operation_owns_descriptor_until_reap`: now models a synthetic (never-submitted) completion instead of a runtime cancellation.
- `operation::tests::dropped_uncancellable_submitted_operation_is_not_cancelled` and `operation::tests::dropped_uncancellable_queued_operation_still_reaches_the_kernel`: `Shared::cancel_op` declines both an SQ entry and an overflow-queued entry.
- Removed: `dropping_submitted_close_records_runtime_cancellation` and `starting_a_close_clears_a_stale_cancellation_flag`, which tested the removed flag.

Mutation check: I removed the `uncancellable` check from `Shared::cancel_op` and the warning from the `Indeterminate` arm (making it behave like `KernelError`). Under that change, `dropping_submitted_close_does_not_cancel_it`, `executed_close_reporting_ecanceled_does_not_close_reused_descriptor`, `shutdown_canceled_close_does_not_close_reused_descriptor` and both `operation::tests::dropped_uncancellable_*` tests fail. All of them pass with the fix.

Commands run on this branch (Linux 6.18.58):
- `nix develop -c cargo test -p norn-uring --lib -- fd:: operation:: driver::`: 114 passed, 0 failed. The isolated subprocess tests also passed. The fd and operation subset was repeated 6 times without a failure.
- `nix develop -c cargo test -p norn-uring --test close_after_shutdown --test fd_driver_binding --test cancel --test file`: 1, 3, 6 and 35 passed, 0 failed.
- `nix develop -c cargo clippy --workspace --all-targets --all-features -- -D warnings`: clean.
- `nix develop -c cargo fmt --all --check`: clean.

The full workspace suite was not rerun for this follow-up commit. The reviewer's run on a20d16c passed 866 tests.

## Known gaps

- The mechanism differs from the first review's suggestion, which was to decide from the per-request cancellation result. Restricted to "close by number only when the cancellation CQE is 0 and was reaped before the close CQE", that route is also correct. It would need the cancellation result plumbed from the generic `AsyncCancel` to the close, plus handling for either CQE order. Its only gain is that a dropped, still-pending close would be repeated synchronously on the runtime thread rather than finished by io-wq, which is worse for availability.
- A kernel `-ECANCELED` from a close leaks the descriptor with a warning (pending Gardner's choice). Two alternatives were not attempted:
  - Keep closes out of shutdown's cancellation, for example by cancelling per opcode with `IORING_ASYNC_CANCEL_OP` for every opcode except `IORING_OP_CLOSE`. That costs many synchronous cancel calls and changes shutdown.
  - Run closes inline on the runtime thread for files with `->flush`. io-wq would then never hold a close, at the cost of blocking the runtime thread on `->flush`.
- In containers on overlayfs, every regular-file close goes through io-wq. A worker-creation failure under `RLIMIT_NPROC` there leaks every such close until a worker can be created. The warning makes this visible.
- No test drives a real kernel close through io-wq cancellation. That would need a file with `->flush` or `IOSQE_ASYNC`, plus timing control or an `RLIMIT_NPROC` limit. The kernel behaviour is established from source reading and the reviewer's reproduction, and is modelled with injected completions.
- The kernel analysis is of v6.18 only.
