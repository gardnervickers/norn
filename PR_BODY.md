## Intent

On an SQPOLL ring, dropping a hard-linked chain (`a.then_always(b).then_always(c)`) could leave a later member running. The chain's cancellation found the member before the kernel had issued it (ENOENT), and the driver's single retry could also arrive before the issue. The member then ran until it completed on its own or the driver shut down. The driver doc comment called this gap "suspected from the kernel source, not reproduced". This change reproduces the gap deterministically and closes it. A request that cannot be cancelled still costs at most one retry, so the driver cannot spin.

## Changes

- `norn-uring/src/operation/mod.rs`: adds `TaskWorkBarrier`, a driver-internal zero-length `IORING_OP_TIMEOUT`. Its timespec lives in the operation's own allocation, and it posts exactly one CQE.
- `norn-uring/src/driver/mod.rs`:
  - `Shared` records whether the ring uses SQPOLL, and `CancelRetry` gains an optional `barrier` target.
  - In `retry_cancels_slow`, a retry on an SQPOLL ring whose predecessor has completed first gets a barrier. All retries that become due in the same park share one barrier, which is pushed through the counted `push_or_queue` path. The retry's cancellation is sent once the barrier is complete. On SQPOLL rings the non-blocking GETEVENTS enter (`run_task_work`) is skipped, because it runs only the driver thread's task work and not the SQ thread's. Rings without SQPOLL keep the existing path unchanged.
  - The doc comments on `retry_cancels` and `cancel_retries` now describe both paths and their assumptions.
  - `sqpoll_sq_full` reads the new `Shared::sqpoll` field instead of the ring parameters.
- `AGENTS.md`: the operation-lifecycle note now mentions the SQPOLL barrier, and the `in_flight` note lists it among the counted entries.
- Tests: two new driver unit tests, plus SQPOLL variants of the two zero-copy spin guards (see Tests).

I considered the review's suggestion of bounded repeated retries on SQPOLL rings and rejected it. Retry `k` reaches the kernel only after at least `k - 1` task-work passes of the SQ thread, and each pass runs at most a fixed number of items: 8 on Linux 6.9 through 6.14, and 32 from 6.15. A count bound therefore covers only a backlog of fewer than `cap * (k - 1)` items ahead of the issue, and that coverage changes with the kernel version. The barrier instead orders the retry after the issue whatever the backlog, and it keeps the one-retry cost.

## Semantics

### Correctness

The property restored is the drop contract: dropping a submitted request cancels it, unless the kernel reports it as not cancellable. For a later member of a linked chain, cancellation can work only after the kernel has issued that member. The retry must therefore reach the kernel after the issue. A leaked member breaks this contract in ways callers can observe. For example, a leaked read can consume data that a later read on the same descriptor expects.

Under SQPOLL the argument rests on four facts from the Linux 6.18 source:

1. When the predecessor's completion is flushed (`__io_submit_flush_completions`), the kernel posts its CQE and then, in the same function, queues the successor's issue (`io_free_batch_list`, then `io_queue_next`, then `io_req_task_queue`). The issue is queued as task work on the task that submitted the request, which under SQPOLL is the SQ thread (`req->tctx` is set in `io_init_req`).
2. The SQ thread runs its task-work list in the order items were queued: carried-over items first, then newly queued items in insertion order. From Linux 6.9, each loop iteration first takes a snapshot of the SQ tail and submits up to that point, then runs one task-work pass (`io_sq_thread`, `__io_sq_thread`, `io_sq_tw`). On 6.6 and 6.8, SQPOLL task work is instead added with `task_work_add(TWA_SIGNAL_NO_IPI)` and run through `get_signal` in `io_sqd_handle_event` at the top of the loop, before submissions. The position of the pass in the loop determines how wide the race is, not whether the barrier argument holds: that argument needs only the FIFO order of the one list.
3. Once armed, a pure timeout completes through task work. Its hrtimer callback (`io_timeout_fn`) calls `io_req_task_work_add`, which for a ring without DEFER_TASKRUN goes through `io_req_normal_work_add` onto `req->tctx->task_list`. That is the same list as fact 1, because the SQ thread also submitted the barrier. A timeout that fails before it is armed (`EFAULT`, `ENOMEM` or `EAGAIN` at preparation) completes inline at submission, without task work; see the failure model below.
4. The driver pushes the barrier only after it has reaped the predecessor's CQE. The SQ thread posted that CQE, then queued the issue, before it could take another SQ snapshot. So the barrier is submitted after the issue was queued, and its timer callback queues the barrier's task work later still.

From facts 2 to 4, the issue's task work runs before the barrier's. Once the driver reaps the barrier's CQE, the successor has been issued: it is armed for polling, queued in io-wq, or completed. A retried cancellation that still reports ENOENT therefore means the request is issued but not cancellable, as with a zero-copy send awaiting its notification, an armed `LINK_TIMEOUT`, or `uring_cmd`. There is no further retry.

Rings without SQPOLL are unchanged. The driver thread owns the task work there, and the GETEVENTS enter runs it.

Accounting is preserved. The barrier is a counted internal SQE that posts exactly one terminal CQE, so `in_flight` and shutdown reclamation work as before. Shutdown waits for the barrier like any other request: the timer expires at once, or the shutdown cancel-all cancels it. Retries are dropped once the driver stops accepting work, as before.

### Availability

There is no spin on a target that cannot be cancelled. Each linked target gets at most one retry, as before, plus at most one barrier on an SQPOLL ring. One barrier serves every retry that became due in the same park. Every step is driven by a CQE: the predecessor's, then the barrier's, then the cancellation's. So the retry never waits for an unrelated wakeup.

The hot path is unchanged. `retry_cancels` still returns after one emptiness check when no retries are pending. The new branch lives only in the cold `retry_cancels_slow`, and `cancel_op` is untouched. On SQPOLL rings, each batch of due retries now costs one extra SQE and CQE (the barrier) and saves one `io_uring_enter` (the skipped GETEVENTS enter).

### Assumptions

- **Kernel behavior.** The ordering facts above come from the Linux 6.18 source. The submit-then-task-work loop order holds from v6.9. On v6.6 and v6.8 the task work runs at the top of the loop instead, and the barrier argument still holds because it depends only on both items being on the same FIFO task-work list. I did not examine kernels older than 6.6.
- **Concurrency.** The driver is single-threaded. The SQ thread runs concurrently with it and may be shared with other rings attached through `IORING_SETUP_ATTACH_WQ` in the same process. Those rings' task work enters the same FIFO list, which can delay the barrier but cannot reorder it ahead of the issue.
- **Failure model.**
  - If the barrier completes with an error, or is failed synthetically because the driver is closing, the retry proceeds without the ordering guarantee. That matches the behavior before this change. This includes a barrier that fails at preparation or allocation and completes inline at submission without task work.
  - When an io-wq worker drops the predecessor's last reference, the kernel passes the successor back to io-wq directly (`io_wq_free_work`) rather than through task work. Neither the barrier nor the GETEVENTS enter orders a retry after that hand-off (see Known gaps).

## Tests

Environment: Linux 6.18.58, 32 CPUs, debug build. Every cargo command runs as `nix develop -c cargo ...` from the worktree.

New tests:

- `driver::tests::dropped_hard_linked_chain_is_cancelled_behind_sqpoll_task_work` is the deterministic reproducer. The driver's ring is attached (`IORING_SETUP_ATTACH_WQ`) to the SQ thread of a raw SQPOLL ring that holds 160 never-ready reads. Each round arms a three-member `then_always` chain of never-ready reads and lets the SQ thread go idle. It then queues the chain's cancellations and one cancel-all for the 160 reads, so a single wakeup submits both in one iteration, driver ring first. The first task-work pass completes the head and 31 reads, then queues the second member's issue behind the remaining 129 reads, so the issue runs five passes later. A retry sent as soon as the head's CQE is reaped lands in between and finds nothing. The test runs 10 rounds and fails if any member is still in flight 200 ms after the drop.
- `driver::tests::dropped_hard_linked_chain_is_cancelled_under_sqpoll` is a smoke test of the timing-dependent scenario the review reported: the same chain with no backlog, 50 rounds, driven by busy parks. It never reproduced the leak on this host, and it caught none of the review's mutations.
- `dropped_zc_send_awaiting_notification_does_not_spin_with_sqpoll` and `dropped_linked_zc_send_awaiting_notification_does_not_spin_with_sqpoll` in `tests/zc_cancel_spin.rs`. They measure only the runtime thread's CPU time, not the SQ thread's own polling.

All four tests skip, rather than fail, when the kernel refuses an SQPOLL or attached ring.

Before the fix (master 172afb7 plus the new tests):

- On an idle machine, `cargo test -p norn-uring --lib dropped_hard_linked_chain_is_cancelled_behind_sqpoll_task_work` failed 5 of 5 runs, with 10 of 10 rounds leaking in each. In every round the head was released and the second member stayed in flight.
- The final version of the test was checked again with the SQPOLL branch disabled (the `sqpoll` flag forced to `false`, which restores master's retry path). It failed 10 of 10 runs, 100 of 100 rounds.
- Under heavy CPU contention (about 53 busy loops on 32 CPUs), the same disabled-branch check failed 4 of 5 runs, with 1 to 4 of 10 rounds leaking. Contention can delay the driver past the window, so the test can pass without the fix under load, but it does not fail with the fix.
- `dropped_hard_linked_chain_is_cancelled_under_sqpoll` did not reproduce on this host: 0 failures in 20 runs idle and 0 in 20 under contention. Every retry found its target there. It stays as a cheap smoke test of the reported scenario.

After the fix, repeated runs of the test binary from `cargo test -p norn-uring --lib --test zc_cancel_spin --no-run` (`<lib> --exact <test>`), on an idle machine:

| Test | Passed |
| --- | --- |
| `dropped_hard_linked_chain_is_cancelled_behind_sqpoll_task_work` | 50 of 50 |
| `dropped_hard_linked_chain_is_cancelled_under_sqpoll` | 50 of 50 |
| `zc_cancel_spin` SQPOLL tests | 20 of 20 |
| `zc_cancel_spin`, whole file | 10 of 10 |
| `dropped_linked_request_is_cancelled_after_its_head_completes` (#183) | 30 of 30 |
| `dropped_link_before_head_cqe_is_reaped_is_cancelled_without_an_unrelated_wake` (#183) | 30 of 30 |

Under contention (40 busy loops on 32 CPUs), the backlog test passed 20 of 20, the plain test 20 of 20, and the SQPOLL spin guards 10 of 10.

Spin-guard check: I temporarily changed the SQPOLL retry to re-arm itself after every ENOENT, keeping the barrier. `dropped_linked_zc_send_awaiting_notification_does_not_spin_with_sqpoll` then failed: the runtime thread spent 67 ms of CPU time during the 100 ms idle wait, against a 30 ms limit. The change was reverted.

Focused suites:

- `cargo test -p norn-uring --lib`: 274 passed.
- `cargo test -p norn-uring --test cancel`: 6 passed.
- `cargo test -p norn-uring --test shutdown_linked`: 2 passed.
- `cargo test -p norn-uring --test sqpoll`: 4 passed.
- `cargo test -p norn-uring --test zc_cancel_spin`: 6 passed.
- `cargo test -p norn-uring --test request`: 12 passed.

`cargo clippy --workspace --all-targets --all-features -- -D warnings` and `cargo fmt --all --check` are clean. The full workspace suite was not run.

## Adversarial review

An adversarial review of dc890c7 found it ready. The ordering argument holds against v6.18, and the full workspace suite passed (877 tests). Mutation checks:

- M1, the SQPOLL branch disabled (`sqpoll = false`): the backlog test failed 5 of 5 runs.
- M2, the retry not waiting for the barrier: the backlog test failed 5 of 5 runs.
- M3, the barrier replaced by a NOP: the backlog test failed 5 of 5 runs.
- M4, unbounded retries: the SQPOLL spin guard failed 3 of 3 runs.

Scratch lifecycle tests shut the driver down with the barrier in the overflow queue, in the SQ, and completed but unreaped; each drained cleanly. This follow-up commit applies the review's documentation corrections and lets `sqpoll_sq_full` reuse `Shared::sqpoll`.

## Known gaps

- **io-wq hand-off (not SQPOLL-specific).** When an io-wq worker drops the predecessor's last reference, it passes the successor to io-wq directly, after the predecessor's CQE was posted. That happens when the predecessor completes in the worker, and also when it was punted to io-wq, armed a poll, and completed in task work while the worker still held the last reference. A retry can still land between the CQE and that hand-off, on any ring type, and then the successor runs until it completes or shutdown. The window is a few instructions in the worker. I have not reproduced it.
- **Kernel versions.** The ordering argument is checked against the 6.18 source. The loop order differs on 6.6 and 6.8 (task work at the top of the loop), which does not affect the argument. Kernels before 6.6 were not examined.
- **Kernel dependence of the backlog test.** The test relies on a per-pass task-work cap to delay the issue. On kernels before 6.9, which run all pending task work in one pass, it does not open the window and would pass even without the fix. With the 8-item cap on 6.9 through 6.14, it opens the window over more passes. It also has no power on a single CPU: with the old path forced, it failed 0 of 8 runs pinned to one CPU, against 8 of 8 on two and on four, because the driver and the SQ thread then cannot run at the same time.
- **SQ-thread polling.** The SQPOLL spin guards measure only the runtime thread. The SQ thread's own polling during its idle period is a property of SQPOLL, not of the driver, and is excluded.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
