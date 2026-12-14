# Process, Memory, Epoll, and Pipe Operations

Status: `WaitId`, `Madvise`, `EpollCtl`, and `EpollWait` are implemented.
`Pipe` is deferred.

## Implemented

| Opcode | Kernel | API | Scope |
| --- | --- | --- | --- |
| `IORING_OP_WAITID` | 6.7 | `process::wait_exit`, `process::observe_exit` | Exit of one child selected by PID; reaping or `WNOWAIT` |
| `IORING_OP_MADVISE` | 5.6 | `mem::advise` | `Normal`, `Random`, `Sequential`, `WillNeed` on whole pages inside an owned `StableBuf` |
| `IORING_OP_EPOLL_CTL` | 5.6 | `Epoll::{add, modify, delete}` | Registration of driver-bound `UringFd`s |
| `IORING_OP_EPOLL_WAIT` | 6.15 | `Epoll::wait` | One singleshot wait into an owned `Events` buffer |

All APIs return lazy `Request`s, so they can be linked or given a linked
timeout. Each operation stores every kernel-visible pointer inline or in an
owned allocation and leases every descriptor through its terminal CQE.

### Design decisions

- **WaitId** returns `std::process::ExitStatus`, which composes with
  `std::process::Child`. Only `WEXITED` is requested, so the completion's
  `si_code` is always an exit, kill, or dump; anything else is reported as
  `InvalidData`. Cancellation and linked timeouts do not reap the child.
- **Madvise** exposes only advice that cannot change memory contents, sharing,
  or fork behaviour, so safe code cannot invalidate memory that Rust still
  references. The range is shrunk to whole pages inside the buffer rather than
  widened, so advice never reaches neighbouring allocations. The SQE length is
  32 bits; larger ranges are rejected with `InvalidInput`.
- **Epoll** creates its descriptor synchronously with
  `epoll_create1(EPOLL_CLOEXEC)` because io_uring has no create opcode.
  Interest is a typed value covering readiness, `EPOLLET`, and
  `EPOLLONESHOT`; raw flags are not forwarded.

## Deferred

- **`IORING_OP_PIPE` (6.16).** Its distinguishing capability is installing
  the pipe directly into the ring's registered file table. Norn has no
  direct-descriptor support, and for regular descriptors the opcode duplicates
  the existing synchronous `fs::pipe()` while requiring a much newer kernel.
  Revisit after a direct-descriptor table exists.
- **WaitId breadth.** `P_ALL`, `P_PGID`, `P_PIDFD`, `WSTOPPED`,
  `WCONTINUED`, and `WNOHANG` are omitted. `P_PIDFD` would remove PID-reuse
  hazards but needs a public pidfd type; std's pidfd API is unstable.
- **Destructive or semantic madvise advice** (`DONTNEED`, `FREE`, `REMOVE`,
  `DONTFORK`, `WIPEONFORK`, `MERGEABLE`, huge-page and collapse hints) would
  need an unsafe or mapping-owning API. `COLD` and `PAGEOUT` are
  non-destructive and are candidates for a later addition. Ranges over
  `u32::MAX` bytes are rejected because the `io-uring` crate's builder encodes
  only the 32-bit SQE length; callers can split larger ranges.
- **Epoll extras.** `EPOLLEXCLUSIVE` is irrelevant for a single-threaded
  runtime and only valid with `ADD`; `EPOLLWAKEUP` requires
  `CAP_BLOCK_SUSPEND`. Registering arbitrary `OwnedFd`s (eventfd, timerfd,
  signalfd) needs a public `UringFd` constructor, which is a separate API
  decision. A multishot wait is not exposed.

## Known limitations

- Dropping a reaping wait races with child exit: if the kernel reaps the
  child before cancellation takes effect, the status is discarded.
- Dropping or cancelling an epoll wait after the kernel collected events
  loses edge-triggered and one-shot notifications.
- Tests skip opcodes that the running kernel's probe does not report.

## Tests

- Unit: `cargo test -p norn-uring --lib -- epoll:: mem:: process::`
- Integration: `cargo test -p norn-uring --test epoll --test mem --test process`
