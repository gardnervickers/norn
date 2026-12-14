# Registered Files API Design

Status: implemented v1 candidate in `norn_uring::fixedfile`. Not yet
independently reviewed or benchmarked.

## Gap

Before this change every Norn request targeted a process descriptor. Norn had
no fixed-file table, no way to install an existing descriptor into one, no
direct-descriptor creation, and no way to turn a direct descriptor back into a
process descriptor. The kernel therefore performed an `fdget`/`fdput` per
request, and `IOSQE_FIXED_FILE` was unreachable without a custom unsafe
`Operation`.

## Decision

V1 is a sparse, ring-wide table with a Norn-owned slot allocator:

```rust
let table = handle.register_fixed_files(1024)?;          // sparse register
let file = table.open(path, &options).await?;            // OPENAT2 into a slot
let sock = table.insert(stream.as_uring_fd()).await?;    // IORING_OP_FILES_UPDATE
let pipe = table.insert_fd(raw.as_fd())?;                // REGISTER_FILES_UPDATE

let (n, buf) = file.read_at(buf, 0).await;               // IOSQE_FIXED_FILE
let (n, buf) = sock.send(buf).await;
let fd: UringFd = file.install().await?;                 // IORING_OP_FIXED_FD_INSTALL
file.close().await?;                                     // IORING_OP_CLOSE (fixed)
```

`FixedFd` exposes `read_at`, `write_at`, `read_fixed_at`, `write_fixed_at`,
`sync`, `datasync`, `send`, `recv`, `install`, `close`, and `index`. These reuse
the existing operation structs, now generic over a crate-private `OpFd` target;
`File` and socket paths keep their previous types through a default
`F = NornFd` parameter.

## Safety model

Unlike registered buffers, a fixed-file entry holds a kernel reference to a
`struct file`, not to user memory. Ring destruction or a stale entry cannot
cause a use-after-free. The hazard is index reuse (ABA): a request that names
slot `i` must never resolve it to a file installed after the request was
created. The invariants are:

1. Norn chooses every index. `IORING_FILE_INDEX_ALLOC` is never requested.
2. A slot index is owned by an `Rc` (`Slot`). `FixedFd` and every operation
   that targets it hold a clone through the terminal CQE.
3. When the last clone drops, an occupied entry is cleared synchronously with
   `IORING_REGISTER_FILES_UPDATE(-1)`. Only then is the index pushed onto the
   free list. Every free index is therefore empty in the kernel.
4. If clearing fails (for example, the ring is borrowed), the index is
   quarantined and retried before the next allocation. It is leaked rather
   than freed if even that bookkeeping fails.
5. Install requests (`FilesUpdate`, direct open) reserve their slot during
   request construction. The kernel leaves the empty slot unchanged on any
   error, so `reap` returns it to the allocator; a successful CQE is converted
   into an owned `FixedFd` in `reap`, so dropping an unconsumed completion
   releases the slot correctly.
6. `FixedFd` always submits through the driver that owns its table, so a
   fixed index is never interpreted by a different ring.

Removal on drop is synchronous because an asynchronous `FilesUpdate(-1)` or
fixed `Close` SQE could execute after a later synchronous install into the
same index. Making it asynchronous requires per-slot completion tracking. The
cost is comparable to `NornFd` drop, which submits its close immediately.
Explicit `FixedFd::close` uses an asynchronous fixed `Close` and frees the slot
only from that request's successful CQE.

The table holds a strong `Handle`, unlike the fixed-buffer pool's weak driver
token. There is no memory to retain past ring destruction, and the strong
handle lets drop clear entries without a driver context, including after
`Driver` shutdown. `RawOp -> Slot -> table -> Handle` has the same shape as the
existing `RawOp -> NornFd -> Handle` path, including its fail-soft shutdown
leak.

The driver tracks one table per ring (`Empty`, `Registered`, `Stale`). An
unregister that fails while the last owner drops leaves `Stale`, and the next
registration retries it first.

## Kernel requirements

- Sparse registration: Linux 5.19. Direct `OPENAT2` and fixed `Close` need
  5.15, so the registration floor covers them.
- `IORING_OP_FILES_UPDATE`: Linux 5.6.
- `IORING_OP_FIXED_FD_INSTALL`: Linux 6.8. The new descriptor is always
  close-on-exec; `IORING_FIXED_FD_NO_CLOEXEC` is deliberately not exposed.
- The kernel rejects `O_CLOEXEC` with a destination slot, so direct opens omit
  it. Table size is bounded by `RLIMIT_NOFILE` (`EMFILE`) and the kernel's table
  limit.

## `IORING_OP_MSG_RING` / `MsgRingSendFd` assessment

Not implemented. It does not yet fit a coherent safe API:

- The destination slot belongs to another ring's allocator, which is
  thread-local (`Rc`/`Cell`). A sender cannot reserve an index there. A safe
  design needs a `Send` reservation token minted by the receiving table and
  carried to the sender, plus rules for what happens to the reservation if the
  message fails or is cancelled.
- Kernel auto-allocation at the destination would bypass the receiver's
  allocator and break invariant 1.
- The receiving ring gets a CQE carrying sender-chosen `user_data`. Norn's
  dispatcher treats every value above the reserved token range as a `RawOp`
  pointer, so delivery must either suppress the CQE
  (`IORING_MSG_RING_CQE_SKIP`) and notify the receiver out of band, or the CQ
  router must learn a reserved transfer-token class. Both are driver changes
  comparable to the resource-tag routing deferred for fixed buffers.
- The sender must keep the target ring's descriptor valid while the SQE is in
  flight, which needs a `Send` ring-descriptor handle; `Handle` is `!Send`.
- There is no in-tree consumer yet: `norn-multicore` does not integrate with
  `norn-uring`, so the cross-ring hand-off API has nothing to be shaped by.

A future design should start from the reservation token and CQ routing, then
add `FixedFd::send_to(token)` and a receiver-side claim.

## Limitations and follow-ups

- No direct `accept`/`socket` (`file_index`) yet; sockets reach the table only
  by inserting an existing descriptor. A fixed TCP stream type would also need
  `getsockname`-style calls routed through `install`.
- `File`, `TcpStream`, and other wrappers still hold process descriptors only.
  Many of their paths make raw-fd syscalls and must not be given a slot index.
  Generalizing them requires auditing each such call.
- `FixedFd` covers positional/stream I/O, fixed-buffer I/O, sync, and
  send/recv. Vectored I/O, splice/tee, xattrs, fallocate, and multishot or
  buffer-ring receives are not wired up, though most opcodes accept fixed files
  through the same `with_fd_target!` path.
- `IORING_REGISTER_FILE_ALLOC_RANGE` with an empty range would make kernel
  auto-allocation (for example, from another ring's `MSG_RING`) fail outright.
  `io-uring` 0.7.15 does not expose it, so this hardening is not applied.
- No resizing, resource tags, or batched multi-descriptor `FilesUpdate`.
- No benchmark has been run. The expected win is the per-request
  `fdget`/`fdput` on hot descriptors; quantifying it needs a
  `norn-kv-bench compare` or a focused file-I/O pair under the repository's
  benchmarking methodology.
