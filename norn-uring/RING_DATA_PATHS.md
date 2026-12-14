# Ring Data Paths: ReadMulti, SendBundle, ReadvFixed, WritevFixed, RecvZc

Status: ReadMulti, SendBundle, ReadvFixed, and WritevFixed are implemented
with focused tests. RecvZc is not implemented; its blockers are listed below.
Kernel behavior was checked against Linux v6.18 `io_uring/{rw,net,kbuf,rsrc,zcrx}.c`
and exercised on Linux 6.18.

## Summary

| Opcode | API | Minimum kernel | Ownership model |
| --- | --- | --- | --- |
| `IORING_OP_READ_MULTISHOT` | `PipeReader::read_ring_multi(&RecvBufRing)` | 6.7 | Existing `RecvBufRing` publication tracker |
| `IORING_OP_SEND` + `IORING_RECVSEND_BUNDLE` | `TcpSocket::send_bundle(&SendBufRing)` | 6.10 (6.8 for `PBUF_STATUS`) | New `SendBufRing` with one exclusive sender |
| `IORING_OP_READV_FIXED` | `File::readv_fixed_at(FixedBuf<B>, &[Range], offset)` | 6.15 | Existing `FixedBuf` whole-slot lease |
| `IORING_OP_WRITEV_FIXED` | `File::writev_fixed_at(FixedBuf<B>, &[Range], offset)` | 6.15 | Existing `FixedBuf` whole-slot lease |
| `IORING_OP_RECV_ZC` | none | 6.15 | Blocked |

## ReadMulti

Kernel facts relied on (`io_read_mshot_prep`, `io_read_mshot`):

- buffer select is mandatory, and `addr` and `len` must be zero;
- the file must be pollable (`-EBADFD` otherwise);
- `-EAGAIN` recycles the buffer and re-arms by poll, so it never surfaces;
- end of file and errors are terminal, recycle the buffer, and carry no
  `IORING_CQE_F_BUFFER`;
- a positive result may be terminal (CQ overflow or multishot cleared) and
  still carries a selected buffer.

The operation reuses the receive-side machinery unchanged: each CQE's selected
buffer is claimed by the `RecvBufRing` publication tracker during `reap`, and
the multishot re-arm/ENOBUFS backpressure stream (moved from `net::socket` to
`bufring::stream` and generalized over its descriptor source) replaces
terminated reads only after their terminal CQE is consumed. The offset is
`-1`, so reads use the current position (pipes ignore it). The public stream
ends at the zero-byte, buffer-less EOF completion, like `TcpRecvRingMulti`.

Only `PipeReader` exposes it. Other pollable descriptors (eventfd, character
devices) can be wrapped with `PipeReader::from_uring_fd`; regular files fail
with a terminal `EBADFD`.

## ReadvFixed / WritevFixed

Kernel facts relied on (`io_prep_reg_iovec`, `io_import_reg_vec`,
`io_vec_fill_bvec`): every iovec must lie wholly inside the single registered
buffer named by `buf_index`; zero-length segments fail with `-EFAULT`; at most
`UIO_MAXIOV` (1024) segments.

The API keeps the v1 fixed-buffer rule that one `FixedBuf` owns its whole
slot. Segments are byte ranges relative to the selected view
(`FixedBuf::as_full_slice`), validated in `configure` so invalid input
completes synthetically with `InvalidInput` and the buffer is returned without
reaching the kernel. The iovec array lives inline (`SmallVec<[iovec; 4]>`) in
the pinned operation through the terminal CQE. Reads report the byte count and
leave the logical length unchanged because filled bytes need not form a
prefix; writes ignore the logical length. Completions larger than the
submitted total are rejected as `InvalidData`.

Limitation: under the v1 model, scatter/gather spans one slot. Spreading one
request across many separately leased frames of a large registered arena needs
the disjoint-lease design deferred in `REGISTERED_BUFFERS.md`.

## SendBundle

### Kernel facts relied on

- Bundles force `MSG_WAITALL` and `REQ_F_MULTISHOT` (`io_sendmsg_prep`). On
  stream sockets a short `sendmsg` is retried inside the same request, so a
  short result appears only when a later attempt fails; the kernel then reports
  the transmitted count (`done_io`) instead of the error.
- `io_buffers_select` commits every selected buffer at selection time
  (`REQ_F_BUFFERS_COMMIT | REQ_F_BL_NO_RECYCLE`). Selected but untransmitted
  payload is consumed.
- A CQE carries the byte count and the first selected BID only. The selected
  count is not reported.
- After a full bundle the request posts a `F_MORE` CQE and selects again, until
  the ring is empty (`REQ_F_BL_EMPTY`) or the transfer fails.
- With `sqe->len == 0` the kernel never rewrites ring entries: entry lengths are
  capped at `i32::MAX`, below its `max_len`.
- `IORING_REGISTER_PBUF_STATUS` (6.8) returns the kernel head of a ring.

### Ownership

`SendBufRing` owns registered storage through the same driver registry as
`RecvBufRing` (now type-erased: `Rc<dyn Any>` plus BGID). Buffers move through
three owners:

1. free list (ring);
2. `SendBuf` (application; exclusive, writable, `StableBuf`/`StableBufMut`, so
   it can also be a receive target before publication);
3. published queue (kernel may read). `publish` consumes the `SendBuf`, writes
   one entry, and release-stores the tail. At most `buf_cnt <= ring_entries`
   buffers are outstanding, so a write never touches the kernel-visible range.

Published buffers never return to the application. `reap` moves consumed
buffers back to the free list once the CQE proves the kernel is done reading.

### Accounting

Constructing a request claims the ring (`EBUSY` for a second request); the
claim lives in the operation and is dropped with it, after the terminal CQE or
when an unsubmitted request is dropped. Exclusivity makes the kernel head
attributable to one request.

Per CQE, if the reported BID is the queue front, buffers covering the byte
count are released. Transmitted buffers are a prefix of the selection, so this
never over-releases. Anything else marks the request uncertain: a partial final
buffer, a BID mismatch, an error or cancellation (which can follow selection
without `F_BUFFER`). `ENOBUFS` without a buffer is exact.

At the terminal CQE the kernel head is queried when the request is uncertain or
the local queue is non-empty. A successful terminal CQE implies the kernel saw
an empty ring, so leftover entries are either published concurrently or were
consumed without being transmitted (the boundary-aligned short case); the head
distinguishes them. The common full-send path issues no extra syscall. If the
query fails, or the head is ahead of the queue, the ring is quarantined:
remaining published buffers stay unavailable until unregistration, publication
and new sends fail, and the request reports `InvalidData`.

`SendBundleResult` reports `bytes_sent`, `buffers_released`, and
`bytes_released`. `bytes_released > bytes_sent` means released payload was not
transmitted and the stream has a gap. Progress accumulates across every CQE of
the request, including `F_MORE` bundles before a terminal error and buffers
released by the head check. A failed request resolves as `SendBundleError`,
which carries that progress, the `io::Error`, and whether the ring is
quarantined. A quarantine reports `InvalidData` with the terminal socket error,
if any, as its source. `From<SendBundleError> for io::Error` keeps `?` working
and discards the progress.

### Limitations

- TCP only. On datagram sockets a bundle is one datagram built from all
  selected buffers and is not retried; that is not a safe default.
- A send ring feeds one byte stream; the kernel selects from the ring head
  regardless of socket.
- No flags or length cap are exposed. A non-zero `len` lets the kernel rewrite
  ring entries.
- After an error, cancellation, or timeout the stream may have a gap. Buffers
  remaining published can only be discarded by dropping the ring.
- No asynchronous wait for a free `SendBuf`; `try_acquire` returns `None`.

## RecvZc: blocked

Exact blockers, from `io_register_zcrx_ifq`, `io_recvzc_prep`, and
`io_zcrx_queue_cqe` in v6.18:

1. **CQE format.** RecvZc posts 32-byte CQEs (`struct io_uring_zcrx_cqe` in the
   second half; `IORING_CQE_F_32`). Registration requires
   `IORING_SETUP_CQE32` or `IORING_SETUP_CQE_MIXED`. Norn's driver is typed on
   16-byte `io_uring::cqueue::Entry` (drain buffers, deferred queue, and
   `reap_operation`), and `CQEResult` carries only result and flags. io-uring
   0.7.15 has `cqueue::Entry32` but no `CQE_MIXED` support. Supporting RecvZc
   requires making the driver and `Operation::reap` carry the extra CQE payload.
2. **Ring setup.** Registration requires `IORING_SETUP_DEFER_TASKRUN` (hence
   single issuer). Norn neither requires nor validates it.
3. **Privilege.** `IORING_REGISTER_ZCRX_IFQ` requires `CAP_NET_ADMIN`.
4. **Hardware.** The target RX queue must support queue management and page-pool
   memory providers, with TCP header/data split and flow steering configured.
   This host has `r8169` and `igb`, which do not, and runs unprivileged, so no
   behavior could be exercised.
5. **Ownership.** Payload lives in a registered area. Each CQE names an area
   offset; the application returns it by writing `io_uring_zcrx_rqe` entries to
   a kernel-shared refill ring. A safe API needs an owned area buffer whose drop
   publishes a refill entry, plus quarantine on accounting errors like
   `RecvBufRing`.
6. **Lifetime.** v6.18 has no IFQ unregistration; IFQs and their areas are torn
   down at ring exit (`io_unregister_zcrx_ifqs`). The area and refill ring must
   be driver-owned and released only after the `IoUring`, like retained fixed
   buffers.

Recommended order: 32-byte CQE plumbing in the driver and `CQEResult`; an
`IfqRegistration` retained by the driver; an owned `ZcrxBuf` with refill-ring
return; then `TcpSocket::recv_zc` as a re-arming stream. Testing needs
privileged hardware or a netdevsim-style provider.

## Tests

- `norn-uring/src/bufring/send.rs`: accounting unit tests (exact, partial,
  boundary-aligned short, racing publication, wraparound, `ENOBUFS`,
  quarantine) and request results (progress kept across intermediate
  successes and a terminal error, ordinary errors, quarantine with and
  without a socket error).
- `norn-uring/tests/send_bundle.rs`: ordering, reuse, `ENOBUFS`, `EBUSY` and
  claim release, publication errors, receive-then-forward, more than 256
  buffers through a 4 KiB send buffer with racing publication, `EPIPE`
  recovery through the kernel head with released progress on the error,
  cancellation, and driver mismatch.
- `norn-uring/tests/file.rs`: fixed vectored scatter/gather, validation without
  submission, slot retention, driver mismatch; pipe ReadMulti EOF, buffer
  splitting, ENOBUFS backpressure, and `EBADFD` on regular files.
