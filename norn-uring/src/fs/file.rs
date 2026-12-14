use futures_core::Stream;
use io_uring::types::FsyncFlags;
use io_uring::{opcode, types};
use smallvec::SmallVec;
use std::io;
use std::ops::Range;
use std::os::fd::{FromRawFd, IntoRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

use crate::buf::{set_init_checked, StableBuf, StableBufMut};
use crate::bufring::stream::{RingReceive, RingRecvCompletion, RingRecvStream};
use crate::bufring::{BufRingBuf, RecvBufRing};
use crate::fd::{NornFd, UringFd};
use crate::fixedbuf::FixedBuf;
use crate::fs::opts;
use crate::operation::{CQEResult, Multishot, Op, Operation, Singleshot};

/// A reference to an open file on the filesystem.
pub struct File {
    fd: UringFd,
}

/// The read end of a pipe.
pub struct PipeReader {
    fd: UringFd,
}

/// The write end of a pipe.
pub struct PipeWriter {
    fd: UringFd,
}

pin_project_lite::pin_project! {
    /// A stream of buffers filled by a multishot pipe read.
    ///
    /// The stream ends when every writer has closed the pipe.
    ///
    /// Buffer exhaustion is absorbed as backpressure: reading waits for a
    /// buffer return and re-arms without yielding ENOBUFS or discarding queued
    /// data. Drop held buffers to allow progress. Ring quarantine yields a
    /// terminal error; driver shutdown ends a stream waiting for buffers. Other
    /// read errors remain terminal.
    pub struct PipeReadRingMulti {
        #[pin]
        inner: Option<RingRecvStream<ReadRingMulti>>,
    }
}

impl std::fmt::Debug for PipeReadRingMulti {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PipeReadRingMulti")
            .field("done", &self.inner.is_none())
            .finish()
    }
}

impl Stream for PipeReadRingMulti {
    type Item = io::Result<BufRingBuf>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();
        let Some(inner) = this.inner.as_mut().as_pin_mut() else {
            return Poll::Ready(None);
        };
        match ready!(inner.poll_next(cx)) {
            // A zero-byte read selects no buffer and reports end of file.
            Some(Ok(buffer)) if buffer.capacity() == 0 => {
                this.inner.set(None);
                Poll::Ready(None)
            }
            item @ Some(_) => Poll::Ready(item),
            None => {
                this.inner.set(None);
                Poll::Ready(None)
            }
        }
    }
}

impl std::fmt::Debug for File {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("File").finish()
    }
}

impl std::fmt::Debug for PipeReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PipeReader").finish()
    }
}

impl std::fmt::Debug for PipeWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PipeWriter").finish()
    }
}

/// Create a nonblocking pipe.
///
/// # Errors
///
/// Returns an error if the operating system cannot create the pipe.
///
/// # Panics
///
/// Panics if called outside an active [`Driver`](crate::Driver) context.
pub fn pipe() -> io::Result<(PipeReader, PipeWriter)> {
    let handle = crate::Handle::current();
    let mut fds: [RawFd; 2] = [0; 2];
    let res = unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) };
    if res != 0 {
        return Err(io::Error::last_os_error());
    }

    let read = PipeReader {
        fd: UringFd::from_fd_on(fds[0], handle.clone()),
    };
    let write = PipeWriter {
        fd: UringFd::from_fd_on(fds[1], handle),
    };
    Ok((read, write))
}

impl File {
    /// Open a file with the specified options at the provided
    /// path.
    pub(crate) async fn open_with_options<P: AsRef<Path>>(
        path: P,
        opts: opts::OpenOptions,
    ) -> io::Result<Self> {
        let access_mode = opts.get_access_mode()?;
        let creation_mode = opts.get_creation_mode()?;
        let open = Open::new(path.as_ref(), access_mode, creation_mode, opts.mode)?;
        let handle = crate::Handle::current();
        let fd = handle.submit(open).await?;
        Ok(Self {
            fd: UringFd::from_inner(fd),
        })
    }

    /// Open a file in read-only mode at the provided path.
    ///
    /// # Errors
    ///
    /// Returns an error if the path is invalid or the kernel cannot open the file.
    ///
    /// # Panics
    ///
    /// Panics if called outside an active [`Driver`](crate::Driver) context.
    pub async fn open<P: AsRef<Path>>(path: P) -> io::Result<Self> {
        let mut opts = opts::OpenOptions::new();
        opts.read(true).open(path).await
    }

    /// Returns a new [`opts::OpenOptions`] object which can be used to open a file.
    pub fn with_options() -> opts::OpenOptions {
        opts::OpenOptions::new()
    }

    /// Return the underlying driver-bound descriptor.
    pub fn as_uring_fd(&self) -> &UringFd {
        &self.fd
    }

    /// Consume this file wrapper and return its driver-bound descriptor.
    pub fn into_uring_fd(self) -> UringFd {
        self.fd
    }

    /// Wrap a driver-bound descriptor as a file.
    ///
    /// The kernel validates whether the descriptor supports each requested
    /// filesystem operation.
    pub fn from_uring_fd(fd: UringFd) -> Self {
        Self { fd }
    }

    /// Read bytes from the file into the specified buffer.
    ///
    /// The read will start at the provided offset.
    pub fn read_at<B>(
        &self,
        buf: B,
        offset: u64,
    ) -> impl crate::Request<Output = (io::Result<usize>, B)>
    where
        B: StableBufMut + 'static,
    {
        let read = ReadAt::new(self.fd.lease(), buf, offset);
        self.fd.submit(read)
    }

    /// Write the specified buffer to the file.
    ///
    /// The write will start at the provided offset.
    pub fn write_at<B>(
        &self,
        buf: B,
        offset: u64,
    ) -> impl crate::Request<Output = (io::Result<usize>, B)>
    where
        B: StableBuf + 'static,
    {
        let write = WriteAt::new(self.fd.lease(), buf, offset);
        self.fd.submit(write)
    }

    /// Read bytes into a registered fixed buffer.
    ///
    /// The read starts at `offset` and may fill the buffer's entire selected
    /// capacity. The operation returns ownership of the buffer with its result.
    ///
    /// # Panics
    ///
    /// Panics when the fixed buffer was registered with another driver.
    #[track_caller]
    pub fn read_fixed_at<B>(
        &self,
        buf: FixedBuf<B>,
        offset: u64,
    ) -> impl crate::Request<Output = (io::Result<usize>, FixedBuf<B>)>
    where
        B: 'static,
    {
        assert!(
            buf.same_driver(self.fd.handle()),
            "fixed buffer and file must target the same driver"
        );
        let read = ReadFixedAt::new(self.fd.lease(), buf, offset);
        self.fd.submit(read)
    }

    /// Write a registered fixed buffer's logical payload.
    ///
    /// The write starts at `offset` and returns ownership of the buffer with
    /// its result.
    ///
    /// Short writes can be retried by calling [`FixedBuf::consume`] on the
    /// returned buffer and advancing `offset` by the completed byte count.
    ///
    /// # Panics
    ///
    /// Panics when the fixed buffer was registered with another driver.
    #[track_caller]
    pub fn write_fixed_at<B>(
        &self,
        buf: FixedBuf<B>,
        offset: u64,
    ) -> impl crate::Request<Output = (io::Result<usize>, FixedBuf<B>)>
    where
        B: 'static,
    {
        assert!(
            buf.same_driver(self.fd.handle()),
            "fixed buffer and file must target the same driver"
        );
        let write = WriteFixedAt::new(self.fd.lease(), buf, offset);
        self.fd.submit(write)
    }

    /// Read bytes into several segments of one registered fixed buffer.
    ///
    /// Each segment is a non-empty byte range relative to the buffer's
    /// selected range, as exposed by [`FixedBuf::as_full_slice`]. The read
    /// starts at `offset` and fills the segments in order. Overlapping segments
    /// are permitted; later bytes overwrite earlier ones.
    ///
    /// Unlike [`File::read_fixed_at`], this does not change the buffer's
    /// logical length because the filled bytes need not form a prefix. The
    /// operation returns ownership of the buffer with the number of bytes read.
    /// Requires Linux 6.15 or newer; earlier kernels report `EINVAL`.
    ///
    /// # Errors
    ///
    /// The request resolves with [`io::ErrorKind::InvalidInput`], without
    /// being submitted, when `segments` is empty, contains more than 1024
    /// segments, or contains an empty or out-of-range segment.
    ///
    /// # Panics
    ///
    /// Panics when the fixed buffer was registered with another driver.
    #[track_caller]
    pub fn readv_fixed_at<B>(
        &self,
        buf: FixedBuf<B>,
        segments: &[Range<usize>],
        offset: u64,
    ) -> impl crate::Request<Output = (io::Result<usize>, FixedBuf<B>)>
    where
        B: 'static,
    {
        assert!(
            buf.same_driver(self.fd.handle()),
            "fixed buffer and file must target the same driver"
        );
        let read = VectoredFixedAt::<B, false>::new(self.fd.lease(), buf, segments, offset);
        self.fd.submit(read)
    }

    /// Write bytes gathered from several segments of one registered fixed
    /// buffer.
    ///
    /// Each segment is a non-empty byte range relative to the buffer's
    /// selected range, as exposed by [`FixedBuf::as_full_slice`]. The write
    /// starts at `offset` and consumes the segments in order; segments may
    /// overlap. The buffer's logical length is not used. The operation
    /// returns ownership of the buffer with the number of bytes written.
    /// Requires Linux 6.15 or newer; earlier kernels report `EINVAL`.
    ///
    /// # Errors
    ///
    /// The request resolves with [`io::ErrorKind::InvalidInput`], without
    /// being submitted, when `segments` is empty, contains more than 1024
    /// segments, or contains an empty or out-of-range segment.
    ///
    /// # Panics
    ///
    /// Panics when the fixed buffer was registered with another driver.
    #[track_caller]
    pub fn writev_fixed_at<B>(
        &self,
        buf: FixedBuf<B>,
        segments: &[Range<usize>],
        offset: u64,
    ) -> impl crate::Request<Output = (io::Result<usize>, FixedBuf<B>)>
    where
        B: 'static,
    {
        assert!(
            buf.same_driver(self.fd.handle()),
            "fixed buffer and file must target the same driver"
        );
        let write = VectoredFixedAt::<B, true>::new(self.fd.lease(), buf, segments, offset);
        self.fd.submit(write)
    }

    /// Read bytes from the file into a set of buffers.
    ///
    /// The read starts at the provided offset and fills each buffer in order.
    pub async fn readv_at<B>(&self, bufs: Vec<B>, offset: u64) -> (io::Result<usize>, Vec<B>)
    where
        B: StableBufMut + 'static,
    {
        let read = ReadVectoredAt::new(self.fd.lease(), bufs, offset);
        self.fd.submit(read).await
    }

    /// Write bytes from a set of buffers to the file.
    ///
    /// The write starts at the provided offset and consumes each buffer in order.
    pub async fn writev_at<B>(&self, bufs: Vec<B>, offset: u64) -> (io::Result<usize>, Vec<B>)
    where
        B: StableBuf + 'static,
    {
        let write = WriteVectoredAt::new(self.fd.lease(), bufs, offset);
        self.fd.submit(write).await
    }

    /// Sync the file and metadata to disk.
    pub fn sync(&self) -> impl crate::Request<Output = io::Result<()>> {
        let flags = FsyncFlags::empty();
        let sync = Sync::new(self.fd.lease(), flags);
        self.fd.submit(sync)
    }

    /// Sync only the data in the file to disk.
    pub fn datasync(&self) -> impl crate::Request<Output = io::Result<()>> {
        let flags = FsyncFlags::DATASYNC;
        let sync = Sync::new(self.fd.lease(), flags);
        self.fd.submit(sync)
    }

    /// Sync a range of the file.
    pub fn sync_range(
        &self,
        offset: u64,
        len: u32,
        flags: u32,
    ) -> impl crate::Request<Output = io::Result<()>> {
        let sync = SyncRange::new(self.fd.lease(), offset, len, flags);
        self.fd.submit(sync)
    }

    /// Call `fallocate` on the file.
    pub fn fallocate(
        &self,
        offset: u64,
        len: u64,
        mode: i32,
    ) -> impl crate::Request<Output = io::Result<()>> {
        let fallocate = Fallocate::new(self.fd.lease(), offset, len, mode);
        self.fd.submit(fallocate)
    }

    /// Truncate or extend the underlying file, updating the file length.
    ///
    /// # Errors
    ///
    /// Returns an error if the kernel cannot change the file length.
    pub async fn set_len(&self, len: u64) -> io::Result<()> {
        let truncate = Truncate::new(self.fd.lease(), len);
        self.fd.submit(truncate).await
    }

    /// Allocate additional space in the file without changing the file length metadata.
    ///
    /// This is akin to fallocate with `FALLOC_FL_ZERO_RANGE` and `FALLOC_FL_KEEP_SIZE` set.
    pub fn allocate(&self, offset: u64, len: u64) -> impl crate::Request<Output = io::Result<()>> {
        self.fallocate(
            offset,
            len,
            libc::FALLOC_FL_ZERO_RANGE | libc::FALLOC_FL_KEEP_SIZE,
        )
    }
    /// Punches a hole in the file at the specified offset range.
    ///
    /// This can be used to discard portions of a file to save space. The file size will not be
    /// changed.
    pub fn discard(&self, offset: u64, len: u64) -> impl crate::Request<Output = io::Result<()>> {
        self.fallocate(
            offset,
            len,
            libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
        )
    }

    /// Provide access pattern advice for the file.
    ///
    /// This maps to `posix_fadvise(2)`.
    ///
    /// # Errors
    ///
    /// Returns an error if `len` cannot be represented by `off_t` or the
    /// kernel rejects the advice.
    pub async fn advise(&self, offset: u64, len: u64, advice: i32) -> io::Result<()> {
        let len = u64_to_off_t(len, "fadvise length")?;
        let op = Advise::new(self.fd.lease(), offset, len, advice);
        self.fd.submit(op).await
    }

    /// Read an extended attribute from this file into the provided buffer.
    ///
    /// On success, returns the attribute size. When the buffer has zero
    /// capacity, this performs a size query and leaves the buffer unchanged.
    pub async fn get_xattr<N, B>(&self, name: N, buf: B) -> (io::Result<usize>, B)
    where
        N: AsRef<[u8]>,
        B: StableBufMut + 'static,
    {
        let op = match FileGetXattr::new(self.fd.lease(), name.as_ref(), buf) {
            Ok(op) => op,
            Err((err, buf)) => return (Err(err), buf),
        };
        self.fd.submit(op).await
    }

    /// Set an extended attribute on this file from the provided buffer.
    pub async fn set_xattr<N, B>(&self, name: N, value: B, flags: i32) -> (io::Result<()>, B)
    where
        N: AsRef<[u8]>,
        B: StableBuf + 'static,
    {
        let op = match FileSetXattr::new(self.fd.lease(), name.as_ref(), value, flags) {
            Ok(op) => op,
            Err((err, value)) => return (Err(err), value),
        };
        self.fd.submit(op).await
    }

    /// Splice bytes from this file into the provided pipe.
    ///
    /// # Errors
    ///
    /// Returns an error if the splice operation fails.
    pub async fn splice_to_pipe(
        &self,
        dst: &PipeWriter,
        src_offset: Option<u64>,
        len: u32,
        flags: u32,
    ) -> io::Result<usize> {
        let splice = SpliceOp::new(
            self.fd.lease(),
            option_offset_to_i64(src_offset)?,
            dst.fd.lease(),
            -1,
            len,
            flags,
        );
        self.fd.submit(splice).await
    }

    /// Splice bytes from the provided pipe into this file.
    ///
    /// # Errors
    ///
    /// Returns an error if the splice operation fails.
    pub async fn splice_from_pipe(
        &self,
        src: &PipeReader,
        dst_offset: Option<u64>,
        len: u32,
        flags: u32,
    ) -> io::Result<usize> {
        let splice = SpliceOp::new(
            src.fd.lease(),
            -1,
            self.fd.lease(),
            option_offset_to_i64(dst_offset)?,
            len,
            flags,
        );
        self.fd.submit(splice).await
    }

    /// Close the file.
    ///
    /// Returns [`io::ErrorKind::WouldBlock`] if another owner or operation still
    /// retains the descriptor. Prepared operations are not submitted or cancelled
    /// by this call; queued, submitted, and completed-but-unconsumed operations
    /// continue retaining the descriptor until they are dropped or consumed. If
    /// close is rejected, dropping the last owner still closes the descriptor.
    ///
    /// # Errors
    ///
    /// Returns [`io::ErrorKind::WouldBlock`] while another owner or operation
    /// retains the descriptor, or another I/O error if close fails.
    pub async fn close(self) -> io::Result<()> {
        self.fd.close().await
    }
}

impl PipeReader {
    /// Return the underlying driver-bound descriptor.
    pub fn as_uring_fd(&self) -> &UringFd {
        &self.fd
    }

    /// Consume this pipe end and return its driver-bound descriptor.
    pub fn into_uring_fd(self) -> UringFd {
        self.fd
    }

    /// Wrap a driver-bound descriptor as the read end of a pipe.
    ///
    /// The kernel validates whether the descriptor supports each requested
    /// pipe operation.
    pub fn from_uring_fd(fd: UringFd) -> Self {
        Self { fd }
    }

    /// Splice bytes from this pipe into the provided file.
    ///
    /// # Errors
    ///
    /// Returns an error if the splice operation fails.
    pub async fn splice_to(
        &self,
        dst: &File,
        dst_offset: Option<u64>,
        len: u32,
        flags: u32,
    ) -> io::Result<usize> {
        let splice = SpliceOp::new(
            self.fd.lease(),
            -1,
            dst.fd.lease(),
            option_offset_to_i64(dst_offset)?,
            len,
            flags,
        );
        self.fd.submit(splice).await
    }

    /// Read data using a multishot read operation and a provided buffer ring.
    ///
    /// Each item owns one selected ring buffer containing the bytes from one
    /// read. Reads are sequential: one multishot read is armed at a time, and a
    /// terminated read is replaced only after its terminal completion has been
    /// consumed. Requires Linux 6.7 or newer.
    ///
    /// The kernel requires a pollable descriptor. Wrapping a regular file with
    /// [`PipeReader::from_uring_fd`] yields a terminal `EBADFD` error.
    ///
    /// # Panics
    ///
    /// Panics when the buffer ring was registered with another driver.
    #[track_caller]
    pub fn read_ring_multi(&self, ring: &RecvBufRing) -> PipeReadRingMulti {
        assert!(
            ring.same_driver(self.fd.handle()),
            "buffer ring and pipe must target the same driver"
        );
        PipeReadRingMulti {
            inner: Some(RingRecvStream::new(self.fd.clone_internal(), ring, 0)),
        }
    }

    /// Duplicate bytes from this pipe into another pipe without consuming them.
    ///
    /// # Errors
    ///
    /// Returns an error if the tee operation fails.
    pub async fn tee_to(&self, dst: &PipeWriter, len: u32, flags: u32) -> io::Result<usize> {
        let tee = TeeOp::new(self.fd.lease(), dst.fd.lease(), len, flags);
        self.fd.submit(tee).await
    }

    /// Close the pipe read end.
    ///
    /// Returns [`io::ErrorKind::WouldBlock`] if another owner or operation still
    /// retains the descriptor. Prepared operations are not submitted or cancelled
    /// by this call; queued, submitted, and completed-but-unconsumed operations
    /// continue retaining the descriptor until they are dropped or consumed. If
    /// close is rejected, dropping the last owner still closes the descriptor.
    ///
    /// # Errors
    ///
    /// Returns [`io::ErrorKind::WouldBlock`] while another owner or operation
    /// retains the descriptor, or another I/O error if close fails.
    pub async fn close(self) -> io::Result<()> {
        self.fd.close().await
    }
}

impl PipeWriter {
    /// Return the underlying driver-bound descriptor.
    pub fn as_uring_fd(&self) -> &UringFd {
        &self.fd
    }

    /// Consume this pipe end and return its driver-bound descriptor.
    pub fn into_uring_fd(self) -> UringFd {
        self.fd
    }

    /// Wrap a driver-bound descriptor as the write end of a pipe.
    ///
    /// The kernel validates whether the descriptor supports each requested
    /// pipe operation.
    pub fn from_uring_fd(fd: UringFd) -> Self {
        Self { fd }
    }

    /// Splice bytes from the provided file into this pipe.
    ///
    /// # Errors
    ///
    /// Returns an error if the splice operation fails.
    pub async fn splice_from(
        &self,
        src: &File,
        src_offset: Option<u64>,
        len: u32,
        flags: u32,
    ) -> io::Result<usize> {
        let splice = SpliceOp::new(
            src.fd.lease(),
            option_offset_to_i64(src_offset)?,
            self.fd.lease(),
            -1,
            len,
            flags,
        );
        self.fd.submit(splice).await
    }

    /// Close the pipe write end.
    ///
    /// Returns [`io::ErrorKind::WouldBlock`] if another owner or operation still
    /// retains the descriptor. Prepared operations are not submitted or cancelled
    /// by this call; queued, submitted, and completed-but-unconsumed operations
    /// continue retaining the descriptor until they are dropped or consumed. If
    /// close is rejected, dropping the last owner still closes the descriptor.
    ///
    /// # Errors
    ///
    /// Returns [`io::ErrorKind::WouldBlock`] while another owner or operation
    /// retains the descriptor, or another I/O error if close fails.
    pub async fn close(self) -> io::Result<()> {
        self.fd.close().await
    }
}

struct Open {
    path: std::ffi::CString,
    how: types::OpenHow,
}

impl Open {
    fn new(path: &Path, access_mode: i32, creation_mode: i32, mode: u32) -> io::Result<Self> {
        let path = std::ffi::CString::new(path.as_os_str().as_bytes())?;
        let flags = access_mode | creation_mode | libc::O_CLOEXEC;
        let mut how = types::OpenHow::new().flags(flags as u64);
        if creation_mode & libc::O_CREAT != 0 {
            how = how.mode(mode as u64);
        }
        Ok(Self { path, how })
    }
}

// Safety: the owned CString and inline `OpenHow` keep both SQE pointers valid;
// a successful CQE is converted into an owned descriptor before it is queued.
unsafe impl Operation for Open {
    type Completion = io::Result<OwnedFd>;

    fn configure(&mut self) -> io::Result<io_uring::squeue::Entry> {
        let this = self;
        let ptr = this.path.as_ptr();
        Ok(opcode::OpenAt2::new(types::Fd(libc::AT_FDCWD), ptr, &this.how).build())
    }

    unsafe fn reap(&mut self, result: CQEResult) -> Self::Completion {
        let fd = result.into_result()?;
        // Safety: a successful `OpenAt2` CQE transfers ownership of a newly opened file descriptor.
        Ok(unsafe { OwnedFd::from_raw_fd(fd as RawFd) })
    }
}

impl Singleshot for Open {
    type Output = io::Result<NornFd>;

    fn complete(self, result: Self::Completion) -> Self::Output {
        Ok(NornFd::from_fd(result?.into_raw_fd()))
    }
}

fn bytes_to_cstring(bytes: &[u8], what: &'static str) -> io::Result<std::ffi::CString> {
    std::ffi::CString::new(bytes).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{what} contains an interior NUL byte"),
        )
    })
}

fn usize_to_u32(len: usize, what: &'static str) -> io::Result<u32> {
    u32::try_from(len).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{what} exceeds u32::MAX"),
        )
    })
}

fn u64_to_off_t(len: u64, what: &'static str) -> io::Result<libc::off_t> {
    libc::off_t::try_from(len).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{what} exceeds off_t::MAX"),
        )
    })
}

#[derive(Debug)]
struct ReadAt<B> {
    fd: NornFd,
    buf: B,
    offset: u64,
    submitted_len: usize,
}

impl<B> ReadAt<B>
where
    B: StableBufMut,
{
    fn new(fd: NornFd, buf: B, offset: u64) -> Self {
        let submitted_len = buf.bytes_remaining();
        Self {
            fd,
            buf,
            offset,
            submitted_len,
        }
    }
}

// Safety: `NornFd` retains the descriptor and the owned `StableBufMut` keeps
// the writable region stable and exclusive through the terminal CQE.
unsafe impl<B> Operation for ReadAt<B>
where
    B: StableBufMut,
{
    type Completion = CQEResult;

    fn configure(&mut self) -> io::Result<io_uring::squeue::Entry> {
        let len = usize_to_u32(self.submitted_len, "read buffer length")?;
        let buf = self.buf.stable_ptr_mut();
        Ok(opcode::Read::new(self.fd.fd(), buf, len)
            .offset(self.offset)
            .build())
    }

    unsafe fn reap(&mut self, result: CQEResult) -> Self::Completion {
        result
    }
}

impl<B> Singleshot for ReadAt<B>
where
    B: StableBufMut,
{
    type Output = (io::Result<usize>, B);

    fn complete(mut self, result: CQEResult) -> Self::Output {
        match result.result {
            Ok(n) => {
                let n = n as usize;
                let result =
                    set_init_checked(&mut self.buf, self.submitted_len, n, "read").map(|()| n);
                (result, self.buf)
            }
            Err(err) => {
                let buf = self.buf;
                (Err(err), buf)
            }
        }
    }
}

#[derive(Debug)]
struct ReadFixedAt<B: 'static> {
    fd: NornFd,
    buf: FixedBuf<B>,
    offset: u64,
}

impl<B: 'static> ReadFixedAt<B> {
    fn new(fd: NornFd, buf: FixedBuf<B>, offset: u64) -> Self {
        Self { fd, buf, offset }
    }
}

// Safety: `FixedBuf` owns the registered slot until the terminal CQE and the
// same-driver check is performed before this operation is constructed.
unsafe impl<B: 'static> Operation for ReadFixedAt<B> {
    type Completion = CQEResult;

    fn configure(&mut self) -> io::Result<io_uring::squeue::Entry> {
        let ptr = self.buf.fixed_ptr_mut();
        let len = self.buf.read_capacity_u32();
        let index = self.buf.kernel_index();
        Ok(opcode::ReadFixed::new(self.fd.fd(), ptr, len, index)
            .offset(self.offset)
            .build())
    }

    unsafe fn reap(&mut self, result: CQEResult) -> Self::Completion {
        result
    }
}

impl<B: 'static> Singleshot for ReadFixedAt<B> {
    type Output = (io::Result<usize>, FixedBuf<B>);

    fn complete(mut self, result: CQEResult) -> Self::Output {
        match result.result {
            Ok(n) => {
                let n = n as usize;
                match self.buf.set_len_after_read(n) {
                    Ok(()) => (Ok(n), self.buf),
                    Err(err) => (Err(err), self.buf),
                }
            }
            Err(err) => (Err(err), self.buf),
        }
    }
}

struct WriteAt<B> {
    fd: NornFd,
    buf: B,
    offset: u64,
}

impl<B> WriteAt<B> {
    fn new(fd: NornFd, buf: B, offset: u64) -> Self {
        Self { fd, buf, offset }
    }
}

// Safety: `NornFd` retains the descriptor and the owned `StableBuf` keeps its
// initialized bytes stable through every kernel read.
unsafe impl<B> Operation for WriteAt<B>
where
    B: StableBuf,
{
    type Completion = CQEResult;

    fn configure(&mut self) -> io::Result<io_uring::squeue::Entry> {
        let len = usize_to_u32(self.buf.bytes_init(), "write buffer length")?;
        let buf = self.buf.stable_ptr();
        Ok(opcode::Write::new(self.fd.fd(), buf, len)
            .offset(self.offset)
            .build())
    }

    unsafe fn reap(&mut self, result: CQEResult) -> Self::Completion {
        result
    }
}

impl<B> Singleshot for WriteAt<B>
where
    B: StableBuf,
{
    type Output = (io::Result<usize>, B);

    fn complete(self, result: CQEResult) -> Self::Output {
        match result.result {
            Ok(n) => (Ok(n as usize), self.buf),
            Err(err) => (Err(err), self.buf),
        }
    }
}

pub(crate) struct ReadRingMulti {
    fd: NornFd,
    ring: RecvBufRing,
}

// Safety: `NornFd` and `RecvBufRing` retain the descriptor and registered
// group through the multishot terminal CQE. The SQE references no other
// memory, and each selected buffer is held by an owned completion until it is
// yielded or dropped.
unsafe impl Operation for ReadRingMulti {
    type Completion = RingRecvCompletion<BufRingBuf>;

    fn configure(&mut self) -> io::Result<io_uring::squeue::Entry> {
        self.ring.ensure_accepting_receives()?;
        // The kernel requires a zero length so each read uses the whole
        // selected buffer. Offset -1 reads from the current position.
        Ok(opcode::ReadMulti::new(self.fd.fd(), 0, self.ring.bgid())
            .offset(u64::MAX)
            .build())
    }

    unsafe fn reap(&mut self, result: CQEResult) -> Self::Completion {
        let (result, flags) = result.into_parts();
        RingRecvCompletion {
            result: result.and_then(|n| self.ring.get_buf_or_empty(n, flags)),
            terminal: !io_uring::cqueue::more(flags),
        }
    }
}

impl Multishot for ReadRingMulti {
    type Item = RingRecvCompletion<BufRingBuf>;

    fn update(&mut self, completion: Self::Completion) -> Self::Item {
        completion
    }

    fn complete(self, completion: Self::Completion) -> Option<Self::Item> {
        Some(completion)
    }
}

impl RingReceive for ReadRingMulti {
    type Buffer = BufRingBuf;
    type Source = UringFd;

    fn receive(fd: &UringFd, ring: &RecvBufRing, _flags: i32) -> Op<Self> {
        fd.submit(ReadRingMulti {
            fd: fd.lease(),
            ring: ring.clone(),
        })
    }
}

#[derive(Debug)]
struct WriteFixedAt<B: 'static> {
    fd: NornFd,
    buf: FixedBuf<B>,
    offset: u64,
}

impl<B: 'static> WriteFixedAt<B> {
    fn new(fd: NornFd, buf: FixedBuf<B>, offset: u64) -> Self {
        Self { fd, buf, offset }
    }
}

// Safety: `FixedBuf` owns the initialized registered payload until the
// terminal CQE and the same-driver check happens before construction.
unsafe impl<B: 'static> Operation for WriteFixedAt<B> {
    type Completion = CQEResult;

    fn configure(&mut self) -> io::Result<io_uring::squeue::Entry> {
        let ptr = self.buf.fixed_ptr();
        let len = self.buf.write_len_u32();
        let index = self.buf.kernel_index();
        Ok(opcode::WriteFixed::new(self.fd.fd(), ptr, len, index)
            .offset(self.offset)
            .build())
    }

    unsafe fn reap(&mut self, result: CQEResult) -> Self::Completion {
        result
    }
}

impl<B: 'static> Singleshot for WriteFixedAt<B> {
    type Output = (io::Result<usize>, FixedBuf<B>);

    fn complete(self, result: CQEResult) -> Self::Output {
        match result.result {
            Ok(n) => (Ok(n as usize), self.buf),
            Err(err) => (Err(err), self.buf),
        }
    }
}

/// The kernel's `UIO_MAXIOV` limit on one vectored request.
const MAX_FIXED_SEGMENTS: usize = 1024;

struct VectoredFixedAt<B: 'static, const WRITE: bool> {
    fd: NornFd,
    buf: FixedBuf<B>,
    segments: SmallVec<[Range<usize>; 4]>,
    iovecs: SmallVec<[libc::iovec; 4]>,
    offset: u64,
}

impl<B: 'static, const WRITE: bool> VectoredFixedAt<B, WRITE> {
    fn new(fd: NornFd, buf: FixedBuf<B>, segments: &[Range<usize>], offset: u64) -> Self {
        Self {
            fd,
            buf,
            segments: segments.iter().cloned().collect(),
            iovecs: SmallVec::new(),
            offset,
        }
    }

    fn validate_segments(&self) -> io::Result<()> {
        if self.segments.is_empty() || self.segments.len() > MAX_FIXED_SEGMENTS {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "fixed vectored I/O requires 1 to {MAX_FIXED_SEGMENTS} segments, got {}",
                    self.segments.len()
                ),
            ));
        }
        let capacity = self.buf.capacity();
        for segment in &self.segments {
            if segment.start >= segment.end || segment.end > capacity {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "fixed vectored I/O segment {segment:?} is empty or exceeds the selected capacity {capacity}"
                    ),
                ));
            }
        }
        Ok(())
    }

    fn submitted_len(&self) -> usize {
        self.iovecs.iter().map(|iovec| iovec.iov_len).sum()
    }
}

// Safety: `FixedBuf` owns its whole registered slot until the terminal CQE,
// and the same-driver check happens before construction. Every segment is
// validated to lie within the selected view, so the operation-owned iovecs
// name only memory in the slot identified by `kernel_index`.
unsafe impl<B: 'static, const WRITE: bool> Operation for VectoredFixedAt<B, WRITE> {
    type Completion = CQEResult;

    fn configure(&mut self) -> io::Result<io_uring::squeue::Entry> {
        self.validate_segments()?;
        let base = if WRITE {
            self.buf.fixed_ptr().cast_mut()
        } else {
            self.buf.fixed_ptr_mut()
        };
        self.iovecs.clear();
        for segment in &self.segments {
            self.iovecs.push(libc::iovec {
                // Safety: validation keeps the segment within the selected view.
                iov_base: unsafe { base.add(segment.start) }.cast(),
                iov_len: segment.end - segment.start,
            });
        }
        let ptr = self.iovecs.as_ptr();
        let len = self.iovecs.len() as u32;
        let index = self.buf.kernel_index();
        Ok(if WRITE {
            opcode::WritevFixed::new(self.fd.fd(), ptr, len, index)
                .offset(self.offset)
                .build()
        } else {
            opcode::ReadvFixed::new(self.fd.fd(), ptr, len, index)
                .offset(self.offset)
                .build()
        })
    }

    unsafe fn reap(&mut self, result: CQEResult) -> Self::Completion {
        result
    }
}

impl<B: 'static, const WRITE: bool> Singleshot for VectoredFixedAt<B, WRITE> {
    type Output = (io::Result<usize>, FixedBuf<B>);

    fn complete(self, result: CQEResult) -> Self::Output {
        let submitted_len = self.submitted_len();
        match result.result {
            Ok(n) if n as usize > submitted_len => (
                Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "kernel reported {n} bytes for fixed vectored I/O of {submitted_len} bytes"
                    ),
                )),
                self.buf,
            ),
            Ok(n) => (Ok(n as usize), self.buf),
            Err(err) => (Err(err), self.buf),
        }
    }
}

struct ReadVectoredAt<B> {
    fd: NornFd,
    bufs: Vec<B>,
    iovecs: Vec<libc::iovec>,
    offset: u64,
}

impl<B> ReadVectoredAt<B> {
    fn new(fd: NornFd, bufs: Vec<B>, offset: u64) -> Self {
        Self {
            fd,
            bufs,
            iovecs: Vec::new(),
            offset,
        }
    }
}

// Safety: every owned `StableBufMut` remains live and exclusive, and the
// operation-owned iovec array is built only after the operation is pinned.
unsafe impl<B> Operation for ReadVectoredAt<B>
where
    B: StableBufMut,
{
    type Completion = CQEResult;

    fn configure(&mut self) -> io::Result<io_uring::squeue::Entry> {
        let this = self;
        this.iovecs.clear();
        this.iovecs.reserve(this.bufs.len());
        for buf in &mut this.bufs {
            this.iovecs.push(libc::iovec {
                iov_base: buf.stable_ptr_mut() as *mut libc::c_void,
                iov_len: buf.bytes_remaining(),
            });
        }

        let ptr = this.iovecs.as_ptr();
        let len = this.iovecs.len() as u32;
        Ok(opcode::Readv::new(this.fd.fd(), ptr, len)
            .offset(this.offset)
            .build())
    }

    unsafe fn reap(&mut self, result: CQEResult) -> Self::Completion {
        result
    }
}

impl<B> Singleshot for ReadVectoredAt<B>
where
    B: StableBufMut,
{
    type Output = (io::Result<usize>, Vec<B>);

    fn complete(mut self, result: CQEResult) -> Self::Output {
        match result.result {
            Ok(n) => {
                let mut remaining = n as usize;
                let submitted_len = self
                    .iovecs
                    .iter()
                    .fold(0usize, |total, iovec| total.saturating_add(iovec.iov_len));
                if remaining > submitted_len {
                    return (
                        Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "vectored read completion exceeded the submitted buffer length",
                        )),
                        self.bufs,
                    );
                }

                for (buf, iovec) in self.bufs.iter_mut().zip(&self.iovecs) {
                    let init = remaining.min(iovec.iov_len);
                    if let Err(err) = set_init_checked(buf, iovec.iov_len, init, "vectored read") {
                        return (Err(err), self.bufs);
                    }
                    remaining = remaining.saturating_sub(init);
                    if remaining == 0 {
                        break;
                    }
                }
                (Ok(n as usize), self.bufs)
            }
            Err(err) => (Err(err), self.bufs),
        }
    }
}

struct WriteVectoredAt<B> {
    fd: NornFd,
    bufs: Vec<B>,
    iovecs: Vec<libc::iovec>,
    offset: u64,
}

impl<B> WriteVectoredAt<B> {
    fn new(fd: NornFd, bufs: Vec<B>, offset: u64) -> Self {
        Self {
            fd,
            bufs,
            iovecs: Vec::new(),
            offset,
        }
    }
}

// Safety: every owned `StableBuf` remains live, and the operation-owned iovec
// array is built only after the operation is pinned.
unsafe impl<B> Operation for WriteVectoredAt<B>
where
    B: StableBuf,
{
    type Completion = CQEResult;

    fn configure(&mut self) -> io::Result<io_uring::squeue::Entry> {
        let this = self;
        this.iovecs.clear();
        this.iovecs.reserve(this.bufs.len());
        for buf in &this.bufs {
            this.iovecs.push(libc::iovec {
                iov_base: buf.stable_ptr() as *mut libc::c_void,
                iov_len: buf.bytes_init(),
            });
        }

        let ptr = this.iovecs.as_ptr();
        let len = this.iovecs.len() as u32;
        Ok(opcode::Writev::new(this.fd.fd(), ptr, len)
            .offset(this.offset)
            .build())
    }

    unsafe fn reap(&mut self, result: CQEResult) -> Self::Completion {
        result
    }
}

impl<B> Singleshot for WriteVectoredAt<B>
where
    B: StableBuf,
{
    type Output = (io::Result<usize>, Vec<B>);

    fn complete(self, result: CQEResult) -> Self::Output {
        match result.result {
            Ok(n) => (Ok(n as usize), self.bufs),
            Err(err) => (Err(err), self.bufs),
        }
    }
}

struct Advise {
    fd: NornFd,
    offset: u64,
    len: libc::off_t,
    advice: i32,
}

impl Advise {
    fn new(fd: NornFd, offset: u64, len: libc::off_t, advice: i32) -> Self {
        Self {
            fd,
            offset,
            len,
            advice,
        }
    }
}

// Safety: `NornFd` retains the only resource referenced by this pointer-free
// advisory SQE until completion.
unsafe impl Operation for Advise {
    type Completion = CQEResult;

    fn configure(&mut self) -> io::Result<io_uring::squeue::Entry> {
        Ok(opcode::Fadvise::new(self.fd.fd(), self.len, self.advice)
            .offset(self.offset)
            .build())
    }

    unsafe fn reap(&mut self, result: CQEResult) -> Self::Completion {
        result
    }
}

impl Singleshot for Advise {
    type Output = io::Result<()>;

    fn complete(self, result: CQEResult) -> Self::Output {
        result.result.map(|_| ())
    }
}

struct FileGetXattr<B> {
    fd: NornFd,
    name: std::ffi::CString,
    buf: B,
    len: u32,
}

impl<B> FileGetXattr<B>
where
    B: StableBufMut,
{
    fn new(fd: NornFd, name: &[u8], buf: B) -> Result<Self, (io::Error, B)> {
        let name = match bytes_to_cstring(name, "xattr name") {
            Ok(name) => name,
            Err(err) => return Err((err, buf)),
        };
        let len = match usize_to_u32(buf.bytes_remaining(), "xattr buffer length") {
            Ok(len) => len,
            Err(err) => return Err((err, buf)),
        };
        Ok(Self { fd, name, buf, len })
    }
}

// Safety: the owned name CString and `StableBufMut` retain every SQE pointer;
// operation ownership keeps the destination exclusive.
unsafe impl<B> Operation for FileGetXattr<B>
where
    B: StableBufMut,
{
    type Completion = CQEResult;

    fn configure(&mut self) -> io::Result<io_uring::squeue::Entry> {
        let ptr = self.buf.stable_ptr_mut() as *mut libc::c_void;
        Ok(opcode::FGetXattr::new(self.fd.fd(), self.name.as_ptr(), ptr, self.len).build())
    }

    unsafe fn reap(&mut self, result: CQEResult) -> Self::Completion {
        result
    }
}

impl<B> Singleshot for FileGetXattr<B>
where
    B: StableBufMut,
{
    type Output = (io::Result<usize>, B);

    fn complete(mut self, result: CQEResult) -> Self::Output {
        match result.result {
            Ok(n) => (
                super::complete_get_xattr(&mut self.buf, self.len, n),
                self.buf,
            ),
            Err(err) => (Err(err), self.buf),
        }
    }
}

struct FileSetXattr<B> {
    fd: NornFd,
    name: std::ffi::CString,
    value: B,
    flags: i32,
    len: u32,
}

impl<B> FileSetXattr<B>
where
    B: StableBuf,
{
    fn new(fd: NornFd, name: &[u8], value: B, flags: i32) -> Result<Self, (io::Error, B)> {
        let name = match bytes_to_cstring(name, "xattr name") {
            Ok(name) => name,
            Err(err) => return Err((err, value)),
        };
        let len = match usize_to_u32(value.bytes_init(), "xattr value length") {
            Ok(len) => len,
            Err(err) => return Err((err, value)),
        };
        Ok(Self {
            fd,
            name,
            value,
            flags,
            len,
        })
    }
}

// Safety: the owned name CString and `StableBuf` retain every SQE pointer and
// all initialized value bytes through completion.
unsafe impl<B> Operation for FileSetXattr<B>
where
    B: StableBuf,
{
    type Completion = CQEResult;

    fn configure(&mut self) -> io::Result<io_uring::squeue::Entry> {
        let ptr = self.value.stable_ptr() as *const libc::c_void;
        Ok(
            opcode::FSetXattr::new(self.fd.fd(), self.name.as_ptr(), ptr, self.len)
                .flags(self.flags)
                .build(),
        )
    }

    unsafe fn reap(&mut self, result: CQEResult) -> Self::Completion {
        result
    }
}

impl<B> Singleshot for FileSetXattr<B>
where
    B: StableBuf,
{
    type Output = (io::Result<()>, B);

    fn complete(self, result: CQEResult) -> Self::Output {
        (result.result.map(|_| ()), self.value)
    }
}

struct Sync {
    fd: NornFd,
    flags: FsyncFlags,
}

impl Sync {
    fn new(fd: NornFd, flags: FsyncFlags) -> Self {
        Self { fd, flags }
    }
}

// Safety: `NornFd` retains the descriptor; the SQE references no memory.
unsafe impl Operation for Sync {
    type Completion = CQEResult;

    fn configure(&mut self) -> io::Result<io_uring::squeue::Entry> {
        Ok(opcode::Fsync::new(self.fd.fd()).flags(self.flags).build())
    }

    unsafe fn reap(&mut self, result: CQEResult) -> Self::Completion {
        result
    }
}

impl Singleshot for Sync {
    type Output = io::Result<()>;

    fn complete(self, result: CQEResult) -> Self::Output {
        result.result.map(|_| ())
    }
}
struct SyncRange {
    fd: NornFd,
    offset: u64,
    len: u32,
    flags: u32,
}

impl SyncRange {
    fn new(fd: NornFd, offset: u64, len: u32, flags: u32) -> Self {
        Self {
            fd,
            offset,
            len,
            flags,
        }
    }
}

// Safety: `NornFd` retains the descriptor; the SQE references no memory.
unsafe impl Operation for SyncRange {
    type Completion = CQEResult;

    fn configure(&mut self) -> io::Result<io_uring::squeue::Entry> {
        Ok(opcode::SyncFileRange::new(self.fd.fd(), self.len)
            .offset(self.offset)
            .flags(self.flags)
            .build())
    }

    unsafe fn reap(&mut self, result: CQEResult) -> Self::Completion {
        result
    }
}

impl Singleshot for SyncRange {
    type Output = io::Result<()>;

    fn complete(self, result: CQEResult) -> Self::Output {
        result.result.map(|_| ())
    }
}

struct Fallocate {
    fd: NornFd,
    offset: u64,
    len: u64,
    mode: i32,
}

impl Fallocate {
    fn new(fd: NornFd, offset: u64, len: u64, mode: i32) -> Self {
        Self {
            fd,
            offset,
            len,
            mode,
        }
    }
}

// Safety: `NornFd` retains the descriptor; the SQE references no memory.
unsafe impl Operation for Fallocate {
    type Completion = CQEResult;

    fn configure(&mut self) -> io::Result<io_uring::squeue::Entry> {
        Ok(opcode::Fallocate::new(self.fd.fd(), self.len)
            .offset(self.offset)
            .mode(self.mode)
            .build())
    }

    unsafe fn reap(&mut self, result: CQEResult) -> Self::Completion {
        result
    }
}

impl Singleshot for Fallocate {
    type Output = io::Result<()>;

    fn complete(self, result: CQEResult) -> Self::Output {
        result.result.map(|_| ())
    }
}

struct Truncate {
    fd: NornFd,
    len: u64,
}

impl Truncate {
    fn new(fd: NornFd, len: u64) -> Self {
        Self { fd, len }
    }
}

// Safety: `NornFd` retains the descriptor; the SQE references no memory.
unsafe impl Operation for Truncate {
    type Completion = CQEResult;

    fn configure(&mut self) -> io::Result<io_uring::squeue::Entry> {
        Ok(opcode::Ftruncate::new(self.fd.fd(), self.len).build())
    }

    unsafe fn reap(&mut self, result: CQEResult) -> Self::Completion {
        result
    }
}

impl Singleshot for Truncate {
    type Output = io::Result<()>;

    fn complete(self, result: CQEResult) -> Self::Output {
        result.result.map(|_| ())
    }
}

struct SpliceOp {
    fd_in: NornFd,
    off_in: i64,
    fd_out: NornFd,
    off_out: i64,
    len: u32,
    flags: u32,
}

impl SpliceOp {
    fn new(fd_in: NornFd, off_in: i64, fd_out: NornFd, off_out: i64, len: u32, flags: u32) -> Self {
        Self {
            fd_in,
            off_in,
            fd_out,
            off_out,
            len,
            flags,
        }
    }
}

// Safety: both `NornFd` values retain the copied descriptors used by the SQE;
// no userspace memory is referenced.
unsafe impl Operation for SpliceOp {
    type Completion = CQEResult;

    fn configure(&mut self) -> io::Result<io_uring::squeue::Entry> {
        let this = self;
        Ok(opcode::Splice::new(
            this.fd_in.fd(),
            this.off_in,
            this.fd_out.fd(),
            this.off_out,
            this.len,
        )
        .flags(this.flags)
        .build())
    }

    unsafe fn reap(&mut self, result: CQEResult) -> Self::Completion {
        result
    }
}

impl Singleshot for SpliceOp {
    type Output = io::Result<usize>;

    fn complete(self, result: CQEResult) -> Self::Output {
        result.result.map(|n| n as usize)
    }
}

struct TeeOp {
    fd_in: NornFd,
    fd_out: NornFd,
    len: u32,
    flags: u32,
}

impl TeeOp {
    fn new(fd_in: NornFd, fd_out: NornFd, len: u32, flags: u32) -> Self {
        Self {
            fd_in,
            fd_out,
            len,
            flags,
        }
    }
}

// Safety: both `NornFd` values retain the copied descriptors used by the SQE;
// no userspace memory is referenced.
unsafe impl Operation for TeeOp {
    type Completion = CQEResult;

    fn configure(&mut self) -> io::Result<io_uring::squeue::Entry> {
        let this = self;
        Ok(
            opcode::Tee::new(this.fd_in.fd(), this.fd_out.fd(), this.len)
                .flags(this.flags)
                .build(),
        )
    }

    unsafe fn reap(&mut self, result: CQEResult) -> Self::Completion {
        result
    }
}

impl Singleshot for TeeOp {
    type Output = io::Result<usize>;

    fn complete(self, result: CQEResult) -> Self::Output {
        result.result.map(|n| n as usize)
    }
}

fn option_offset_to_i64(offset: Option<u64>) -> io::Result<i64> {
    match offset {
        Some(offset) => {
            i64::try_from(offset).map_err(|_| io::Error::from_raw_os_error(libc::EINVAL))
        }
        None => Ok(-1),
    }
}

#[cfg(all(test, target_pointer_width = "64"))]
mod layout_tests {
    use super::*;
    use std::os::fd::IntoRawFd;

    fn test_fd() -> NornFd {
        let file = std::fs::File::open("/dev/null").unwrap();
        NornFd::from_fd(file.into_raw_fd())
    }

    #[test]
    fn fixed_operation_payloads_stay_within_the_expected_size_class() {
        assert_eq!(std::mem::size_of::<ReadAt<usize>>(), 32);
        assert_eq!(std::mem::size_of::<WriteAt<usize>>(), 24);
        assert_eq!(std::mem::size_of::<ReadFixedAt<[u8; 1]>>(), 48);
        assert_eq!(std::mem::size_of::<WriteFixedAt<[u8; 1]>>(), 48);
    }

    #[test]
    fn scalar_file_io_rejects_lengths_above_u32_max() {
        assert_eq!(
            usize_to_u32(u32::MAX as usize + 1, "test buffer")
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[test]
    fn scalar_file_io_preserves_u32_max_length() {
        assert_eq!(
            usize_to_u32(u32::MAX as usize, "test buffer").unwrap(),
            u32::MAX
        );
    }

    #[test]
    fn scalar_read_rejects_completion_above_submitted_length() {
        let fd = test_fd();
        let read = ReadAt::new(fd, Vec::with_capacity(1), 0);
        let (result, buf) = read.complete(CQEResult::new(Ok(2), 0));

        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidData);
        assert!(buf.is_empty());
    }

    #[test]
    fn vectored_read_rejects_completion_above_submitted_length() {
        let fd = test_fd();
        let mut read = ReadVectoredAt::new(fd, vec![Vec::with_capacity(1)], 0);
        read.configure().unwrap();
        let (result, bufs) = read.complete(CQEResult::new(Ok(2), 0));

        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidData);
        assert!(bufs[0].is_empty());
    }
}
