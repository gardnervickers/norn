//! Re-arming streams over multishot operations that select provided buffers.

use std::io;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

use super::RecvBufRing;
use crate::operation::{Multishot, Op};

/// One owned item produced by a multishot buffer-ring operation.
pub(crate) struct RingRecvCompletion<T> {
    pub(crate) result: io::Result<T>,
    pub(crate) terminal: bool,
}

/// A multishot operation that selects buffers from a [`RecvBufRing`].
pub(crate) trait RingReceive:
    'static + Multishot<Item = RingRecvCompletion<Self::Buffer>>
{
    /// The value yielded for each completion.
    type Buffer;
    /// The descriptor wrapper used to submit replacement operations.
    type Source;

    fn receive(source: &Self::Source, ring: &RecvBufRing, flags: i32) -> Op<Self>
    where
        Self: Sized;
}

type BufferReturnWait = Pin<Box<dyn std::future::Future<Output = io::Result<bool>>>>;

pin_project_lite::pin_project! {
    /// Re-arms a multishot buffer-ring operation after terminal completions.
    ///
    /// Terminal ENOBUFS is absorbed as backpressure: the stream waits for a
    /// buffer return before submitting a replacement operation.
    pub(crate) struct RingRecvStream<T: RingReceive> {
        source: Option<T::Source>,
        ring: Option<RecvBufRing>,
        flags: i32,
        // Snapshot immediately before configuring each receive. Keeping this
        // on the stream avoids enlarging every queued receive completion.
        return_epoch: u64,
        #[pin]
        current: Option<Op<T>>,
        waiting: Option<BufferReturnWait>,
        done: bool,
    }
}

impl<T: RingReceive> RingRecvStream<T> {
    pub(crate) fn new(source: T::Source, ring: &RecvBufRing, flags: i32) -> Self {
        let return_epoch = ring.return_epoch();
        let current = Some(T::receive(&source, ring, flags));
        Self {
            source: Some(source),
            ring: Some(ring.clone()),
            flags,
            return_epoch,
            current,
            waiting: None,
            done: false,
        }
    }

    #[cfg(test)]
    pub(crate) fn is_waiting_for_buffers(&self) -> bool {
        self.waiting.is_some()
    }

    #[cfg(test)]
    pub(crate) fn has_current(&self) -> bool {
        self.current.is_some()
    }
}

impl<T: RingReceive> futures_core::Stream for RingRecvStream<T> {
    type Item = io::Result<T::Buffer>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.as_mut().project();
        if *this.done {
            return Poll::Ready(None);
        }
        loop {
            if let Some(waiting) = this.waiting.as_mut() {
                let result = ready!(waiting.as_mut().poll(cx));
                this.waiting.take();
                match result {
                    Ok(true) => {}
                    result => {
                        *this.done = true;
                        this.source.take();
                        this.ring.take();
                        return Poll::Ready(result.err().map(Err));
                    }
                }
            }
            if this.current.is_none() {
                let ring = this.ring.as_ref().expect("receive buffer ring missing");
                if !ring.driver_running() {
                    *this.done = true;
                    this.source.take();
                    this.ring.take();
                    return Poll::Ready(None);
                }
                let source = this.source.as_ref().expect("receive source missing");
                *this.return_epoch = ring.return_epoch();
                this.current
                    .set(Some(T::receive(source, ring, *this.flags)));
            }
            let current = this
                .current
                .as_mut()
                .as_pin_mut()
                .expect("receive operation missing");
            match ready!(current.poll_next(cx)) {
                Some(completion) => {
                    if completion.terminal {
                        // The Op has delivered all preceding owned completions
                        // and consumed its terminal CQE. Only now may it be
                        // replaced; cancellation alone would not suffice.
                        this.current.set(None);
                    }
                    match completion.result {
                        Ok(buffer) => return Poll::Ready(Some(Ok(buffer))),
                        Err(error)
                            if completion.terminal
                                && error.raw_os_error() == Some(libc::ENOBUFS) =>
                        {
                            let ring = this
                                .ring
                                .as_ref()
                                .expect("receive buffer ring missing")
                                .clone();
                            *this.waiting =
                                Some(Box::pin(ring.wait_for_return(*this.return_epoch)));
                        }
                        Err(error) => {
                            if completion.terminal {
                                *this.done = true;
                                this.source.take();
                                this.ring.take();
                            }
                            return Poll::Ready(Some(Err(error)));
                        }
                    }
                }
                None => {
                    *this.done = true;
                    this.current.set(None);
                    this.source.take();
                    this.ring.take();
                    return Poll::Ready(None);
                }
            }
        }
    }
}
