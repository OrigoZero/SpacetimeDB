//! A process-wide observer of the work the SDK does for its connections on
//! the threads of the async runtime they run on.

use std::future::Future;
use std::pin::Pin;
use std::sync::OnceLock;
use std::task::{Context, Poll};

/// Work the SDK does for a connection on the threads of the async runtime the
/// connection runs on, which no caller's code runs around.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SdkWork {
    /// A poll of the task that reads the connection's WebSocket and writes
    /// to it.
    Socket,
    /// Decoding one frame the server sent into its message, on the socket's
    /// task: the rows the message carries are copied out of the frame here.
    DecodingMessage,
    /// A poll of the task that parses each server message's rows into the
    /// module's row types.
    ParsingRows,
    /// Applying one message's rows to the client cache, on the thread that
    /// processes the connection's messages.
    ApplyingRows,
    /// The callbacks the caller registered on the rows of one table (inserts,
    /// deletes and updates), run for one message on the thread that processes
    /// the connection's messages: the table's name.
    RowCallbacks(&'static str),
    /// The handling of one message on the thread that processes the
    /// connection's messages, around its [`SdkWork::ApplyingRows`] and
    /// [`SdkWork::RowCallbacks`] stretches: the other callbacks the caller
    /// registered (the connection made, a transaction applied, a reducer's
    /// result, a subscription applied or refused) and the SDK's own handling.
    Callbacks,
}

/// Functions called around each stretch of [`SdkWork`], installed with
/// [`set_work_observer`]: `begin` on the thread doing the work just before
/// the stretch, and `end` on the same thread once it returns, handed the value
/// `begin` returned. A [`SdkWork::DecodingMessage`] stretch comes inside a
/// [`SdkWork::Socket`] one, and [`SdkWork::ApplyingRows`] and
/// [`SdkWork::RowCallbacks`] stretches inside a [`SdkWork::Callbacks`] one.
#[derive(Clone, Copy, Debug)]
pub struct WorkObserver {
    /// Called on the working thread just before a stretch. The value it
    /// returns is handed to `end` for that stretch.
    pub begin: fn(SdkWork) -> u64,
    /// Called on the same thread once that stretch returns, with the value
    /// its `begin` returned.
    pub end: fn(u64, SdkWork),
}

static WORK_OBSERVER: OnceLock<&'static WorkObserver> = OnceLock::new();

/// Have `observer` told of each stretch of work the SDK does for the
/// connections it opens from now on ([`SdkWork`]). The first observer set
/// stays; answers whether this one was set.
pub fn set_work_observer(observer: &'static WorkObserver) -> bool {
    WORK_OBSERVER.set(observer).is_ok()
}

/// Run `work` between the observer's `begin` and `end` for `kind`.
#[inline]
pub(crate) fn observed<R>(kind: SdkWork, work: impl FnOnce() -> R) -> R {
    match WORK_OBSERVER.get() {
        None => work(),
        Some(observer) => {
            let begun = (observer.begin)(kind);
            let out = work();
            (observer.end)(begun, kind);
            out
        }
    }
}

/// A task the SDK spawns, each of whose polls is a stretch of `kind`.
pub(crate) struct ObservedTask<F> {
    kind: SdkWork,
    task: Pin<Box<F>>,
}

impl<F: Future> Future for ObservedTask<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let kind = self.kind;
        observed(kind, || self.task.as_mut().poll(cx))
    }
}

/// `task` with each of its polls observed as `kind`.
pub(crate) fn observed_task<F: Future>(kind: SdkWork, task: F) -> ObservedTask<F> {
    ObservedTask { kind, task: Box::pin(task) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    thread_local! {
        static SEEN: RefCell<Vec<(bool, SdkWork)>> = const { RefCell::new(Vec::new()) };
    }

    fn begin(kind: SdkWork) -> u64 {
        SEEN.with(|s| s.borrow_mut().push((true, kind)));
        7
    }

    fn end(begun: u64, kind: SdkWork) {
        assert_eq!(begun, 7, "end is handed what begin returned");
        SEEN.with(|s| s.borrow_mut().push((false, kind)));
    }

    static OBSERVER: WorkObserver = WorkObserver { begin, end };

    /// Each poll of an observed task is a stretch, with the stretches its
    /// work holds inside it, all on the polling thread.
    #[test]
    fn each_poll_of_an_observed_task_is_a_stretch_of_its_work() {
        assert!(set_work_observer(&OBSERVER));
        assert!(!set_work_observer(&OBSERVER), "the first observer set stays");
        let mut polls = 0;
        let task = observed_task(
            SdkWork::Socket,
            std::future::poll_fn(move |cx| {
                polls += 1;
                observed(SdkWork::DecodingMessage, || ());
                if polls < 2 {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                } else {
                    Poll::Ready(polls)
                }
            }),
        );
        let polled = futures::executor::block_on(task);
        assert_eq!(polled, 2);
        let seen = SEEN.with(|s| s.borrow().clone());
        let one_poll = [
            (true, SdkWork::Socket),
            (true, SdkWork::DecodingMessage),
            (false, SdkWork::DecodingMessage),
            (false, SdkWork::Socket),
        ];
        assert_eq!(seen, [one_poll, one_poll].concat());
    }
}
