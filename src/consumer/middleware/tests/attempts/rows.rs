//! The batch object of the scripted leaf: it fails as the work of its
//! attempt says, and counts how its objects end.

use super::script::Work;
use super::*;
use crate::batch::{Batch, Factory, Signal};

/// The factory of the attempt's batch object, with the attempt's work.
#[derive(Clone)]
pub(super) struct Make {
    pub(super) script: Arc<Script>,
    pub(super) calls: Arc<AtomicUsize>,
    pub(super) ends: Arc<Ends>,
}

/// A batch object that fails as its work says.
pub(super) struct Rows {
    work: Work,
    ends: Arc<Ends>,
}

/// How many objects aborted, and how many reached `post_flush`.
#[derive(Default)]
pub(super) struct Ends {
    pub(super) aborts: AtomicUsize,
    pub(super) post_flushes: AtomicUsize,
}

impl Factory for Make {
    type Batch = Rows;

    fn make(&self) -> Rows {
        Rows {
            work: self
                .script
                .step(self.calls.load(Ordering::SeqCst))
                .work
                .unwrap_or_default(),
            ends: self.ends.clone(),
        }
    }
}

impl Batch for Rows {
    type Error = TestError;

    async fn flush(&mut self, signal: Signal<'_>) -> Result<(), TestError> {
        self.work.step(signal, self.work.flush, "flush").await
    }

    fn pre_flush(
        &mut self,
        signal: Signal<'_>,
    ) -> Option<impl Future<Output = Result<(), TestError>> + Send> {
        let work = self.work;
        work.prepares
            .then(|| work.step(signal, work.prepare, "pre_flush"))
    }

    fn post_flush(self) -> impl Future<Output = Result<(), TestError>> + Send {
        self.ends.post_flushes.fetch_add(1, Ordering::SeqCst);
        ready(Ok(()))
    }

    fn abort(self) -> impl Future<Output = Result<(), TestError>> + Send {
        self.ends.aborts.fetch_add(1, Ordering::SeqCst);
        ready(Ok(()))
    }
}
