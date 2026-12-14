//! The layer above the leaf: it changes a leaf success as the script says,
//! and passes each hook to the leaf.

use super::*;

/// Changes a leaf success into a failure or a bypass, as its script says, and
/// gives each hook to the leaf.
#[derive(Clone)]
pub(super) struct AfterLeaf<T> {
    pub(super) inner: LeafHandler<Scripted, T>,
    pub(super) script: Arc<Script>,
    pub(super) calls: Arc<AtomicUsize>,
}

/// The leaf's success, or `None` for a bypass.
type Kept<T> = Option<Flushed<(), <T as Tables>::Objects>>;

/// The error of the leaf.
type LeafError<T> = AttemptError<TestError, (), <T as Tables>::Error>;

impl<T: Tables> AfterLeaf<T> {
    fn apply(
        &self,
        result: Result<Flushed<(), T::Objects>, LeafError<T>>,
    ) -> Result<Kept<T>, LeafError<T>> {
        let flushed = result?;
        match self.script.step(self.calls.load(Ordering::SeqCst)).after {
            After::Keep => Ok(Some(flushed)),
            After::Fail(category) => Err(AttemptError::Handler(TestError(category, "after"))),
            After::Bypass => Ok(None),
        }
    }
}

impl<T: Tables> FallibleHandler for AfterLeaf<T> {
    type Error = LeafError<T>;
    type Output = Kept<T>;
    type Payload = Value;

    async fn on_message<C>(
        &self,
        context: C,
        message: ConsumerMessage<Value>,
        demand_type: DemandType,
    ) -> Result<Kept<T>, LeafError<T>>
    where
        C: EventContext<Payload = Value>,
    {
        self.apply(self.inner.on_message(context, message, demand_type).await)
    }

    async fn on_excise<C>(
        &self,
        context: C,
        message: ConsumerMessage<()>,
        demand_type: DemandType,
    ) -> Result<Kept<T>, LeafError<T>>
    where
        C: EventContext<Payload = Value>,
    {
        self.apply(self.inner.on_excise(context, message, demand_type).await)
    }

    async fn on_timer<C>(
        &self,
        context: C,
        trigger: Trigger,
        demand_type: DemandType,
    ) -> Result<Kept<T>, LeafError<T>>
    where
        C: EventContext<Payload = Value>,
    {
        self.apply(self.inner.on_timer(context, trigger, demand_type).await)
    }

    async fn after_commit<C>(&self, context: C, result: Result<Kept<T>, LeafError<T>>)
    where
        C: EventContext<Payload = Value>,
    {
        if let Some(result) = result.transpose() {
            self.inner.after_commit(context, result).await;
        }
    }

    async fn after_abort<C>(&self, context: C, result: Result<Kept<T>, LeafError<T>>)
    where
        C: EventContext<Payload = Value>,
    {
        if let Some(result) = result.transpose() {
            self.inner.after_abort(context, result).await;
        }
    }

    async fn shutdown(self) {}
}

impl<T: Tables> SettlementHandler for AfterLeaf<T> {
    fn settlement(result: Result<&Kept<T>, &LeafError<T>>) -> Settlement {
        match result {
            Ok(None) => Settlement::Bypassed,
            Ok(Some(_)) | Err(_) => LeafHandler::<Scripted, T>::settlement(Ok(&Flushed::default())),
        }
    }
}
