An indexer that sends documents to a search engine in one `_bulk` request.
Each call adds one line pair to the object. The document id comes from the
message, so a repeat of the flush writes the same documents again. `Measure`
gives the size in bytes, and `Merge` lets the objects of several keys flush
in one request.

```rust,no_run
use prosody::batch::{BatchAccessError, Factory, Handle};
use prosody::prelude::*;
use serde_json::{Value, json};
use std::num::NonZeroUsize;
use std::time::Duration;
# use thiserror::Error;
# /// A stand-in for an HTTP client of the search engine.
# #[derive(Clone)] struct Search;
# impl Search { async fn bulk(&self, _body: &[u8]) -> Result<(), SearchError> { Ok(()) } }
# #[derive(Debug, Error)] #[error("the search engine refused the request")] struct SearchError;
# impl ClassifyError for SearchError { fn classify_error(&self) -> ErrorCategory { ErrorCategory::Transient } }
# #[derive(Debug, Error)] enum IndexError { #[error(transparent)] Access(#[from] BatchAccessError), #[error(transparent)] Json(#[from] serde_json::Error) }
# impl ClassifyError for IndexError { fn classify_error(&self) -> ErrorCategory { match self { Self::Access(error) => error.classify_error(), Self::Json(_) => ErrorCategory::Permanent } } }

/// The lines of one `_bulk` request.
struct Bulk {
    search: Search,
    body: Vec<u8>,
}

/// Makes an empty request for each attempt.
struct Requests(Search);

#[derive(Clone)]
struct Indexer {
    bulk: Handle<Requests>,
}

impl Batch for Bulk {
    type Error = SearchError;

    async fn flush(&mut self, _cancel: CancelSignal<'_>) -> Result<(), SearchError> {
        self.search.bulk(&self.body).await
    }
}

impl Measure for Bulk {
    /// The size of the request body in bytes.
    fn size(&self) -> usize {
        self.body.len()
    }
}

impl Merge for Bulk {
    fn merge(&mut self, other: &Self) {
        self.body.extend_from_slice(&other.body);
    }
}

impl Factory for Requests {
    type Batch = Bulk;

    fn make(&self) -> Bulk {
        Bulk { search: self.0.clone(), body: Vec::new() }
    }
}

# async fn example(client: &CassandraHighLevelClient<Indexer>, search: Search) -> Result<(), Box<dyn std::error::Error>> {
let documents = batch(Requests(search))
    .max_size(NonZeroUsize::new(5 << 20).ok_or("zero size")?)
    .max_messages(NonZeroUsize::new(1_000).ok_or("zero count")?)
    .max_wait(Duration::from_millis(20));
client.subscribe_with(documents, |bulk| Indexer { bulk }).await?;
# Ok(()) }
# impl ClientHandler for Indexer { type Codecs = Codecs<JsonCodec, UnitCodec>;
# async fn on_query(&self, _: QueryContext<JsonCodec>, _: Query<Self::Payload>) -> Result<(), Self::Error> { Ok(()) } }
# impl FallibleHandler for Indexer { type Payload = Value; type Error = IndexError; type Output = (); async fn shutdown(self) {}
# async fn on_timer<C: EventContext>(&self, _: C, _: Trigger, _: DemandType) -> Result<(), Self::Error> { Ok(()) } async fn on_excise<C: EventContext>(&self, _: C, _: ConsumerMessage<()>, _: DemandType) -> Result<(), Self::Error> { Ok(()) }
# async fn on_message<C: EventContext<Payload = Value>>(&self, context: C, message: ConsumerMessage<Value>, _: DemandType) -> Result<(), Self::Error> {

// Inside Indexer::on_message:
let id = format!("{}-{}-{}", message.topic(), message.partition(), message.offset());
let action = serde_json::to_vec(&json!({ "index": { "_id": id } }))?;
let document = serde_json::to_vec(message.payload())?;
context.batch(&self.bulk, |bulk| {
    for line in [action, document] {
        bulk.body.extend_from_slice(&line);
        bulk.body.push(b'\n');
    }
})?;
# Ok(()) } }
```
