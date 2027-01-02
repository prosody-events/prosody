//! Collect one outcome per subsystem before the caller's deadline.

use super::registry::{IndexedFrameReceivers, Registration};
use super::{RequestError, ResponseError, SubsystemOutcomes};
use crate::peer::response::frame::{FrameResult, HandlerError, ResponseFrame, ResponseSuccess};
use crate::peer::{Queries, QueryOutcome, QueryRequest, QueryResponse};
use crate::producer::ProducerError;
use crate::subsystem::SubsystemName;
use crate::{Codec, Topic};
use bytes::Bytes;
use futures::{StreamExt, stream};
use std::error::Error;
use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::task::Poll;
use tokio::select;
use tokio::sync::oneshot::error::RecvError;
use tokio::time::{Instant, sleep_until};
use tonic::Code;

/// Races Kafka delivery, subsystem responses, and the request deadline.
///
/// Before the deadline, completion requires both the Kafka report and every
/// subsystem result. Thus, responses cannot cancel producer side effects.
pub(crate) async fn collect<R, F, PE>(
    registration: Registration,
    subsystems: &[SubsystemName],
    produce: F,
) -> Result<SubsystemOutcomes<R::Payload>, RequestError<PE>>
where
    R: Codec,
    F: Future<Output = Result<(), ProducerError<PE>>>,
    PE: Error,
{
    let (pending, receivers) = registration.into_parts();
    let deadline = pending.deadline();
    let mut results = (0..receivers.len())
        .map(|_| Err(ResponseError::Timeout))
        .collect::<Vec<_>>();
    let mut responses = receivers
        .into_iter()
        .enumerate()
        .collect::<IndexedFrameReceivers>();

    let mut produce = pin!(produce);
    let mut deadline = pin!(sleep_until(deadline));
    let mut reported = false;
    while !responses.is_empty() || !reported {
        select! {
            biased;
            report = &mut produce, if !reported => {
                report.map_err(RequestError::Produce)?;
                reported = true;
            }
            (index, frame) = next_response(&mut responses), if !responses.is_empty() => {
                match frame {
                    Ok(frame) => results[index] = decode::<R>(frame),
                    Err(_) => return Err(RequestError::ShuttingDown),
                }
            }
            () = &mut deadline => break,
        }
    }

    Ok(subsystems
        .iter()
        .cloned()
        .zip(results)
        .collect::<SubsystemOutcomes<_>>())
}

/// Returns the next response without allocating one task node per receiver.
/// The collection loop calls this only while at least one receiver remains.
async fn next_response(
    responses: &mut IndexedFrameReceivers,
) -> (usize, Result<ResponseFrame, RecvError>) {
    poll_fn(|context| {
        for slot in 0..responses.len() {
            if let Poll::Ready(frame) = Pin::new(&mut responses[slot].1).poll(context) {
                let (index, _) = responses.swap_remove(slot);
                return Poll::Ready((index, frame));
            }
        }
        Poll::Pending
    })
    .await
}

fn decode<R: Codec>(frame: ResponseFrame) -> Result<R::Payload, ResponseError> {
    match frame.result {
        FrameResult::Success(ResponseSuccess { format, payload }) => {
            decode_success::<R>(format.as_bytes(), payload)
        }
        FrameResult::HandlerError(HandlerError { message, .. }) => {
            let message = match message.try_into_mut() {
                Ok(message) => String::from_utf8(message.into()),
                Err(message) => String::from_utf8(message.to_vec()),
            }
            .map_err(|_| ResponseError::Malformed)?;
            Err(ResponseError::Handler { message })
        }
    }
}

fn decode_success<R: Codec>(format: &[u8], payload: Bytes) -> Result<R::Payload, ResponseError> {
    if format != R::FORMAT_ID.as_bytes() {
        return Err(ResponseError::FormatMismatch);
    }
    R::with_cached_local(|codec| codec.deserialize_bytes(payload))
        .map_err(|_| ResponseError::Malformed)
}

/// Each pending result already contains the timeout error.
pub(super) async fn queries<R: Codec>(
    routes: &Queries,
    topic: Topic,
    request: &QueryRequest,
    deadline: Instant,
    results: &mut SubsystemOutcomes<R::Payload>,
) {
    const QUERY_CONCURRENCY: usize = 16;
    let calls = stream::iter(results).for_each_concurrent(
        QUERY_CONCURRENCY,
        |(target, result)| async move {
            *result = routes
                .query(target, topic, request, deadline)
                .await
                .map_err(query_error)
                .and_then(decode_query::<R>);
        },
    );
    tokio::select! {
        biased;
        () = sleep_until(deadline) => (),
        () = calls => (),
    }
}

fn query_error(code: Code) -> ResponseError {
    match code {
        Code::Cancelled | Code::DeadlineExceeded => ResponseError::Timeout,
        Code::FailedPrecondition => ResponseError::FormatMismatch,
        Code::OutOfRange => ResponseError::TooLarge,
        Code::InvalidArgument => ResponseError::Malformed,
        _ => ResponseError::Unavailable,
    }
}

fn decode_query<R: Codec>(reply: QueryResponse) -> Result<R::Payload, ResponseError> {
    match reply.outcome.ok_or(ResponseError::Malformed)? {
        QueryOutcome::Success(value) => decode_success::<R>(&value.format, value.payload),
        QueryOutcome::Error(message) => Err(ResponseError::Handler { message }),
    }
}
