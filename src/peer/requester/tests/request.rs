//! What one call refuses before it produces anything, and what it puts on the
//! record when it does produce.

use super::{PEER, POOL, RequestPayload, distinct_indices, names, poll_once, registry, requester};
use crate::Topic;
use crate::peer::requester::registry::tests::pending_len;
use crate::peer::requester::{RequestError, ResponseError, append_request_headers};
use crate::peer::response::RequestId;
use crate::peer::response::headers::RequestDeadline;
use crate::peer::response::headers::{
    ID_TEXT_LEN, RESERVED_REQUEST_HEADERS, ResultRequest, parse_result_request,
};
use crate::subsystem::SubsystemName;
use color_eyre::Result;
use color_eyre::eyre::bail;
use quickcheck::{Arbitrary, Gen, TestResult};
use quickcheck_macros::quickcheck;
use rdkafka::message::{Header, Headers, OwnedHeaders};
use std::iter::{empty, once};
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

/// Timeout the accepted cases ask for.
const TIMEOUT: Duration = Duration::from_secs(5);

/// The subsystem name no generated request awaits.
const STRANGER: &str = "not-awaited";

/// Header names a caller may supply.
const USER_NAMES: [&str; 3] = ["tenant", "correlation", "priority"];

/// Header values a caller may supply.
const USER_VALUES: [&str; 3] = ["alpha", "beta", "gamma"];

#[test]
fn response_errors_expose_one_message() {
    let errors = [
        ResponseError::Handler {
            message: "failed".to_owned(),
        },
        ResponseError::Timeout,
        ResponseError::FormatMismatch,
        ResponseError::Malformed,
    ];
    assert_eq!(
        errors.map(|error| error.to_string()),
        [
            "handler failed: failed",
            "no response arrived before the deadline",
            "caller and handler formats differ",
            "cannot decode the request or response",
        ]
        .map(str::to_owned)
    );
}

/// The subsystem sets and caller headers one request carries.
///
/// Every set names the comma-bearing subsystem, because a comma is legal in a
/// name and one joined `response-awaited` header could not be read back.
#[derive(Clone, Debug)]
struct HeaderTrace {
    /// Distinct pool indices beside the comma-bearing name.
    awaited: Vec<usize>,
    /// Caller headers, as indices into the name and value pools.
    user: Vec<(usize, usize)>,
}

impl Arbitrary for HeaderTrace {
    fn arbitrary(g: &mut Gen) -> Self {
        // The last pool name carries a comma and is always awaited, so the
        // one-header-per-name rule is under test on every iteration.
        let extra = usize::arbitrary(g) % POOL.len();
        let awaited = distinct_indices(g, POOL.len() - 1, extra);
        let user = (0..usize::arbitrary(g) % (USER_NAMES.len() + 1))
            .map(|_| {
                (
                    usize::arbitrary(g) % USER_NAMES.len(),
                    usize::arbitrary(g) % USER_VALUES.len(),
                )
            })
            .collect();
        Self { awaited, user }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        if self.awaited.is_empty() && self.user.is_empty() {
            return Box::new(empty());
        }
        let mut shorter = self.clone();
        if shorter.user.pop().is_none() {
            shorter.awaited.pop();
        }
        Box::new(once(shorter))
    }
}

/// Every awaited subsystem reads its own request from the emitted headers,
/// and a subsystem the request never named reads nothing.
#[quickcheck]
fn the_emitted_headers_parse_back(trace: HeaderTrace) -> TestResult {
    match run_headers(trace) {
        Ok(()) => TestResult::passed(),
        Err(error) => TestResult::error(format!("{error:#}")),
    }
}

/// A request with invalid arguments is refused before anything is registered
/// or produced.
#[tokio::test]
async fn invalid_arguments_are_refused_before_registration() -> Result<()> {
    let registry = registry();
    let requester = requester(Arc::clone(&registry))?;
    let topic = Topic::from("requests");
    let none = names(&[])?;
    let repeated = names(&["billing", "ledger", "billing"])?;
    let one = names(&["billing"])?;
    match requester
        .request(empty(), topic, "key", RequestPayload, &none, TIMEOUT)
        .await
    {
        Err(RequestError::NoSubsystems) => {}
        other => bail!("a request naming no subsystem must be refused, not {other:?}"),
    }

    match requester
        .request(empty(), topic, "key", RequestPayload, &repeated, TIMEOUT)
        .await
    {
        Err(RequestError::DuplicateSubsystem { name }) => {
            assert_eq!(name.as_str(), "billing");
        }
        other => bail!("a repeated subsystem must be refused, not {other:?}"),
    }

    match requester
        .request(empty(), topic, "key", RequestPayload, &one, Duration::MAX)
        .await
    {
        Err(RequestError::DeadlineOutOfRange) => {}
        Err(other) => bail!("an unsupported timeout returned {other:?}"),
        Ok(_) => bail!("an unsupported timeout was accepted"),
    }

    for reserved in RESERVED_REQUEST_HEADERS {
        match requester
            .request(
                vec![(reserved, "mine")],
                topic,
                "key",
                RequestPayload,
                &one,
                TIMEOUT,
            )
            .await
        {
            Err(RequestError::ReservedHeader { name }) => assert_eq!(name, reserved),
            other => bail!("the reserved header {reserved} must be refused, not {other:?}"),
        }
    }

    assert_eq!(
        pending_len(&registry),
        0,
        "a refused request left a record in the registry"
    );
    Ok(())
}

/// One valid call holds a registry record before its record reaches Kafka,
/// answers one result per named subsystem, and then leaves the registry empty.
#[tokio::test(start_paused = true)]
async fn a_valid_call_registers_first_and_gives_its_record_back() -> Result<()> {
    let registry = registry();
    let requester = requester(Arc::clone(&registry))?;
    let awaited = names(&["billing", "ledger"])?;
    let mut call = pin!(requester.request::<_, u32>(
        empty(),
        Topic::from("requests"),
        "key",
        RequestPayload,
        &awaited,
        TIMEOUT,
    ));
    assert!(
        poll_once(call.as_mut()).await.is_pending(),
        "the call must park until a response or its deadline"
    );
    assert_eq!(
        pending_len(&registry),
        2,
        "the record reached the producer before both waiters existed"
    );

    assert_eq!(
        call.await?
            .values()
            .filter(|result| **result == Err(ResponseError::Timeout))
            .count(),
        awaited.len(),
        "one unanswered result must come back per named subsystem"
    );
    assert_eq!(
        pending_len(&registry),
        0,
        "the finished call kept its map record"
    );
    Ok(())
}

/// An excise request uses the same registry lifecycle as a message request.
#[tokio::test(start_paused = true)]
async fn a_valid_excise_call_registers_and_cleans_up() -> Result<()> {
    let registry = registry();
    let requester = requester(Arc::clone(&registry))?;
    let awaited = names(&["billing", "ledger"])?;
    let mut call = pin!(requester.request_excise::<_, u32>(
        empty(),
        Topic::from("requests"),
        "key",
        &awaited,
        TIMEOUT,
    ));
    assert!(
        poll_once(call.as_mut()).await.is_pending(),
        "the call must park until a response or its deadline"
    );
    assert_eq!(pending_len(&registry), awaited.len());

    assert_eq!(
        call.await?
            .values()
            .filter(|result| **result == Err(ResponseError::Timeout))
            .count(),
        awaited.len(),
        "one unanswered result must come back per named subsystem"
    );
    assert_eq!(
        pending_len(&registry),
        0,
        "the finished call kept its map record"
    );
    Ok(())
}

/// A call dropped before it finishes leaves no map record behind,
/// because the record belongs to the call rather than to the future's progress.
#[tokio::test(start_paused = true)]
async fn a_cancelled_call_leaves_the_registry_empty() -> Result<()> {
    let registry = registry();
    let requester = requester(Arc::clone(&registry))?;
    let awaited = names(&["billing", "ledger"])?;
    // Boxed rather than pinned on the stack, so dropping the handle drops the
    // call itself. That drop is what this case is about.
    let mut call = Box::pin(requester.request::<_, u32>(
        empty(),
        Topic::from("requests"),
        "key",
        RequestPayload,
        &awaited,
        TIMEOUT,
    ));
    assert!(
        poll_once(call.as_mut()).await.is_pending(),
        "the call must park until a response or its deadline"
    );
    assert_eq!(
        pending_len(&registry),
        2,
        "the call registered no waiters to cancel"
    );

    drop(call);
    assert_eq!(
        pending_len(&registry),
        0,
        "a cancelled call kept its map record"
    );
    Ok(())
}

/// Drives one generated header trace.
fn run_headers(trace: HeaderTrace) -> Result<()> {
    let HeaderTrace {
        awaited: chosen,
        user,
    } = trace;
    let mut pool: Vec<&str> = vec![POOL[POOL.len() - 1]];
    pool.extend(chosen.iter().map(|index| POOL[*index]));
    let awaited = names(&pool)?;

    let id = RequestId::new();
    let mut request_buf = [0_u8; ID_TEXT_LEN];
    let mut peer_buf = [0_u8; ID_TEXT_LEN];
    let mut deadline_buf = itoa::Buffer::new();
    let deadline = RequestDeadline::from_unix_micros(1_700_000_000_000_000);
    let mut headers = OwnedHeaders::new_with_capacity(user.len() + awaited.len() + 4);
    for (name, value) in &user {
        headers = headers.insert(Header {
            key: USER_NAMES[*name],
            value: Some(USER_VALUES[*value].as_bytes()),
        });
    }
    let headers = append_request_headers(
        headers,
        (id, &mut request_buf),
        (PEER, &mut peer_buf),
        (deadline, &mut deadline_buf),
        &awaited,
    );

    let wire: Vec<(&str, Option<&[u8]>)> = headers
        .iter()
        .map(|header| (header.key, header.value))
        .collect();
    let expected = ResultRequest::new(id, PEER, deadline);
    let request = parse_result_request(wire.iter().copied())?;
    for name in &awaited {
        assert_eq!(
            request
                .as_ref()
                .and_then(|request| request.addressed_to(name)),
            Some(expected),
            "the awaited subsystem {name} did not read its own request"
        );
    }
    let stranger = SubsystemName::try_new(STRANGER)?;
    assert_eq!(
        request.and_then(|request| request.addressed_to(&stranger)),
        None,
        "a subsystem the request never named read a result request"
    );
    Ok(())
}
