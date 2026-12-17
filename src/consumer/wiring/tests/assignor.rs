//! The consumer asks the broker for the assignor that the user set, or else
//! for the assignor that its topics derive.

use crate::consumer::Assignor;
use crate::consumer::ConsumerConfiguration;
use crate::consumer::wiring::runtime::client_config;
use color_eyre::Result;
use quickcheck_macros::quickcheck;
use std::collections::HashSet;

/// The consumer sends the assignor that the user set. Without one, it sends
/// `range` for two or more distinct topics and `uniform` otherwise. Each
/// assignor name parses back to the same assignor.
///
/// Falsify: send a fixed assignor from `client_config`, ignore the set
/// assignor in `ConsumerConfiguration::assignor`, or count repeated topic
/// names as distinct.
#[quickcheck]
fn consumer_sends_the_set_or_derived_assignor(
    topics: Vec<String>,
    set: Option<bool>,
) -> Result<()> {
    let set = set.map(|range| {
        if range {
            Assignor::Range
        } else {
            Assignor::Uniform
        }
    });
    let distinct = topics.iter().collect::<HashSet<_>>().len();
    let expected = set.unwrap_or(if distinct > 1 {
        Assignor::Range
    } else {
        Assignor::Uniform
    });

    let config = ConsumerConfiguration::builder()
        .bootstrap_servers(vec!["kafka:9092".to_owned()])
        .group_id("assignor")
        .subscribed_topics(topics)
        .assignor(set)
        .build()?;

    let client = client_config(&config)?;
    assert_eq!(client.get("group.remote.assignor"), Some(expected.as_str()));
    assert_eq!(expected.as_str().parse::<Assignor>()?, expected);
    Ok(())
}
