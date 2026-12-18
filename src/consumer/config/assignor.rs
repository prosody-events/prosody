//! The partition assignor that a consumer asks the broker to use.

use std::str::FromStr;
use strum::{Display, IntoStaticStr};
use thiserror::Error;

/// A broker-side partition assignor of the consumer group protocol (KIP-848).
///
/// The broker runs the assignor. Each consumer only asks for one by name, and
/// the broker must list that name in its `group.consumer.assignors` property.
/// Kafka lists both of these by default. The name in snake case is the name
/// in librdkafka and in the broker.
#[derive(Clone, Copy, Debug, Display, Eq, IntoStaticStr, PartialEq)]
#[strum(serialize_all = "snake_case")]
pub enum Assignor {
    /// Gives each consumer an equal share of the partitions of each topic.
    /// When a consumer joins or leaves, many partitions can move.
    Range,
    /// Gives each consumer an equal count of partitions, and moves as few
    /// partitions as it can. It ignores topics, so one consumer can get most
    /// of the partitions of one topic.
    Uniform,
}

impl Assignor {
    /// The assignor for these subscribed topics when the user sets none:
    /// `range` for two or more distinct topics or for any pattern, and
    /// `uniform` otherwise. librdkafka reads a topic that starts with `^` as
    /// a pattern, which can match many topics.
    ///
    /// With one topic, both assignors give each consumer an equal share, and
    /// `uniform` moves fewer partitions. With more topics, only `range` gives
    /// each consumer an equal share of each topic.
    pub(crate) fn for_topics(topics: &[String]) -> Self {
        let pattern = topics.iter().any(|topic| topic.starts_with('^'));
        let distinct = topics
            .split_first()
            .is_some_and(|(first, rest)| rest.iter().any(|topic| topic != first));
        if pattern || distinct {
            Self::Range
        } else {
            Self::Uniform
        }
    }
}

/// Parses the exact name. Do not derive strum's `EnumString` here: its error
/// does not name the valid values.
impl FromStr for Assignor {
    type Err = ParseAssignorError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "range" => Ok(Self::Range),
            "uniform" => Ok(Self::Uniform),
            _ => Err(ParseAssignorError(s.to_owned())),
        }
    }
}

/// The value is not the name of an [`Assignor`].
#[derive(Debug, Error)]
#[error("unknown partition assignor '{0}'; expected 'range' or 'uniform'")]
pub struct ParseAssignorError(String);
