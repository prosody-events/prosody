//! The partition assignor that a consumer asks the broker to use.

use super::ConsumerConfiguration;
use std::fmt::{self, Display, Formatter};
use std::str::FromStr;
use thiserror::Error;

/// A broker-side partition assignor of the consumer group protocol (KIP-848).
///
/// The broker runs the assignor. Each consumer only asks for one by name, and
/// the broker must list that name in its `group.consumer.assignors` property.
/// Kafka lists both of these by default.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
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
    /// The name of the assignor in librdkafka and in the broker.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Range => "range",
            Self::Uniform => "uniform",
        }
    }
}

impl Display for Assignor {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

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

impl ConsumerConfiguration {
    /// The assignor of this consumer: the one that the user set, or else a
    /// derived one. The derived assignor is `uniform` for one subscribed
    /// topic and `range` for two or more.
    ///
    /// With one topic, both assignors give each consumer an equal share, and
    /// `uniform` moves fewer partitions. With more topics, only `range` gives
    /// each consumer an equal share of each topic.
    pub(crate) fn assignor(&self) -> Assignor {
        self.assignor.unwrap_or_else(|| {
            let topics = self.subscribed_topics.split_first();
            if topics.is_some_and(|(first, rest)| rest.iter().any(|topic| topic != first)) {
                Assignor::Range
            } else {
                Assignor::Uniform
            }
        })
    }
}

/// The value is not the name of an [`Assignor`].
#[derive(Debug, Error)]
#[error("unknown partition assignor '{0}'; expected 'range' or 'uniform'")]
pub struct ParseAssignorError(String);
