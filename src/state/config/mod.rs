//! User-facing configuration for the always-on keyed-state layer.

use super::registry::{CollectionDef, CollectionDefRegistry, RegisterStateError, StateVisibility};
use crate::ByteSize;
use crate::state::descriptor::{Registered, StateDescriptor, StructuralIdentity};
use crate::state::{StateName, StateType};
use crate::subsystem::SubsystemName;
use crate::util::{
    from_env_with_fallback, from_option_duration_env_with_fallback, from_option_env,
};
use derive_builder::Builder;
use std::env;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::time::Duration;
use validator::{Validate, ValidationError};

/// Environment variable for the local keyed-state cache directory.
const STATE_CACHE_DIR_ENV: &str = "PROSODY_STATE_CACHE_DIR";

/// Environment variable for the owning keyed-state cache capacity.
const STATE_OWNED_CACHE_SIZE_ENV: &str = "PROSODY_STATE_OWNED_CACHE_SIZE";

/// Environment variable for the memtable budget of all partitions together.
const STATE_MEMTABLE_SIZE_ENV: &str = "PROSODY_STATE_MEMTABLE_SIZE";

/// Environment variable for the reader-side read-through cache capacity, in
/// bytes.
const STATE_READ_CACHE_SIZE_ENV: &str = "PROSODY_STATE_READ_CACHE_SIZE";

/// Environment variable for the default read-cache TTL of composed readers.
const STATE_READ_CACHE_TTL_ENV: &str = "PROSODY_STATE_READ_CACHE_TTL";

/// Environment variable for the subsystem name.
const SUBSYSTEM_ENV: &str = "PROSODY_SUBSYSTEM";

/// Built-in default read-cache TTL, applied when the client composes readers
/// and no other TTL is set. Five seconds trades a small staleness window for
/// fewer repeated store reads on hot keys.
const DEFAULT_READ_CACHE_TTL: Duration = Duration::from_secs(5);

const DEFAULT_READER_CACHE_SIZE: ByteSize = ByteSize::bytes(1 << 20_u32);

/// The smallest memtable budget: fjall's smallest recommended memtable size.
const MIN_MEMTABLE_SIZE: u64 = 8 << 20;

/// Configuration for the pipeline consumer's keyed-state layer.
///
/// The layer is always present; with no registered descriptors it is inert
/// (no durable identity I/O, no cell writes). Register collections with
/// [`Self::register`], which returns the [`Registered`] capability handle a
/// handler binds via `ctx.state(...)`:
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use prosody::consumer::KeyedStateConfiguration;
/// use prosody::state::descriptor::{ValueDescriptor, value_state};
///
/// let cart: ValueDescriptor = value_state("cart");
///
/// let mut keyed_state = KeyedStateConfiguration::builder().build()?;
/// let registered_cart = keyed_state.register(cart);
/// # Ok(())
/// # }
/// ```
///
/// There is deliberately **no `Default`**. Several fields read a
/// environment override, and a malformed one must fail the
/// build rather than be replaced by a default. An infallible constructor has
/// nowhere to report that, so it can only ignore the operator's value —
/// silently, or with a log nobody reads. The builder is the only way in, and it
/// returns the parse error. Do not add a `Default` impl.
#[derive(Builder, Clone, Debug, Validate)]
pub struct KeyedStateConfiguration {
    /// Directory that holds the local keyed-state caches.
    ///
    /// Each consumer opens its cache in a fresh subdirectory, and the cache
    /// removes that subdirectory when the consumer drops. So consumers can
    /// share the directory, and the mount needs no persistence. Production
    /// deployments **must** set it to a mounted path, for example a
    /// Kubernetes `emptyDir`. Defaults to `<temp>/prosody/keyed-state`.
    ///
    /// Environment variable: `PROSODY_STATE_CACHE_DIR`
    #[builder(default = "from_env_with_fallback(STATE_CACHE_DIR_ENV, default_cache_dir())?")]
    #[validate(custom(function = "validate_cache_dir"))]
    pub cache_dir: PathBuf,

    /// Capacity of the in-memory keyed-state cache, in **bytes**.
    ///
    /// `None` (the default) leaves the storage engine to choose its own
    /// default. `Some(bytes)` sets the capacity of the one cache this consumer
    /// opens under `cache_dir`; it is shared by every partition, never
    /// multiplied per partition.
    ///
    /// Environment variable: `PROSODY_STATE_OWNED_CACHE_SIZE`. Accepts a
    /// positive human-readable byte size such as `64 MiB` or `500 MB`. A bare
    /// number is interpreted as bytes.
    #[builder(default = "from_option_env(STATE_OWNED_CACHE_SIZE_ENV)?")]
    pub owned_cache_size: Option<ByteSize>,

    /// Memory budget for the in-memory writes of all assigned partitions
    /// together.
    ///
    /// The local keyed-state cache gives each new partition assignment an
    /// equal share of this budget. The share is the budget divided by the
    /// number of partitions the consumer holds or is about to hold, at most
    /// 64 MiB. A partition flushes its writes to disk when they reach its
    /// share, and it keeps that share until it is revoked. Thus memory use
    /// can exceed the budget after the number of assigned partitions grows.
    /// A smaller budget uses less memory but writes and compacts more files.
    /// `None` (the default) uses a budget of 192 MiB. Must be at least 8 MiB,
    /// the smallest memtable size that the storage engine recommends.
    ///
    /// Environment variable: `PROSODY_STATE_MEMTABLE_SIZE`. Accepts a
    /// positive human-readable byte size such as `256 MiB`. A bare number is
    /// interpreted as bytes.
    #[builder(default = "from_option_env(STATE_MEMTABLE_SIZE_ENV)?")]
    #[validate(range(min = MIN_MEMTABLE_SIZE))]
    pub memtable_size: Option<ByteSize>,

    /// Byte budget for the reader-side read-through cache. The high-level
    /// client sizes this cache when it composes standalone readers.
    ///
    /// `None` (the default) uses
    /// [`owned_cache_size`](Self::owned_cache_size) when it is set. It uses
    /// 1 MiB when both sizes are unset. Only the composing client reads this
    /// value. A consumer never opens a reader cache.
    ///
    /// Environment variable: `PROSODY_STATE_READ_CACHE_SIZE`. Accepts a
    /// positive human-readable byte size such as `1 MiB`. A bare number is
    /// interpreted as bytes.
    #[builder(default = "from_option_env(STATE_READ_CACHE_SIZE_ENV)?")]
    pub read_cache_size: Option<ByteSize>,

    /// Default read-cache TTL for the readers this client composes. It sets how
    /// long a `StateReader` may serve a collection's reads from cache before
    /// a fresh store read. Defaults to 5 seconds.
    ///
    /// `None` disables the inherited default. A descriptor can replace this
    /// TTL or select
    /// [`ReadCachePolicy::Disabled`](crate::state::ReadCachePolicy)
    /// to bypass it. This setting affects only composed readers, never the
    /// owning consumer's writes. It is unrelated to a collection's durable TTL.
    ///
    /// Environment variable: `PROSODY_STATE_READ_CACHE_TTL` (a humantime
    /// duration such as `5s` or `750ms`; `none` disables the inherited
    /// default). Must not be zero: every cached entry would be born stale.
    #[builder(
        default = "from_option_duration_env_with_fallback(STATE_READ_CACHE_TTL_ENV, \
                   DEFAULT_READ_CACHE_TTL)?"
    )]
    #[validate(custom(function = "validate_read_cache_ttl"))]
    pub read_cache_ttl: Option<Duration>,

    /// This consumer's subsystem name. It identifies the consumer generally,
    /// not keyed state alone: a record asking for a peer response names the
    /// subsystems it awaits, and this consumer answers only when one of them is
    /// this name. Setting it is what opts a consumer into answering, even when
    /// it publishes no state.
    ///
    /// It is also the subsystem this consumer publishes keyed state under, and
    /// is required whenever any registered collection is `.published(true)`. A
    /// published collection with no subsystem is rejected at build
    /// ([`RegisterStateError::PublishedWithoutSubsystem`]). `None` (the
    /// default) is valid for consumers that neither publish state nor answer
    /// requests.
    ///
    /// Keep this set across the deploy that un-publishes a collection. A
    /// consumer withdraws a collection's routing rows only while it is still
    /// registered `Private` under a configured subsystem. Dropping the
    /// subsystem or the registration in the same deploy as `.published(false)`
    /// strands the rows instead of withdrawing them. See [`StateVisibility`].
    ///
    /// Environment variable: `PROSODY_SUBSYSTEM`. `none` disables it.
    #[builder(default = "from_option_env(SUBSYSTEM_ENV)?")]
    pub subsystem: Option<SubsystemName>,

    #[builder(setter(skip), default)]
    registrations: Vec<(StateType, &'static str, StructuralIdentity, CollectionDef)>,
}

impl KeyedStateConfiguration {
    /// Creates a new builder.
    #[must_use]
    pub fn builder() -> KeyedStateConfigurationBuilder {
        KeyedStateConfigurationBuilder::default()
    }

    pub(crate) fn reader_cache_size(&self) -> NonZeroU64 {
        self.read_cache_size
            .or(self.owned_cache_size)
            .unwrap_or(DEFAULT_READER_CACHE_SIZE)
            .nonzero()
    }

    /// Registers `descriptor`'s collection, returning the [`Registered`]
    /// capability handle [`EventContext::state`] requires.
    ///
    /// The descriptor carries its own operational settings (TTL, commit mode)
    /// fluently — `value_state("cart").ttl(d).read_uncommitted()` — recorded
    /// here via [`StateDescriptor::collection_def`]. Name validation,
    /// TTL-ceiling rejection, and identity-conflict rejection all run at
    /// consumer build, the fallible boundary.
    ///
    /// [`EventContext::state`]: crate::consumer::event_context::EventContext::state
    pub fn register<D>(&mut self, descriptor: D) -> Registered<D>
    where
        D: StateDescriptor,
    {
        self.registrations.push((
            descriptor.state_type(),
            descriptor.name(),
            descriptor.structural_identity(),
            descriptor.collection_def(),
        ));
        Registered::new(descriptor)
    }

    pub(crate) fn try_register<D>(
        &mut self,
        descriptor: D,
    ) -> Result<Registered<D>, RegisterStateError>
    where
        D: StateDescriptor,
    {
        validate_publication(
            descriptor.name(),
            descriptor.collection_def(),
            self.subsystem.as_ref(),
        )?;
        Ok(self.register(descriptor))
    }

    /// Returns whether any collections are registered.
    #[must_use]
    pub(crate) fn has_registrations(&self) -> bool {
        !self.registrations.is_empty()
    }

    /// The name and the settings of each registered collection.
    pub(crate) fn definitions(&self) -> impl Iterator<Item = (&'static str, CollectionDef)> {
        (self.registrations.iter()).map(|(_, name, _, definition)| (*name, *definition))
    }

    /// Builds the registry and checks descriptor identities, TTLs, and
    /// publication settings. Rejects empty names, zero or excessive TTLs,
    /// identity conflicts, and published collections without a subsystem.
    pub(crate) fn build_registry(&self) -> Result<CollectionDefRegistry, RegisterStateError> {
        let mut registry = CollectionDefRegistry::default();
        for (state_type, name, identity, def) in &self.registrations {
            validate_publication(name, *def, self.subsystem.as_ref())?;
            registry.register_identity(*state_type, name, identity.clone(), *def)?;
        }
        Ok(registry)
    }
}

fn validate_publication(
    name: &str,
    definition: CollectionDef,
    subsystem: Option<&SubsystemName>,
) -> Result<(), RegisterStateError> {
    if definition.visibility == StateVisibility::Published && subsystem.is_none() {
        return Err(RegisterStateError::PublishedWithoutSubsystem {
            name: StateName::try_new(name)?,
        });
    }
    Ok(())
}

/// Fallback keyed-state cache directory, used when [`STATE_CACHE_DIR_ENV`] is
/// unset.
fn default_cache_dir() -> PathBuf {
    env::temp_dir().join("prosody").join("keyed-state")
}

fn validate_cache_dir(cache_dir: &Path) -> Result<(), ValidationError> {
    if cache_dir.as_os_str().is_empty() {
        return Err(ValidationError::new("cache_dir_empty"));
    }
    Ok(())
}

fn validate_read_cache_ttl(ttl: &Duration) -> Result<(), ValidationError> {
    if ttl.is_zero() {
        return Err(ValidationError::new("read_cache_ttl_zero"));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
