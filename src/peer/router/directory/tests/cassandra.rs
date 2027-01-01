use super::suite::{
    DirectoryTrace, STABLE_LEASE, expected_answers, first_divergence, run_directory_trace,
    run_idempotent_deregister_case, run_long_label_case,
};
use super::support::{cassandra_directory, finish, registration};
use crate::Topic;
use crate::cassandra::{MAX_CASSANDRA_TTL_SECS, TABLE_PEER_DIRECTORY};
use crate::peer::router::PeerId;
use crate::peer::router::directory::{PeerDirectory, RegistrationTtl};
use crate::state_reader::PartitionCount;
use crate::subsystem::SubsystemName;
use crate::test_util::{TEST_KEYSPACE, TEST_RUNTIME, integration_test_count, test_cassandra_store};
use crate::tracing::init_test_logging;
use color_eyre::Result;
use color_eyre::eyre::{ensure, eyre};
use quickcheck::{QuickCheck, TestResult};
use scylla::statement::Consistency;
use std::time::Duration;
use tokio::time::{Instant, interval};
use uuid::Uuid;

/// The Cassandra directory answers each trace as the map oracle answers it.
#[test]
fn prop_cassandra_directory_matches_the_model() {
    fn property(trace: DirectoryTrace) -> TestResult {
        finish(TEST_RUNTIME.block_on(async move {
            let cassandra = cassandra_directory(STABLE_LEASE).await?;
            let cassandra_answers = run_directory_trace(&cassandra, &trace).await?;
            let expected = expected_answers(&trace);

            if let Some(divergence) = first_divergence(&trace, &cassandra_answers, &expected) {
                return Err(eyre!("Cassandra and model: {divergence}"));
            }
            Ok(())
        }))
    }

    init_test_logging();
    QuickCheck::new()
        .tests(integration_test_count(10))
        .quickcheck(property as fn(DirectoryTrace) -> TestResult);
}

/// A replacement within a group is unambiguous. A second group is not.
#[test]
fn ambiguous_query_owners() -> Result<()> {
    TEST_RUNTIME.block_on(async {
        let directory = cassandra_directory(STABLE_LEASE).await?;
        let name = SubsystemName::try_new(Uuid::new_v4().to_string())?;
        let topic = Topic::from("queries");
        for (group, ambiguous) in [("one", false), ("one", false), ("two", true)] {
            let owner = (PeerId::new(), Uuid::new_v4());
            directory
                .advertise(&name, group, topic, 0, PartitionCount::MIN, owner)
                .await?;
            assert_eq!(
                directory.owner(&name, topic, 0).await?,
                (!ambiguous).then_some(owner),
                "wrong owner after group {group}"
            );
        }
        Ok(())
    })
}

/// Cassandra preserves long labels.
#[test]
fn cassandra_directory_preserves_long_labels() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME
        .block_on(async { run_long_label_case(&cassandra_directory(STABLE_LEASE).await?).await })
}

/// Repeated deletion stays harmless in the Cassandra directory.
#[test]
fn cassandra_directory_deregisters_idempotently() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        run_idempotent_deregister_case(&cassandra_directory(STABLE_LEASE).await?).await
    })
}

/// A registration lives on a lease and nothing else. Every cell a peer writes
/// carries a TTL inside the lease, and past the lease with no refresh the peer
/// row is gone — so resolution finds nothing and the peer reads as unreachable
/// rather than as a stale address to dial.
#[test]
fn registration_cells_carry_a_ttl_and_expire() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let directory = cassandra_directory(RegistrationTtl::MIN).await?;
        let session = test_cassandra_store().await?.session();
        let peer = PeerId::new();
        let written = registration(peer);
        directory.register(&written).await?;

        // Only non-NULL regular columns are asked. `TTL()` of a NULL column is
        // NULL. `TTL()` cannot read a primary-key column.
        let leases = session
            .query_unpaged(
                format!(
                    "SELECT TTL(direct_socket_address), TTL(hostname), TTL(network) FROM \
                     {TEST_KEYSPACE}.{TABLE_PEER_DIRECTORY} WHERE peer_id = ?"
                ),
                (Uuid::from(peer),),
            )
            .await?
            .into_rows_result()?
            .maybe_first_row::<(Option<i32>, Option<i32>, Option<i32>)>()?
            .ok_or_else(|| eyre!("a registration just written must have a row"))?;
        let lease_seconds = directory.ttl().seconds();
        for lease in [leases.0, leases.1, leases.2] {
            let lease = lease.ok_or_else(|| eyre!("a registered cell carries no lease"))?;
            ensure!(
                (1_i32..=lease_seconds).contains(&lease),
                "a cell's lease must be inside the registration lease, not {lease}s"
            );
        }

        // Server expiry emits no event, so a bounded poll is the available
        // observation. The deadline is a hang guard. The absence is the test.
        let deadline = Instant::now() + Duration::from_mins(1);
        let mut ticker = interval(Duration::from_millis(200));
        loop {
            ticker.tick().await;
            let resolved = directory.read(peer).await?;
            if resolved.is_none() {
                break;
            }
            ensure!(
                Instant::now() < deadline,
                "the registration outlived its lease: peer {resolved:?}"
            );
        }
        Ok(())
    })
}

/// An unusable Cassandra row reads as absent.
#[test]
fn unusable_row_reads_as_absent() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let directory = cassandra_directory(STABLE_LEASE).await?;
        let store = test_cassandra_store().await?;
        let query = format!(
            "INSERT INTO {TEST_KEYSPACE}.{TABLE_PEER_DIRECTORY} (peer_id, direct_socket_address, \
             advertised_connect, hostname) VALUES (?, ?, ?, ?) USING TTL 300"
        );
        for (direct, advertised, reason) in [
            (None, None, "has no direct endpoint"),
            (
                Some("http://[invalid"),
                None,
                "has an invalid direct endpoint",
            ),
            (
                Some("http://direct.example"),
                Some("http://[invalid"),
                "has an invalid advertised endpoint",
            ),
        ] {
            let peer = PeerId::new();
            store
                .session()
                .query_unpaged(
                    query.as_str(),
                    (Uuid::from(peer), direct, advertised, "invalid-row"),
                )
                .await?;
            assert!(
                directory.read(peer).await?.is_none(),
                "a row that {reason} must not resolve"
            );
        }
        Ok(())
    })
}

/// Every directory statement runs at `LOCAL_ONE`, so no read or write on the
/// response path pays an inter-datacentre round trip.
#[test]
fn directory_statements_run_at_local_one() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let directory = cassandra_directory(STABLE_LEASE).await?;
        for consistency in directory.statement_consistencies() {
            assert_eq!(
                consistency,
                Some(Consistency::LocalOne),
                "every directory statement must run at LOCAL_ONE"
            );
        }
        Ok(())
    })
}

/// A lease exists only inside the range the type publishes, and it carries
/// at least what the caller asked for. Outside that range there is no
/// [`RegistrationTtl`] at all, so no configuration and no write can hold one.
///
/// The values are fixed because a generator rarely reaches exact boundaries.
#[test]
fn a_lease_exists_only_inside_its_range() -> Result<()> {
    let second = Duration::from_secs(1);
    for (asked, stored) in [
        (RegistrationTtl::MIN, RegistrationTtl::MIN),
        (
            RegistrationTtl::MIN + Duration::from_millis(500),
            RegistrationTtl::MIN + second,
        ),
        (
            RegistrationTtl::DEFAULT.duration(),
            RegistrationTtl::DEFAULT.duration(),
        ),
        (
            Duration::from_secs(MAX_CASSANDRA_TTL_SECS as u64),
            Duration::from_secs(MAX_CASSANDRA_TTL_SECS as u64),
        ),
    ] {
        let ttl = RegistrationTtl::try_from(asked)?;
        assert_eq!(
            ttl.duration(),
            stored,
            "a lease must not expire before the requested duration"
        );
    }
    for refused in [
        Duration::ZERO,
        RegistrationTtl::MIN.saturating_sub(second),
        Duration::from_secs(MAX_CASSANDRA_TTL_SECS as u64) + second,
    ] {
        assert!(
            RegistrationTtl::try_from(refused).is_err(),
            "{refused:?} is outside the accepted range but converted"
        );
    }
    Ok(())
}
