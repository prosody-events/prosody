//! A permanent refusal leaves the earlier state intact. The next input on the
//! key must progress.

use super::*;

#[test]
fn rejection_releases_the_key_without_a_state_change() -> Result<()> {
    TEST_RUNTIME.block_on(async {
        for mode in [Workload::Transactional, Workload::Commit] {
            let (source, admin) = create_topic_with_partitions(1).await?;
            let mut output = Output::open().await?;
            let client = pipeline_with_transactions::<Writer>(&[source], &[source]).await?;
            let result = run_pair(&client, mode, source, &mut output).await;
            let stopped = client.shutdown().await;
            let closed = output.close().await;
            admin.delete_topic(&source).await?;
            result?;
            stopped?;
            closed?;
        }
        Ok(())
    })
}

async fn run_pair(
    client: &CassandraHighLevelClient<Writer>,
    mode: Workload,
    source: Topic,
    output: &mut Output,
) -> Result<()> {
    let (handler, mut settled) = writer(client, mode, 2, output.topic).await?;
    for seq in [0_u64, 1] {
        let input =
            json!({"id":Uuid::new_v4().to_string(),"seq":seq,"reject":seq==0,"check":seq==1});
        client.send(source, "key", input).await?;
    }
    client.subscribe(handler).await?;
    let (key, payload) = output.next().await?;
    ensure!(
        key == "key" && payload["seq"] == 1_u64,
        "the wrong output committed"
    );
    ensure!(expect_event(&mut settled, GUARD).await?.is_ok());
    output.markers().await?;
    ensure!(output.read == 2, "unexpected output count");
    Ok(())
}
