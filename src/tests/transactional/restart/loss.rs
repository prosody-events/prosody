//! A gap in the middle of a batch must not move a survivor to another slot.

use super::*;

#[test]
fn recovery_keeps_only_surviving_outputs_across_another_crash() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        for missing in [&[1][..], &[0, 1, 2]] {
            let name = format!("tx_restart_loss_{}", missing.len());
            let broker = Broker::default();
            let setup = Setup {
                gated: &[LEDGER, INDEX],
                sends: 3,
                keys: Keys::Index,
                ..Setup::new(&name, broker.clone())
            };
            let call = setup.call();
            let mut dispatch = Dispatch::start(setup).await?;
            stop_at(&dispatch, Crash::OnePromoted).await?;
            let mut owner = broker.restarted();
            dispatch.handle.abort();
            drop((&mut dispatch.handle).await);
            owner.expire();
            let mut expected = broker.sent();
            owner.remove_outputs(missing);
            for &slot in missing.iter().rev() {
                expected.remove(slot);
            }
            let store = Gated::over(dispatch.decisions.clone(), Limits::DEFAULT);
            if !expected.is_empty() {
                owner =
                    interrupted(&dispatch, &owner, &store, &name, Interrupt::AfterUpdate).await?;
                owner.expire();
            }
            let before = broker.begins();
            let never = pending::<Result<()>>();
            ensure!(
                recover(
                    &dispatch,
                    &owner,
                    &store,
                    &format!("{name}_last"),
                    VERSION,
                    never
                )
                .await?
                .is_none()
            );
            ensure!(broker.committed() == expected);
            ensure!(broker.begins() == before + usize::from(!expected.is_empty()));
            settled(&dispatch, &call, &store).await?;
        }
        Ok(())
    })
}
