//! Joined transactions at supplied budgets larger than 8,192 records.

use super::pool::{End, joined};
use color_eyre::Result;
use color_eyre::eyre::WrapErr;
use tokio::runtime::Builder;

/// The supplied record budgets: one record over the least client capacity,
/// the release requirement, and the candidate maximum.
const BUDGETS: [usize; 3] = [8_193, 10_000, 16_384];

/// The bytes of each budget: the least client capacity.
const BYTES: usize = 64 * 1024 * 1024;

/// [`joined`] at each large budget and each end. Run A is one whole call that
/// fills the budget but one record, and it reserves before checkout. Run B
/// adds the last record.
#[test]
fn large_budgets_hold_whole_calls() -> Result<()> {
    for records in BUDGETS {
        let mut call = vec![None; records - 2];
        call.push(Some(8));
        let runs = [call, vec![None]];
        for end in [End::Commit, End::Abort, End::Full, End::Drop] {
            let runtime = Builder::new_current_thread().enable_time().build()?;
            runtime
                .block_on(joined(&runs, BYTES, end))
                .wrap_err_with(|| format!("{records} records, {end:?}"))?;
        }
    }
    Ok(())
}
