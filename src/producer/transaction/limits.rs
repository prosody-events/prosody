//! Use the same record and offset budgets before checkout and at configuration
//! time.

use crate::consumer::CallLimitError;
pub(crate) const MAX_BYTES: usize = 8 * 1024 * 1024;

pub(crate) fn metadata_budget(records: usize) -> usize {
    128 * 1024 - 3 - 16 * records.min(1024)
}

pub(crate) fn check_call(
    limit: usize,
    records: usize,
    bytes: usize,
    topics: usize,
) -> Result<(), CallLimitError> {
    for (field, required, available) in [
        ("records", records, limit),
        ("bytes", bytes, MAX_BYTES),
        ("topics", topics, 32),
    ] {
        if required > available {
            return Err(CallLimitError {
                field,
                required,
                available,
            });
        }
    }
    Ok(())
}
