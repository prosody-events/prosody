//! Return a producer only after a confirmed commit. Release idle producers
//! outside the pool lock.

use super::{Arc, Duration, Instant, Pool, Sender, spawn_blocking};

use tokio::time::sleep;

pub(super) fn release(pool: &Arc<Pool>, sender: Sender) {
    pool.idle.lock().push((Instant::now(), sender));
    pool.sweep.get_or_init(|| {
        let pool = Arc::downgrade(pool);
        tokio::spawn(async move {
            loop {
                sleep(Duration::from_secs(60)).await;
                let Some(pool) = pool.upgrade() else {
                    return;
                };
                if let Err(error) = spawn_blocking(move || expire(&pool, Instant::now())).await {
                    tracing::error!(%error,"Prosody could not release idle producers.");
                }
            }
        })
    });
}

pub(super) fn expire(pool: &Pool, now: Instant) {
    let mut idle = pool.idle.lock();
    let expired =
        idle.partition_point(|(at, _)| now.duration_since(*at) >= Duration::from_secs(300));
    if expired > 0 {
        let removed: Vec<_> = idle.drain(..expired).collect();
        drop(idle);
        drop(removed);
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        if let Some(task) = self.sweep.get() {
            task.abort();
        }
    }
}
