//! Small runtime helpers.

use tokio::task::JoinHandle;

/// Aborts the wrapped task when dropped, so helper tasks (socket readers and
/// writers) never outlive the connection future that spawned them.
pub(crate) struct AbortOnDrop<T>(pub JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}
