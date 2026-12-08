use std::future::Future;
use tokio::sync::watch;

// Tracks detached background tasks (e.g. websocket tunnels) so shutdown can
// cancel them and wait for the last one to finish before the process exits.
#[derive(Clone)]
pub(crate) struct TaskTracker {
    active: watch::Sender<usize>,
    shutdown: watch::Sender<bool>,
}

impl TaskTracker {
    pub(crate) fn new() -> Self {
        Self {
            active: watch::Sender::new(0),
            shutdown: watch::Sender::new(false),
        }
    }

    pub(crate) fn spawn(&self, future: impl Future<Output = ()> + Send + 'static) {
        self.active.send_modify(|count| *count += 1);
        let active = self.active.clone();
        let mut shutdown = self.shutdown.subscribe();
        tokio::spawn(async move {
            tokio::select! {
                _ = future => {}
                _ = shutdown.wait_for(|initiated| *initiated) => {}
            }
            active.send_modify(|count| *count -= 1);
        });
    }

    pub(crate) fn initiate_shutdown(&self) {
        self.shutdown.send_replace(true);
    }

    pub(crate) async fn wait_idle(&self) {
        let mut active = self.active.subscribe();
        let _ = active.wait_for(|count| *count == 0).await;
    }
}

impl Default for TaskTracker {
    fn default() -> Self {
        Self::new()
    }
}
