//! One at a time on a volume, within the agent.
//!
//! `NodePublishVolume` and the node that gives the volume out for its last copy both read the
//! volume from the API server and then act on what they read: the one mounts it for a pod, the
//! other reads it for the node it is sent to. Each does both under the lock of the volume, so
//! either the mount comes first and the copy sees it, or the copy comes first and the mount
//! sees that the volume is sent elsewhere.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::OwnedMutexGuard;

static VOLUMES: Mutex<Option<HashMap<String, Arc<tokio::sync::Mutex<()>>>>> = Mutex::new(None);

/// Waits until nobody else has the lock of `volume`, and keeps it until the result is dropped.
pub async fn volume(volume: &str) -> OwnedMutexGuard<()> {
    let lock = {
        let mut volumes = VOLUMES.lock().unwrap_or_else(PoisonError::into_inner);
        let volumes = volumes.get_or_insert_with(HashMap::new);
        // A lock nobody holds or waits for is known only here: it goes, or the locks of every
        // volume the node ever had would stay.
        volumes.retain(|_, lock| Arc::strong_count(lock) > 1);
        volumes.entry(volume.to_string()).or_default().clone()
    };
    lock.lock_owned().await
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn volume_is_locked_by_one_at_a_time_and_another_volume_is_not_held_up() {
        let first = volume("pv-locked").await;
        let _other = volume("pv-other").await;
        let mut second = tokio::spawn(async { drop(volume("pv-locked").await) });
        let waited = tokio::time::timeout(Duration::from_millis(50), &mut second).await;
        assert!(waited.is_err(), "the second waits for the first");
        drop(first);
        second.await.unwrap();
        // Nobody has the lock any more: the next one that asks leaves no trace of it.
        drop(volume("pv-another").await);
        let known = VOLUMES.lock().unwrap().as_ref().unwrap().contains_key("pv-locked");
        assert!(!known);
    }
}
