//! Locks of volumes inside the agent: one task at a time works on a volume.
//!
//! Two places read the `LocalPathVolume` from the API server and then act on what they read.
//! `NodePublishVolume` mounts the volume for a pod. The code that serves the last copy of a volume
//! lets the node that the volume moves to read it. Each of them does both steps under the lock of
//! the volume. So either the mount comes first and the copy sees it, or the copy comes first and
//! the mount sees that the volume is being moved to another node.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::OwnedMutexGuard;

static VOLUMES: Mutex<Option<HashMap<String, Arc<tokio::sync::Mutex<()>>>>> = Mutex::new(None);

/// Waits until nobody else holds the lock of `volume`. The caller holds the lock until it drops the
/// returned guard.
pub async fn volume(volume: &str) -> OwnedMutexGuard<()> {
    let lock = {
        let mut volumes = VOLUMES.lock().unwrap_or_else(PoisonError::into_inner);
        let volumes = volumes.get_or_insert_with(HashMap::new);
        // Only this map refers to a lock that nobody holds or waits for. Such a lock is removed, or
        // the map would keep the lock of every volume that the node ever had.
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
        // Nobody holds the lock any more: the next call, for any volume, removes it from the map.
        drop(volume("pv-another").await);
        let known = VOLUMES.lock().unwrap().as_ref().unwrap().contains_key("pv-locked");
        assert!(!known);
    }
}
