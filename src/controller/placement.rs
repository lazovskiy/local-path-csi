//! Node labels of volumes: they decide where the pods of a volume can be scheduled.
//!
//! The PersistentVolume of a volume requires a node that has the label of the volume, and requires
//! nothing else. This module decides which nodes have the label. It decides from the
//! `LocalPathVolume`s and from the state of the cluster, so the labels hold no information of their
//! own. A wrong label only makes a pod wait. It never lets a volume be mounted on a node that does
//! not hold its data: `publish` still refuses that.
//!
//! Any part of the driver that needs a label on a node adds it. Only the leader controller removes
//! labels.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use futures_util::future::join_all;
use k8s_openapi::api::core::v1::{
    NodeSelector, NodeSelectorRequirement, NodeSelectorTerm, PersistentVolume, VolumeNodeAffinity,
};
use tokio::sync::watch;
use tonic::Status;

use super::{ControllerService, capacity};
use crate::store::{Claimant, ClusterNode};
use crate::{api, events, store};

/// How often the labels are checked when no watched object changes. An agent that stops reporting
/// changes nothing that is watched, so only this timer notices it.
const LOOK_EVERY: Duration = Duration::from_secs(10);
/// The minimum time between two checks: the agents write the status of their volumes all the time.
const LOOK_APART: Duration = Duration::from_millis(100);

/// Returns the node affinity for the PersistentVolume of volume `name`: a node that has the label
/// of the volume. It is the same for any mobility.
pub fn node_affinity(name: &str) -> VolumeNodeAffinity {
    let label = NodeSelectorRequirement {
        key: crate::placement_label(name),
        operator: "In".into(),
        values: Some(vec![crate::PLACEMENT_VALUE.to_string()]),
    };
    VolumeNodeAffinity {
        required: Some(NodeSelector {
            node_selector_terms: vec![NodeSelectorTerm { match_expressions: Some(vec![label]), match_fields: None }],
        }),
    }
}

/// Returns `true` when the PersistentVolume requires the label of its volume. Returns `false` for a
/// PersistentVolume from an older version of the driver, which required a named node or any node
/// with storage.
pub fn follows_label(volume: &PersistentVolume) -> bool {
    let name = volume.metadata.name.as_deref().unwrap_or_default();
    let affinity = volume.spec.as_ref().and_then(|spec| spec.node_affinity.as_ref());
    affinity == Some(&node_affinity(name))
}

/// The input for the decision about the labels.
#[derive(Debug, Clone, Default)]
pub struct Picture {
    pub volumes: Vec<api::LocalPathVolume>,
    pub operations: Vec<api::LocalCSIAgentOperation>,
    /// The reports of the agents: which nodes have an agent, and the space in their pools.
    pub agents: Vec<api::LocalPathNode>,
    pub nodes: Vec<ClusterNode>,
    /// The attachments that the cluster wants, as `(volume, node)`.
    pub attachments: Vec<(String, String)>,
    /// The pods that mount the volumes and have not finished, sorted by name.
    pub pods: Vec<Claimant>,
    pub unix_now: u64,
    pub agent_timeout_seconds: u64,
}

/// Why a `Floating` volume is released from the node that holds its data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Cause {
    /// The node is closed for scheduling.
    Closed,
    /// A pod with this name mounts the volume, and the scheduler finds no node for the pod.
    Stuck(String),
}

/// The decision: where the labels must be.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Wanted {
    /// For each volume, the nodes that must have its label.
    pub nodes: BTreeMap<String, BTreeSet<String>>,
    /// The volumes that are released from the node that holds their data, and why. A released
    /// volume also has its label on other nodes, when they have space for it.
    pub released: BTreeMap<String, Cause>,
}

fn name_of(volume: &api::LocalPathVolume) -> &str {
    volume.metadata.name.as_deref().unwrap_or_default()
}

impl Picture {
    fn agent(&self, node: &str) -> Option<&api::LocalPathNode> {
        self.agents.iter().find(|agent| agent.metadata.name.as_deref() == Some(node))
    }

    /// Returns `true` when the agent of the node reports in time and can do copy operations, so it
    /// can send or receive a copy.
    fn reporting(&self, node: &str) -> bool {
        let status = self.agent(node).and_then(|agent| agent.status.as_ref());
        let age = status.and_then(|status| status.report_age(self.unix_now));
        age.is_some_and(|age| age <= self.agent_timeout_seconds)
            && status.is_some_and(|status| status.capabilities.iter().any(|c| c == api::CAPABILITY_OPERATIONS))
    }

    fn attached(&self, volume: &api::LocalPathVolume) -> bool {
        let recorded = volume.status.as_ref().is_some_and(|status| status.attached_node.is_some());
        recorded || self.attachments.iter().any(|(attached, _)| attached == name_of(volume))
    }

    /// Returns `true` when a migration copies the volume or is moving it to its target node.
    fn migrated(&self, volume: &api::LocalPathVolume) -> bool {
        let name = name_of(volume);
        self.operations.iter().any(|op| {
            op.spec.volume == name
                && op.of_a_migration()
                && matches!(op.spec.kind, api::OperationType::Copy | api::OperationType::Sync)
                && op.chain_open(&self.operations)
        })
    }

    /// Returns `true` when a migration has any operation for the volume, finished or not. The
    /// migration then decides where the pods of the volume run, and it evicts a pod on the wrong
    /// node.
    fn in_a_migration(&self, volume: &api::LocalPathVolume) -> bool {
        self.operations.iter().any(|op| op.spec.volume == name_of(volume) && op.of_a_migration())
    }

    /// Returns `true` when the volume can move to another node after a pod. The volume must be
    /// `Floating` and `Ready`, it must not be moving already, and the agent of its node must be
    /// able to send it.
    fn movable(&self, volume: &api::LocalPathVolume) -> bool {
        volume.spec.mobility == api::Mobility::Floating
            && volume.metadata.deletion_timestamp.is_none()
            && volume.destination().is_none()
            && !volume.brought_back()
            && volume.phase() == Some(api::Phase::Ready)
            && !self.migrated(volume)
            && self.reporting(volume.data_node())
    }

    /// Returns the pods that mount the volume.
    fn pods_of<'a>(&'a self, volume: &'a api::LocalPathVolume) -> impl Iterator<Item = &'a Claimant> {
        self.pods.iter().filter(|pod| pod.volumes.iter().any(|mounted| mounted == name_of(volume)))
    }

    /// Returns the volumes that are released from the node that holds their data, and why.
    fn released(&self) -> BTreeMap<String, Cause> {
        let mut released = BTreeMap::new();
        let closed = |node: &str| self.nodes.iter().any(|seen| seen.name == node && seen.closed);
        for volume in self.volumes.iter().filter(|volume| self.movable(volume)) {
            // A volume in use stays for the pod that uses it, even when another pod waits.
            let waiting = || self.pods_of(volume).find(|pod| pod.unschedulable).filter(|_| !self.attached(volume));
            let cause = if closed(volume.data_node()) {
                Cause::Closed
            } else if let Some(pod) = waiting() {
                Cause::Stuck(pod.name.clone())
            } else {
                continue;
            };
            released.insert(name_of(volume).to_string(), cause);
        }
        released
    }

    /// Returns the nodes that each released volume may move to. No node is offered more volumes
    /// than it has space for. All volumes of one pod are offered the same nodes, so that a pod is
    /// never scheduled to a node where one of its volumes does not fit.
    fn promised(&self, released: &BTreeMap<String, Cause>) -> BTreeMap<String, BTreeSet<String>> {
        // The volumes of one pod on one node form a group. A volume that no pod mounts is a group
        // of its own.
        let mut groups: BTreeMap<(String, String), Vec<&api::LocalPathVolume>> = BTreeMap::new();
        for volume in self.volumes.iter().filter(|volume| released.contains_key(name_of(volume))) {
            let pod = self.pods_of(volume).next().map(|pod| format!("pod {}/{}", pod.namespace, pod.name));
            let key = pod.unwrap_or_else(|| format!("volume {}", name_of(volume)));
            groups.entry((volume.data_node().to_string(), key)).or_default().push(volume);
        }
        // Groups that already have labels on other nodes come first: an earlier offer stays valid
        // while the space is there, even when other volumes need it too. The other groups follow in
        // the order of their names.
        let holds = |volume: &&api::LocalPathVolume| {
            let elsewhere = |node: &&ClusterNode| node.name != volume.data_node();
            self.nodes.iter().filter(elsewhere).any(|node| node.volumes.contains(name_of(volume)))
        };
        let mut groups: Vec<Vec<&api::LocalPathVolume>> = groups.into_values().collect();
        for group in &mut groups {
            group.sort_by_key(|volume| name_of(volume));
        }
        groups.sort_by_key(|group| (!group.iter().any(holds), name_of(group[0])));

        let mut room: BTreeMap<(&str, &str), Option<u64>> = BTreeMap::new();
        let mut promised: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for group in groups {
            let source = group[0].data_node();
            let mut needed: BTreeMap<&str, u64> = BTreeMap::new();
            for volume in &group {
                *needed.entry(volume.spec.pool.as_str()).or_default() += volume.spec.size_bytes;
            }
            let open = |node: &&ClusterNode| !node.closed && node.name != source && self.reporting(&node.name);
            for node in self.nodes.iter().filter(open) {
                let node_name = node.name.as_str();
                for pool in needed.keys() {
                    let (volumes, operations) = (&self.volumes, &self.operations);
                    let (now, timeout) = (self.unix_now, self.agent_timeout_seconds);
                    let agent = self.agent(node_name);
                    let counted = || capacity::room_in_pool(agent, volumes, operations, node_name, pool, now, timeout);
                    room.entry((node_name, *pool)).or_insert_with(|| counted().ok());
                }
                let left = |pool: &str| room.get(&(node_name, pool)).copied().flatten();
                if !needed.iter().all(|(pool, bytes)| left(pool).is_some_and(|left| left >= *bytes)) {
                    continue;
                }
                // A volume moves only between two pools of the same backend.
                if !group.iter().all(|volume| capacity::fits(self.agent(node_name), volume).is_ok()) {
                    continue;
                }
                for (pool, bytes) in &needed {
                    if let Some(Some(left)) = room.get_mut(&(node_name, *pool)) {
                        *left -= bytes;
                    }
                }
                for volume in &group {
                    promised.entry(name_of(volume).to_string()).or_default().insert(node.name.clone());
                }
            }
        }
        promised
    }
}

/// Returns where the labels of the volumes must be.
///
/// - Every volume has its label on the node that holds its data, and on the node it is attached to.
/// - A moving volume also has it on the target node (`spec.node`).
/// - A `Floating` volume also has it on the nodes that its pods are bound to, and on the nodes that
///   the cluster wants it attached to.
/// - A released `Floating` volume also has it on the nodes that have space for it. A volume is
///   released when its node is closed for scheduling, or when the scheduler finds no node for a pod
///   that mounts it.
/// - A volume that a migration is moving to its target node has it on the target node only. A pod
///   that is created from then on is scheduled there and waits for the volume.
pub fn wanted(picture: &Picture) -> Wanted {
    let released = picture.released();
    let mut promised = picture.promised(&released);
    let mut nodes = BTreeMap::new();
    for volume in &picture.volumes {
        let name = name_of(volume);
        if name.is_empty() {
            continue;
        }
        let mut on = BTreeSet::new();
        if let Some(migration) = volume.migration(picture.operations.iter()) {
            on.insert(migration.spec.node.clone());
        } else {
            on.insert(volume.data_node().to_string());
            on.extend(volume.destination().map(str::to_string));
            // The kubelet checks the labels every time it mounts the volume. After a restart it
            // mounts the volume again for the running pods, so the attached node keeps the label.
            on.extend(volume.status.as_ref().and_then(|status| status.attached_node.clone()));
            if volume.spec.mobility == api::Mobility::Floating {
                // A pod that was bound to a node while the volume was released is there before the
                // cluster asks for the attachment. The node of the pod keeps the label meanwhile.
                if !picture.in_a_migration(volume) {
                    on.extend(picture.pods_of(volume).filter_map(|pod| pod.node.clone()));
                }
                let asked = picture.attachments.iter().filter(|(attached, _)| attached == name);
                on.extend(asked.map(|(_, node)| node.clone()));
            }
            on.extend(promised.remove(name).unwrap_or_default());
        }
        nodes.insert(name.to_string(), on);
    }
    Wanted { nodes, released }
}

/// The labels to add to a node and to remove from it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Change {
    pub add: Vec<String>,
    pub remove: Vec<String>,
}

/// Returns, for each node, the changes that bring the labels to where `wanted` says. A node that is
/// not in the cluster gets no change.
pub fn changes(wanted: &Wanted, nodes: &[ClusterNode]) -> BTreeMap<String, Change> {
    let mut changes = BTreeMap::new();
    for node in nodes {
        let here = |volume: &str| wanted.nodes.get(volume).is_some_and(|on| on.contains(&node.name));
        let missing = wanted.nodes.keys().filter(|volume| here(volume) && !node.volumes.contains(*volume));
        let carried = node.volumes.iter().chain(&node.mislabelled);
        let change = Change {
            add: missing.cloned().collect(),
            remove: carried.filter(|volume| !here(volume)).cloned().collect(),
        };
        if change != Change::default() {
            changes.insert(node.name.clone(), change);
        }
    }
    changes
}

impl<S: store::Store> ControllerService<S> {
    async fn picture(&self) -> Result<Picture, Status> {
        // Read the labels first and the volumes after them. Then the labels can be older than the
        // volumes, but never the reverse. With older labels, a label is at worst added or removed
        // one pass later. With older volumes, a label that was just corrected would be changed back
        // to what the old state of the volume asks for.
        let nodes = self.store.cluster_nodes().await?;
        Ok(Picture {
            nodes,
            volumes: self.store.volumes().await?,
            operations: self.store.operations().await?,
            agents: self.store.nodes().await?,
            attachments: self.store.attachments().await?,
            pods: self.store.claimants().await?,
            unix_now: crate::unix_now(),
            agent_timeout_seconds: self.agent_timeout.as_secs(),
        })
    }

    /// Puts the labels of these volumes where they must be now, and returns when the labels are
    /// written. The caller has just decided where the pods of the volumes must go, and stops the
    /// pods next. Only the leader controller may call it, because it removes labels.
    pub(super) async fn settle(&self, volumes: &[&str]) -> Result<(), Status> {
        let picture = self.picture().await?;
        let wanted = wanted(&picture);
        let mut changes: BTreeMap<&str, Change> = BTreeMap::new();
        for name in volumes {
            let Some(on) = wanted.nodes.get(*name) else { continue };
            // Add the label again even where the watch already shows it: the watch may be stale.
            for node in on {
                changes.entry(node.as_str()).or_default().add.push(name.to_string());
            }
            let carries = |node: &&ClusterNode| node.volumes.contains(*name) || node.mislabelled.contains(*name);
            for node in picture.nodes.iter().filter(carries).filter(|node| !on.contains(&node.name)) {
                changes.entry(node.name.as_str()).or_default().remove.push(name.to_string());
            }
        }
        let written = changes.iter().map(|(node, change)| self.store.label_node(node, &change.add, &change.remove));
        for written in join_all(written).await {
            written?;
        }
        Ok(())
    }

    /// Adds the label of the volume to `node`, so that a pod of the volume can be scheduled there.
    pub(super) async fn admit_to(&self, volume: &str, node: &str) -> Result<(), Status> {
        Ok(self.store.label_node(node, &[volume.to_string()], &[]).await?)
    }

    /// Puts the labels of all volumes where they must be, and removes the labels of deleted
    /// volumes.
    pub(super) async fn place_once(&self) -> Result<(), Status> {
        let picture = self.picture().await?;
        let wanted = wanted(&picture);
        let mut changes = changes(&wanted, &picture.nodes);
        // A label of a volume that the watch does not show: either the volume is deleted, or
        // another replica created it a moment ago and labelled its node. The label is kept when the
        // API server still has the volume.
        let unknown = |volume: &&String| !wanted.nodes.contains_key(*volume);
        let unknown: BTreeSet<String> =
            changes.values().flat_map(|change| &change.remove).filter(unknown).cloned().collect();
        for volume in unknown {
            if self.store.volume_exists(&volume).await? {
                for change in changes.values_mut() {
                    change.remove.retain(|removed| *removed != volume);
                }
            }
        }
        // Write all changes at the same time. The scheduler picks up a waiting pod at the first
        // label it sees, and considers only the nodes that have the label by then.
        let written = changes.iter().map(|(node, change)| async move {
            let done = self.store.label_node(node, &change.add, &change.remove).await;
            (node, change, done)
        });
        let mut opened: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        for (node, change, done) in join_all(written).await {
            match done {
                Ok(()) => {
                    tracing::info!(%node, added = ?change.add, removed = ?change.remove, "the volume labels of the node are changed");
                    for volume in change.add.iter().filter(|volume| wanted.released.contains_key(*volume)) {
                        opened.entry(volume.as_str()).or_default().push(node.as_str());
                    }
                }
                Err(e) => tracing::warn!(%node, error = %e, "cannot change the volume labels of the node"),
            }
        }
        let Some(events) = &self.events else { return Ok(()) };
        for (name, nodes) in opened {
            let Some(volume) = picture.volumes.iter().find(|volume| name_of(volume) == name) else { continue };
            // Do not report the node that holds the data: the volume may have moved there after a
            // pod.
            let nodes: Vec<&str> = nodes.into_iter().filter(|node| *node != volume.data_node()).collect();
            if nodes.is_empty() {
                continue;
            }
            let source = volume.data_node();
            let (action, why) = match &wanted.released[name] {
                Cause::Closed => ("NodeClosed", format!("node {source} is closed for scheduling")),
                Cause::Stuck(pod) => ("PodNotScheduled", format!("pod {pod} cannot be scheduled to node {source}")),
            };
            let note = format!("{why}: the volume may move to {}", nodes.join(", "));
            events.volume(volume, &events::Notice::normal("VolumeReleased", &note).acting(action)).await;
        }
        Ok(())
    }

    /// Keeps the node labels where the volumes need them, in a loop, while this controller is the
    /// leader and until the process is told to stop.
    pub async fn place(self: Arc<Self>, mut leading: watch::Receiver<bool>) {
        loop {
            if leading.wait_for(|leads| *leads).await.is_err() {
                return;
            }
            if let Err(e) = self.place_once().await {
                tracing::warn!(error = %e.message(), "cannot put the volume labels of the nodes in place");
            }
            if self.pause(LOOK_APART).await.is_err() {
                return;
            }
            tokio::select! {
                _ = self.store.placement_changed() => {}
                stopped = self.pause(LOOK_EVERY) => if stopped.is_err() { return },
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GIB: u64 = 1 << 30;
    const NOW: u64 = 100_000;
    const TIMEOUT: u64 = 120;

    /// Returns a ready volume of `size` in pool `default`, with its data on `node`. Its claim is
    /// `<name>` in namespace `shop`.
    fn volume(name: &str, node: &str, mobility: api::Mobility, size: u64) -> api::LocalPathVolume {
        let spec = serde_json::json!({
            "pool": "default", "sizeBytes": size, "node": node, "dirMode": "0770",
            "claim": {"namespace": "shop", "name": name},
        });
        let spec = api::LocalPathVolumeSpec { mobility, ..serde_json::from_value(spec).unwrap() };
        let mut volume = api::LocalPathVolume::new(name, spec);
        volume.metadata.generation = Some(1);
        volume.status = Some(api::LocalPathVolumeStatus {
            node: Some(node.to_string()),
            phase: Some(api::Phase::Ready),
            ..Default::default()
        });
        volume
    }

    fn floating(name: &str, node: &str) -> api::LocalPathVolume {
        volume(name, node, api::Mobility::Floating, GIB)
    }

    fn pinned(name: &str, node: &str) -> api::LocalPathVolume {
        volume(name, node, api::Mobility::Pinned, GIB)
    }

    fn attached(mut volume: api::LocalPathVolume, node: &str) -> api::LocalPathVolume {
        volume.status.as_mut().unwrap().attached_node = Some(node.to_string());
        volume
    }

    fn sent_to(mut volume: api::LocalPathVolume, node: &str) -> api::LocalPathVolume {
        volume.spec.node = node.to_string();
        volume
    }

    /// Returns the report of an agent that can do copy operations. The report was made `age`
    /// seconds ago and has these pools as `(name, allocatable bytes)`.
    fn agent(node: &str, age: u64, pools: &[(&str, u64)]) -> api::LocalPathNode {
        let pool = |(name, bytes): &(&str, u64)| api::PoolStatus {
            name: name.to_string(),
            path: format!("/mnt/{name}"),
            state: api::PoolState::Ready,
            quota: true,
            fs_type: Some("xfs".into()),
            capacity_bytes: *bytes,
            allocatable_bytes: *bytes,
            available_bytes: *bytes,
            backend: Default::default(),
            message: None,
        };
        let mut agent = api::LocalPathNode::new(node, Default::default());
        agent.status = Some(api::LocalPathNodeStatus {
            reported_at: Some(api::time(NOW - age)),
            capabilities: vec![api::CAPABILITY_OPERATIONS.to_string()],
            pools: pools.iter().map(pool).collect(),
            ..Default::default()
        });
        agent
    }

    fn node(name: &str) -> ClusterNode {
        ClusterNode { name: name.to_string(), ..Default::default() }
    }

    /// Returns a pod of namespace `shop` that mounts these volumes and is bound to `node`.
    fn pod(name: &str, node: &str, volumes: &[&str]) -> Claimant {
        Claimant {
            namespace: "shop".into(),
            name: name.into(),
            node: Some(node.into()),
            unschedulable: false,
            volumes: volumes.iter().map(|volume| volume.to_string()).collect(),
        }
    }

    /// Returns a pod of namespace `shop` that mounts these volumes and that the scheduler finds no
    /// node for.
    fn waiting(name: &str, volumes: &[&str]) -> Claimant {
        Claimant { node: None, unschedulable: true, ..pod(name, "", volumes) }
    }

    /// Returns an operation of a migration that copies the volume to `node`.
    fn migration_operation(
        kind: &str,
        volume: &str,
        node: &str,
        state: Option<api::TransferState>,
    ) -> api::LocalCSIAgentOperation {
        let spec = serde_json::json!({
            "type": kind, "node": node, "volume": volume, "volumeGeneration": 1,
            "clientRef": {"apiVersion": "v1", "kind": "LocalVolumeMigration", "namespace": "shop", "name": "move", "uid": "uid-move"},
            "copy": {"sourceNode": "a", "pool": "default", "retainForSeconds": 60},
        });
        let mut operation =
            api::LocalCSIAgentOperation::new(&format!("{volume}-{kind}"), serde_json::from_value(spec).unwrap());
        operation.status = Some(api::LocalCSIAgentOperationStatus { state, ..Default::default() });
        operation
    }

    /// Returns a cluster of nodes a, b and c. Every node is open for scheduling, has an agent and
    /// has 100 GiB in pool `default`.
    fn cluster(volumes: Vec<api::LocalPathVolume>) -> Picture {
        Picture {
            volumes,
            agents: ["a", "b", "c"].iter().map(|name| agent(name, 1, &[("default", 100 * GIB)])).collect(),
            nodes: ["a", "b", "c"].iter().map(|name| node(name)).collect(),
            unix_now: NOW,
            agent_timeout_seconds: TIMEOUT,
            ..Default::default()
        }
    }

    fn close(picture: &mut Picture, name: &str) {
        picture.nodes.iter_mut().find(|node| node.name == name).unwrap().closed = true;
    }

    /// Returns the nodes that must have the label of the volume.
    fn on(picture: &Picture, volume: &str) -> Vec<String> {
        wanted(picture).nodes[volume].iter().cloned().collect()
    }

    #[test]
    fn label_of_a_volume_is_on_the_node_with_its_data() {
        let picture = cluster(vec![floating("pvc-f", "a"), pinned("pvc-p", "b")]);
        assert_eq!(on(&picture, "pvc-f"), ["a"]);
        assert_eq!(on(&picture, "pvc-p"), ["b"]);
        assert!(wanted(&picture).released.is_empty());
    }

    #[test]
    fn volume_on_its_way_has_the_label_where_it_is_sent_as_well() {
        let picture = cluster(vec![sent_to(floating("pvc-f", "a"), "b")]);
        assert_eq!(on(&picture, "pvc-f"), ["a", "b"]);
    }

    #[test]
    fn floating_volume_has_the_label_where_the_cluster_wants_it_attached() {
        let mut picture = cluster(vec![floating("pvc-f", "a"), pinned("pvc-p", "a")]);
        picture.attachments = vec![("pvc-f".into(), "b".into()), ("pvc-p".into(), "b".into())];
        assert_eq!(on(&picture, "pvc-f"), ["a", "b"], "the pod that asked is on b, and the volume follows it");
        assert_eq!(on(&picture, "pvc-p"), ["a"], "a pinned volume goes nowhere");
    }

    #[test]
    fn floating_volume_on_a_closed_node_is_let_go_to_the_open_nodes_with_room() {
        let mut picture = cluster(vec![attached(volume("pvc-f", "a", api::Mobility::Floating, 10 * GIB), "a")]);
        picture.agents = vec![
            agent("a", 1, &[("default", 100 * GIB)]),
            agent("b", 1, &[("default", 100 * GIB)]),
            agent("c", 1, &[("default", 5 * GIB)]),
            agent("d", 1, &[("default", 100 * GIB)]),
        ];
        picture.nodes.push(node("d"));
        // A node without an agent has no pool that could take a volume.
        picture.nodes.push(node("e"));
        close(&mut picture, "a");
        close(&mut picture, "d");
        assert_eq!(on(&picture, "pvc-f"), ["a", "b"], "c has no room for it, d is closed, e has no agent");
        assert_eq!(wanted(&picture).released, BTreeMap::from([("pvc-f".to_string(), Cause::Closed)]));
    }

    #[test]
    fn volume_is_let_go_only_to_the_pools_that_keep_their_volumes_the_same_way() {
        let thin = |name: &str| {
            let mut agent = agent(name, 1, &[("default", 100 * GIB)]);
            agent.status.as_mut().unwrap().pools[0].backend = api::PoolBackend::ThinLvm;
            agent
        };
        // The volume is a directory, and node c has a thin pool under the name of its pool.
        let mut picture = cluster(vec![attached(floating("pvc-f", "a"), "a")]);
        picture.agents =
            vec![agent("a", 1, &[("default", 100 * GIB)]), agent("b", 1, &[("default", 100 * GIB)]), thin("c")];
        close(&mut picture, "a");
        assert_eq!(on(&picture, "pvc-f"), ["a", "b"]);

        // The volume is a thin logical volume, and node b has a directory pool under the name of
        // its pool.
        let mut device = attached(floating("pvc-f", "a"), "a");
        device.spec.fs_type = Some("ext4".into());
        let mut picture = cluster(vec![device]);
        picture.agents = vec![thin("a"), agent("b", 1, &[("default", 100 * GIB)]), thin("c")];
        close(&mut picture, "a");
        assert_eq!(on(&picture, "pvc-f"), ["a", "c"]);
    }

    #[test]
    fn pinned_volume_on_a_closed_node_stays_there() {
        let mut picture = cluster(vec![pinned("pvc-p", "a")]);
        close(&mut picture, "a");
        assert_eq!(on(&picture, "pvc-p"), ["a"]);
        assert!(wanted(&picture).released.is_empty());
    }

    #[test]
    fn node_opened_again_takes_its_volume_back() {
        let mut picture = cluster(vec![floating("pvc-f", "a")]);
        // Nodes b and c still have the labels from the time when node a was closed.
        for name in ["b", "c"] {
            picture.nodes.iter_mut().find(|node| node.name == name).unwrap().volumes.insert("pvc-f".into());
        }
        assert_eq!(on(&picture, "pvc-f"), ["a"]);
        let changes = changes(&wanted(&picture), &picture.nodes);
        let given = Change { add: vec!["pvc-f".into()], remove: vec![] };
        assert_eq!(changes["a"], given, "a itself has no label in this picture");
        assert_eq!(changes["b"], Change { add: vec![], remove: vec!["pvc-f".into()] });
        assert_eq!(changes["c"], Change { add: vec![], remove: vec!["pvc-f".into()] });

        // A pod was scheduled to b before node a was opened again: the cluster asks for the volume
        // on b.
        picture.attachments = vec![("pvc-f".into(), "b".into())];
        assert_eq!(on(&picture, "pvc-f"), ["a", "b"], "the label under the pod stays");
    }

    #[test]
    fn volume_is_not_let_go_while_nobody_is_there_to_send_it() {
        let mut picture = cluster(vec![floating("pvc-f", "a")]);
        close(&mut picture, "a");
        picture.agents[0] = agent("a", TIMEOUT + 1, &[("default", 100 * GIB)]);
        assert_eq!(on(&picture, "pvc-f"), ["a"], "the agent of a is silent");

        let mut picture = cluster(vec![floating("pvc-f", "a")]);
        close(&mut picture, "a");
        picture.volumes[0].status.as_mut().unwrap().phase = Some(api::Phase::Pending);
        assert_eq!(on(&picture, "pvc-f"), ["a"], "the volume is not ready");
    }

    #[test]
    fn volume_a_migration_takes_to_its_target_has_the_label_there_alone() {
        // The warm copy: the pods run on the node that holds the data, and stay there whatever
        // happens to the node.
        let mut picture = cluster(vec![attached(floating("pvc-f", "a"), "a")]);
        picture.operations = vec![migration_operation("Copy", "pvc-f", "b", Some(api::TransferState::Copied))];
        close(&mut picture, "a");
        assert_eq!(on(&picture, "pvc-f"), ["a"]);

        // The cutover: `spec.node` is the target node, and a pod that is created now is scheduled
        // there.
        for mobility in [api::Mobility::Floating, api::Mobility::Pinned] {
            let fenced = sent_to(attached(volume("pvc-m", "a", mobility, GIB), "a"), "b");
            let mut picture = cluster(vec![fenced]);
            picture.operations = vec![migration_operation("Copy", "pvc-m", "b", Some(api::TransferState::Copied))];
            assert_eq!(on(&picture, "pvc-m"), ["b"], "{mobility:?}");
        }

        // Cancelled: `spec.node` is again the node that holds the data.
        let mut picture = cluster(vec![pinned("pvc-m", "a")]);
        picture.operations = vec![
            migration_operation("Copy", "pvc-m", "b", Some(api::TransferState::Copied)),
            migration_operation("Cancel", "pvc-m", "b", Some(api::TransferState::Completed)),
        ];
        assert_eq!(on(&picture, "pvc-m"), ["a"]);
    }

    #[test]
    fn volume_of_a_pod_that_cannot_be_scheduled_is_let_go() {
        let mut picture = cluster(vec![floating("pvc-db", "a"), floating("pvc-web", "a")]);
        picture.pods = vec![waiting("db-0", &["pvc-db"])];
        assert_eq!(on(&picture, "pvc-db"), ["a", "b", "c"], "the volume the pod mounts");
        assert_eq!(on(&picture, "pvc-web"), ["a"], "not the other one of the namespace");
        let released = wanted(&picture).released;
        assert_eq!(released, BTreeMap::from([("pvc-db".to_string(), Cause::Stuck("db-0".into()))]));
    }

    #[test]
    fn pod_the_scheduler_has_not_refused_lets_nothing_go() {
        let mut picture = cluster(vec![floating("pvc-db", "a")]);
        // The pod was created a moment ago, or a scheduling gate holds it.
        picture.pods = vec![Claimant { unschedulable: false, ..waiting("db-0", &["pvc-db"]) }];
        assert_eq!(on(&picture, "pvc-db"), ["a"]);
        assert!(wanted(&picture).released.is_empty());

        picture.pods = vec![pod("db-0", "a", &["pvc-db"])];
        assert_eq!(on(&picture, "pvc-db"), ["a"], "the pod runs where the data is");
        assert!(wanted(&picture).released.is_empty());
    }

    #[test]
    fn pod_that_waits_for_a_pinned_volume_lets_no_other_volume_go() {
        let mut picture = cluster(vec![pinned("pvc-db", "a"), floating("pvc-idle", "a")]);
        picture.pods = vec![waiting("db-0", &["pvc-db"])];
        assert_eq!(on(&picture, "pvc-db"), ["a"]);
        assert_eq!(on(&picture, "pvc-idle"), ["a"], "the pod does not mount it");
        assert!(wanted(&picture).released.is_empty());
    }

    #[test]
    fn volume_in_use_is_not_let_go_after_a_pod() {
        let mut picture = cluster(vec![attached(floating("pvc-db", "a"), "a")]);
        picture.pods = vec![pod("db-0", "a", &["pvc-db"]), waiting("db-1", &["pvc-db"])];
        assert_eq!(on(&picture, "pvc-db"), ["a"], "recorded as attached");

        let mut picture = cluster(vec![floating("pvc-db", "a")]);
        picture.pods = vec![waiting("db-1", &["pvc-db"])];
        picture.attachments = vec![("pvc-db".into(), "a".into())];
        assert_eq!(on(&picture, "pvc-db"), ["a"], "the cluster wants it attached");
    }

    #[test]
    fn label_stays_under_a_pod_that_got_its_node_and_is_taken_off_the_others() {
        // The pod could not be scheduled, the volume was released, and the scheduler bound the pod
        // to b. The cluster has not asked for the volume there yet.
        let mut picture = cluster(vec![floating("pvc-db", "a")]);
        for node in &mut picture.nodes {
            node.volumes.insert("pvc-db".into());
        }
        picture.pods = vec![pod("db-0", "b", &["pvc-db"])];
        assert_eq!(on(&picture, "pvc-db"), ["a", "b"]);
        assert!(wanted(&picture).released.is_empty(), "nobody waits any more");
        let changes = changes(&wanted(&picture), &picture.nodes);
        let taken = Change { add: vec![], remove: vec!["pvc-db".into()] };
        assert_eq!(changes, BTreeMap::from([("c".to_string(), taken)]));

        // A pinned volume is not moved, even when a pod with `spec.nodeName` is on another node.
        let mut picture = cluster(vec![pinned("pvc-p", "a")]);
        picture.pods = vec![pod("stay", "b", &["pvc-p"])];
        assert_eq!(on(&picture, "pvc-p"), ["a"]);
    }

    #[test]
    fn pod_on_the_target_of_a_migration_that_is_called_back_keeps_no_label_there() {
        // The pod was scheduled to b after the label was put there. It waits for the volume, but
        // the volume does not arrive. The migration evicts the pod, and the pod that replaces it
        // must go to a.
        let mut picture = cluster(vec![floating("pvc-m", "a")]);
        picture.operations = vec![
            migration_operation("Copy", "pvc-m", "b", Some(api::TransferState::Copied)),
            migration_operation("Cancel", "pvc-m", "b", Some(api::TransferState::Completed)),
        ];
        picture.pods = vec![pod("app-1", "b", &["pvc-m"])];
        assert_eq!(on(&picture, "pvc-m"), ["a"]);
    }

    #[test]
    fn volume_is_taken_back_when_the_pod_that_waited_is_gone() {
        let mut picture = cluster(vec![floating("pvc-db", "a")]);
        for node in &mut picture.nodes {
            node.volumes.insert("pvc-db".into());
        }
        let changes = changes(&wanted(&picture), &picture.nodes);
        let taken = Change { add: vec![], remove: vec!["pvc-db".into()] };
        assert_eq!(changes, BTreeMap::from([("b".to_string(), taken.clone()), ("c".to_string(), taken)]));
    }

    #[test]
    fn volumes_of_one_pod_are_let_go_to_the_nodes_that_take_them_all() {
        let mut data = volume("pvc-data", "a", api::Mobility::Floating, 100 * GIB);
        data.spec.pool = "hdd".into();
        let mut wal = volume("pvc-wal", "a", api::Mobility::Floating, 10 * GIB);
        wal.spec.pool = "ssd".into();
        let mut picture = cluster(vec![data, wal]);
        picture.agents = vec![
            agent("a", 1, &[("hdd", 500 * GIB), ("ssd", 50 * GIB)]),
            agent("b", 1, &[("hdd", 500 * GIB), ("ssd", 50 * GIB)]),
            agent("c", 1, &[("hdd", 500 * GIB), ("ssd", 5 * GIB)]),
        ];
        picture.pods = vec![pod("db-0", "a", &["pvc-data", "pvc-wal"])];
        close(&mut picture, "a");
        assert_eq!(on(&picture, "pvc-data"), ["a", "b"], "c has no room for the other volume of the pod");
        assert_eq!(on(&picture, "pvc-wal"), ["a", "b"]);

        // The same for a pod that the scheduler finds no node for.
        let mut picture = Picture { nodes: ["a", "b", "c"].iter().map(|name| node(name)).collect(), ..picture };
        picture.pods = vec![waiting("db-0", &["pvc-data", "pvc-wal"])];
        assert_eq!(on(&picture, "pvc-data"), ["a", "b"]);
        assert_eq!(on(&picture, "pvc-wal"), ["a", "b"]);
    }

    #[test]
    fn volumes_of_one_pod_on_two_nodes_are_let_go_to_the_node_of_each_other() {
        let mut picture = cluster(vec![floating("pvc-data", "a"), floating("pvc-wal", "b")]);
        picture.nodes.pop();
        picture.pods = vec![waiting("db-0", &["pvc-data", "pvc-wal"])];
        assert_eq!(on(&picture, "pvc-data"), ["a", "b"]);
        assert_eq!(on(&picture, "pvc-wal"), ["a", "b"], "the pod fits on either node now");
    }

    #[test]
    fn node_is_promised_no_more_than_it_has_room_for() {
        let volumes = ["pvc-1", "pvc-2", "pvc-3"].map(|name| volume(name, "a", api::Mobility::Floating, 40 * GIB));
        let mut picture = cluster(volumes.to_vec());
        picture.agents = vec![agent("a", 1, &[("default", 500 * GIB)]), agent("b", 1, &[("default", 100 * GIB)])];
        picture.nodes = vec![node("a"), node("b")];
        close(&mut picture, "a");
        assert_eq!(on(&picture, "pvc-1"), ["a", "b"]);
        assert_eq!(on(&picture, "pvc-2"), ["a", "b"]);
        assert_eq!(on(&picture, "pvc-3"), ["a"], "20 GiB are left on b: the volume waits");
        assert_eq!(wanted(&picture).released.len(), 3, "it is let go all the same, and has nowhere to go yet");
    }

    #[test]
    fn volume_that_waited_gets_a_node_once_the_others_have_moved() {
        let volumes = ["pvc-1", "pvc-2"].map(|name| volume(name, "a", api::Mobility::Floating, 40 * GIB));
        let mut picture = cluster(volumes.to_vec());
        picture.agents = vec![
            agent("a", 1, &[("default", 500 * GIB)]),
            agent("b", 1, &[("default", 60 * GIB)]),
            agent("c", 1, &[("default", 60 * GIB)]),
        ];
        close(&mut picture, "a");
        assert_eq!(on(&picture, "pvc-1"), ["a", "b", "c"]);
        assert_eq!(on(&picture, "pvc-2"), ["a"], "each node has room for one of the two");

        // The first volume moved to b after its pod.
        picture.volumes[0].status.as_mut().unwrap().node = Some("b".into());
        picture.volumes[0].spec.node = "b".into();
        assert_eq!(on(&picture, "pvc-1"), ["b"]);
        assert_eq!(on(&picture, "pvc-2"), ["a", "c"], "what c had promised is free again");
    }

    #[test]
    fn promise_holds_when_another_volume_comes_to_ask() {
        let volumes = ["pvc-1", "pvc-2"].map(|name| volume(name, "a", api::Mobility::Floating, 40 * GIB));
        let mut picture = cluster(volumes.to_vec());
        picture.agents = vec![agent("a", 1, &[("default", 500 * GIB)]), agent("b", 1, &[("default", 50 * GIB)])];
        picture.nodes = vec![node("a"), node("b")];
        close(&mut picture, "a");
        assert_eq!(on(&picture, "pvc-1"), ["a", "b"], "the first by name, while nothing is promised");

        // The volume that is later by name already has the label on b: its pod may be scheduled
        // there.
        picture.nodes[1].volumes.insert("pvc-2".into());
        assert_eq!(on(&picture, "pvc-2"), ["a", "b"]);
        assert_eq!(on(&picture, "pvc-1"), ["a"]);
    }

    #[test]
    fn labels_are_changed_only_where_they_are_not_as_wanted() {
        let picture = cluster(vec![floating("pvc-1", "a"), floating("pvc-2", "b")]);
        let mut nodes = picture.nodes.clone();
        nodes[0].volumes = BTreeSet::from(["pvc-1".to_string(), "pvc-gone".to_string()]);
        // A label with another value than the PersistentVolumes require counts as no label.
        nodes[1].mislabelled = BTreeSet::from(["pvc-2".to_string()]);
        nodes[2].mislabelled = BTreeSet::from(["pvc-1".to_string()]);
        let changes = changes(&wanted(&picture), &nodes);
        assert_eq!(changes["a"], Change { add: vec![], remove: vec!["pvc-gone".into()] });
        assert_eq!(changes["b"], Change { add: vec!["pvc-2".into()], remove: vec![] }, "written over");
        assert_eq!(changes["c"], Change { add: vec![], remove: vec!["pvc-1".into()] });
    }

    #[test]
    fn persistent_volume_of_an_earlier_version_is_told_by_its_node_affinity() {
        let with = |affinity: VolumeNodeAffinity| {
            let mut volume = PersistentVolume::default();
            volume.metadata.name = Some("pvc-1".into());
            volume.spec = Some(k8s_openapi::api::core::v1::PersistentVolumeSpec {
                node_affinity: Some(affinity),
                ..Default::default()
            });
            volume
        };
        let affinity = serde_json::to_value(node_affinity("pvc-1")).unwrap();
        let expected = serde_json::json!({"required": {"nodeSelectorTerms": [{"matchExpressions": [
            {"key": "volume.local-path-csi.domik.fi/pvc-1", "operator": "In", "values": ["true"]}]}]}});
        assert_eq!(affinity, expected);
        assert!(follows_label(&with(node_affinity("pvc-1"))));
        assert!(!follows_label(&with(node_affinity("pvc-2"))), "the label of another volume");
        let earlier = serde_json::json!({"required": {"nodeSelectorTerms": [{"matchExpressions": [
            {"key": crate::topology_node(), "operator": "In", "values": ["a"]}]}]}});
        assert!(!follows_label(&with(serde_json::from_value(earlier).unwrap())));
    }
}
