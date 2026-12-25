//! Records when this process saw the agents report. An agent writes the time of its report by the
//! clock of its node, and this process does not compare the clocks of two machines. The age of a
//! report is the time since this process saw the report change, by a monotonic clock.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;

use crate::api;

struct Sighting {
    /// The time that the agent wrote, unchanged.
    reported_at: Option<Time>,
    /// The moment when the report is assumed to have been written. `None` while the node has
    /// reported nothing.
    since: Option<Instant>,
}

#[derive(Default)]
pub struct Sightings {
    nodes: Mutex<HashMap<String, Sighting>>,
}

impl Sightings {
    /// Records the report that `node` has at `now`.
    ///
    /// A report that equals the one seen before changes nothing. A report that differs is taken as
    /// written just now. A node that is seen for the first time (this process has just started, or
    /// the node is new) is the only case where the written time is trusted: the age of the report
    /// is computed from `unix_now`. Without it every node would look alive for a whole timeout
    /// after each start of the controller, including the nodes whose agents stopped long ago.
    pub fn observe(&self, node: &api::LocalPathNode, now: Instant, unix_now: u64) {
        let Some(name) = node.metadata.name.as_deref() else { return };
        let status = node.status.as_ref();
        let reported_at = status.and_then(|status| status.reported_at.as_ref());
        let mut nodes = self.nodes.lock().unwrap();
        let since = match nodes.get(name) {
            Some(seen) if seen.reported_at.as_ref() == reported_at => return,
            Some(_) => reported_at.map(|_| now),
            None => {
                let written = status.and_then(|status| status.report_age(unix_now));
                written.map(|age| now.checked_sub(Duration::from_secs(age)).unwrap_or(now))
            }
        };
        nodes.insert(name.to_string(), Sighting { reported_at: reported_at.cloned(), since });
    }

    /// Forgets the node, because it was removed from the cluster.
    pub fn forget(&self, name: &str) {
        self.nodes.lock().unwrap().remove(name);
    }

    /// Returns the seconds since the agent of the node was seen to report, or `None` when it never
    /// was.
    pub fn age(&self, name: &str, now: Instant) -> Option<u64> {
        let since = self.nodes.lock().unwrap().get(name)?.since?;
        Some(now.saturating_duration_since(since).as_secs())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The wall-clock time of the controller when a test starts, in Unix seconds.
    const NOW: u64 = 1_795_000_000;
    const TIMEOUT: u64 = 120;

    /// Returns the node as its agent leaves it after a report written at `reported_at`, in Unix
    /// seconds by the clock of the node.
    fn node(reported_at: Option<u64>) -> api::LocalPathNode {
        let mut node = api::LocalPathNode::new("a", Default::default());
        node.status = Some(api::LocalPathNodeStatus { reported_at: reported_at.map(api::time), ..Default::default() });
        node
    }

    fn later(start: Instant, seconds: u64) -> Instant {
        start + Duration::from_secs(seconds)
    }

    #[test]
    fn node_whose_clock_is_behind_is_alive_while_its_agent_reports() {
        let (sightings, start) = (Sightings::default(), Instant::now());
        // The clock is ten minutes behind, so every report looks ten minutes old when it is
        // written.
        let behind = NOW - 600;
        sightings.observe(&node(Some(behind)), start, NOW);
        assert_eq!(sightings.age("a", start), Some(600), "seen for the first time, the written time is all there is");
        for report in 1..=4 {
            let at = later(start, 30 * report);
            sightings.observe(&node(Some(behind + 30 * report)), at, NOW + 30 * report);
            assert_eq!(sightings.age("a", at), Some(0), "report {report}");
            assert!(sightings.age("a", later(at, 29)).unwrap() <= TIMEOUT);
        }
    }

    #[test]
    fn node_whose_clock_is_ahead_is_dead_once_its_agent_has_stopped() {
        let (sightings, start) = (Sightings::default(), Instant::now());
        // The clock is ten minutes ahead, so the last report stays in the future for a long time.
        let ahead = NOW + 600;
        sightings.observe(&node(Some(ahead)), start, NOW);
        sightings.observe(&node(Some(ahead + 30)), later(start, 30), NOW + 30);
        // Then the agent stops. The node is observed again and again with the same report.
        for seconds in [60, 120, 150] {
            sightings.observe(&node(Some(ahead + 30)), later(start, seconds), NOW + seconds);
        }
        assert_eq!(sightings.age("a", later(start, 150)), Some(120));
        assert!(sightings.age("a", later(start, 151)).unwrap() > TIMEOUT);
        assert!(
            node(Some(ahead + 30)).status.unwrap().report_age(NOW + 151).unwrap() <= TIMEOUT,
            "by the written time it would be alive"
        );
    }

    #[test]
    fn node_seen_for_the_first_time_is_as_old_as_its_report_says() {
        let (sightings, start) = (Sightings::default(), Instant::now());
        // The controller has just started, and the agent of this node stopped an hour ago.
        sightings.observe(&node(Some(NOW - 3600)), start, NOW);
        assert_eq!(sightings.age("a", start), Some(3600));
        assert_eq!(sightings.age("a", later(start, 10)), Some(3610));
    }

    #[test]
    fn node_that_has_not_reported_has_no_age_until_it_does() {
        let (sightings, start) = (Sightings::default(), Instant::now());
        assert_eq!(sightings.age("a", start), None, "never seen");
        sightings.observe(&node(None), start, NOW);
        assert_eq!(sightings.age("a", later(start, 5)), None, "seen without a report");
        sightings.observe(&node(Some(NOW - 600)), later(start, 10), NOW + 10);
        assert_eq!(sightings.age("a", later(start, 12)), Some(2), "its first report was written just now");
    }

    #[test]
    fn node_that_is_gone_and_back_is_seen_for_the_first_time_again() {
        let (sightings, start) = (Sightings::default(), Instant::now());
        sightings.observe(&node(Some(NOW)), start, NOW);
        sightings.forget("a");
        assert_eq!(sightings.age("a", start), None);
        sightings.observe(&node(Some(NOW - 50)), later(start, 100), NOW + 100);
        assert_eq!(sightings.age("a", later(start, 100)), Some(150));
    }
}
