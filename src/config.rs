//! Configuration of the agent: the pools that the user prepared on the storage nodes.

use std::path::PathBuf;

use serde::Deserialize;

use crate::{compression, pool};

fn yes() -> bool {
    true
}

fn one() -> f64 {
    1.0
}

fn default_project_id_base() -> u32 {
    1_000_000
}

#[derive(Deserialize, Clone, Debug, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Pool {
    pub name: String,
    /// Path of the pool on the node. The agent sees the pool at the same path.
    pub path: PathBuf,
    /// Whether a project quota limits the size of a volume. Without it a volume is a plain
    /// directory.
    #[serde(default = "yes")]
    pub quota: bool,
    /// Whether the agent refuses a path that is not the root of a mounted filesystem.
    #[serde(default = "yes")]
    pub require_mountpoint: bool,
    /// The sum of the volume sizes may reach the size of the filesystem multiplied by this ratio.
    #[serde(default = "one")]
    pub overcommit: f64,
}

impl Pool {
    pub fn requirements(&self) -> pool::Requirements {
        pool::Requirements { mountpoint: self.require_mountpoint, quota: self.quota }
    }
}

/// The placeholder for the name of the node in the volume group of a thin pool.
const NODE: &str = "{node}";

/// How full a thin pool may get, in percent written, before it starts to free space and before it
/// closes. See [`crate::backend::Fill`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct FillLimits {
    /// From this percent the agent removes entries of the trash of the pool before they expire, and
    /// makes no snapshot of a volume that a pod uses.
    pub short_of_data: f64,
    pub short_of_metadata: f64,
    /// From this percent the pool takes no more volumes and keeps no snapshot of a volume that a
    /// pod uses. The pool stays closed until both its data and its metadata are below the
    /// `short_of_*` levels again.
    pub full_of_data: f64,
    pub full_of_metadata: f64,
}

impl Default for FillLimits {
    fn default() -> Self {
        Self::USUAL
    }
}

impl FillLimits {
    /// The default limits, for a pool whose configuration sets none.
    pub const USUAL: Self =
        Self { short_of_data: 90.0, short_of_metadata: 60.0, full_of_data: 95.0, full_of_metadata: 70.0 };

    /// LVM itself creates no thin volume and no snapshot in a pool that has less than a quarter of
    /// its metadata free, or less than 4 MiB when that is smaller. LVM 2.03.31 refused when 75% of
    /// 4 MiB of metadata was written, and also when all the data was written. A pool must close
    /// before that, because the last pass of the copy of a volume that leaves the node needs a
    /// snapshot.
    pub const MOST_METADATA: f64 = 75.0;
    pub const MOST_DATA: f64 = 100.0;

    /// Returns whether the limits are usable: the pool starts to free space before it closes, and
    /// it closes before LVM refuses a snapshot in it.
    pub fn valid(&self) -> bool {
        let in_order = |short: f64, full: f64, most: f64| short > 0.0 && short < full && full < most;
        in_order(self.short_of_data, self.full_of_data, Self::MOST_DATA)
            && in_order(self.short_of_metadata, self.full_of_metadata, Self::MOST_METADATA)
    }
}

/// The two levels for the data or for the metadata of a thin pool, as the configuration file has
/// them.
#[derive(Deserialize, Clone, Copy, Debug, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Levels {
    reclaim_at: Option<f64>,
    close_at: Option<f64>,
}

/// A thin pool as the configuration file has it.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ThinPoolFile {
    name: String,
    volume_group: String,
    thin_pool: String,
    #[serde(default = "one")]
    overcommit: f64,
    #[serde(default)]
    data: Levels,
    #[serde(default)]
    metadata: Levels,
}

impl From<ThinPoolFile> for ThinPool {
    fn from(file: ThinPoolFile) -> Self {
        let default = FillLimits::default();
        let fill = FillLimits {
            short_of_data: file.data.reclaim_at.unwrap_or(default.short_of_data),
            full_of_data: file.data.close_at.unwrap_or(default.full_of_data),
            short_of_metadata: file.metadata.reclaim_at.unwrap_or(default.short_of_metadata),
            full_of_metadata: file.metadata.close_at.unwrap_or(default.full_of_metadata),
        };
        Self {
            name: file.name,
            volume_group: file.volume_group,
            thin_pool: file.thin_pool,
            overcommit: file.overcommit,
            fill,
        }
    }
}

/// A pool whose volumes are thin logical volumes of LVM. See [`crate::backend::thin_lvm`].
#[derive(Deserialize, Clone, Debug, PartialEq)]
#[serde(from = "ThinPoolFile")]
pub struct ThinPool {
    pub name: String,
    /// The volume group of the pool. `{node}` in it is replaced with the name of the node. A group
    /// can be named after its node, while the whole cluster has one configuration.
    pub volume_group: String,
    /// The thin pool of the volume group in which the volumes are created.
    pub thin_pool: String,
    /// The sum of the volume sizes may reach the size of the thin pool multiplied by this ratio.
    pub overcommit: f64,
    /// The fill limits of the pool: `data` and `metadata` in the configuration, each with
    /// `reclaimAt` and `closeAt`.
    pub fill: FillLimits,
}

impl ThinPool {
    /// Returns the thin pool in the form the agent uses for every pool. `quota` is `true` because
    /// the volumes cannot grow past their sizes. `path` is `<group>/<thin pool>`, which is not a
    /// path of a filesystem.
    pub fn as_pool(&self) -> Pool {
        Pool {
            name: self.name.clone(),
            path: PathBuf::from(format!("{}/{}", self.volume_group, self.thin_pool)),
            quota: true,
            require_mountpoint: false,
            overcommit: self.overcommit,
        }
    }
}

/// Returns whether LVM accepts `name` as the name of a volume group or of a logical volume.
pub fn lvm_name(name: &str) -> bool {
    let allowed = |c: char| c.is_ascii_alphanumeric() || matches!(c, '+' | '_' | '.' | '-');
    !name.is_empty() && name != "." && name != ".." && !name.starts_with('-') && name.chars().all(allowed)
}

fn default_port() -> u16 {
    9754
}

fn one_at_a_time() -> usize {
    1
}

fn one_part() -> u32 {
    1
}

fn a_day() -> u64 {
    86400
}

fn fastest_regular_level() -> i32 {
    1
}

fn seconds<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
    let text = String::deserialize(deserializer)?;
    crate::parse_duration(&text)
        .ok_or_else(|| serde::de::Error::custom(format!("{text:?} is not a duration like 0, 30m, 24h or 7d")))
}

/// Settings of the copy of volumes from one node to another.
#[derive(Deserialize, Clone, Debug, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Transfer {
    /// The port on which an agent serves volumes to the agents of other nodes.
    #[serde(default = "default_port")]
    pub port: u16,
    /// How many volumes a node receives at the same time. The other volumes wait.
    #[serde(default = "one_at_a_time")]
    pub concurrency: usize,
    /// How many parts of one volume are copied at the same time, when the request for the copy sets
    /// no number of its own.
    #[serde(default = "one_part")]
    pub parallelism: u32,
    /// The network bandwidth that one copy may use, in KiB per second. Zero means no limit.
    #[serde(default, rename = "bandwidthLimitKiB")]
    pub bandwidth_limit_kib: u64,
    /// How long a node keeps the data of a volume in the trash after the volume has moved to
    /// another node, in seconds. The file has it as a duration, for example `24h`.
    #[serde(default = "a_day", rename = "keepSource", deserialize_with = "seconds")]
    pub keep_source_seconds: u64,
    /// How the node that holds the data compresses it for the transfer.
    #[serde(default)]
    pub compression: compression::Compression,
    /// The level of zstd. A higher level gives smaller data and is slower. A level below zero is
    /// faster and gives larger data.
    #[serde(default = "fastest_regular_level")]
    pub compression_level: i32,
}

impl Transfer {
    /// Returns the level that zstd compresses with, or `None` when the data is sent uncompressed.
    pub fn zstd_level(&self) -> Option<i32> {
        (self.compression == compression::Compression::Zstd).then_some(self.compression_level)
    }
}

impl Default for Transfer {
    fn default() -> Self {
        Self {
            port: default_port(),
            concurrency: one_at_a_time(),
            parallelism: one_part(),
            bandwidth_limit_kib: 0,
            keep_source_seconds: a_day(),
            compression: compression::Compression::default(),
            compression_level: fastest_regular_level(),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Config {
    /// The pools whose volumes are directories.
    pub pools: Vec<Pool>,
    pub transfer: Transfer,
    /// Project ids of volumes are allocated from this number up. The ids below it are left to other
    /// users of project quota on the same filesystem.
    pub project_id_base: u32,
    /// The pools whose volumes are thin logical volumes: the pools with `backend: thinLvm` in the
    /// file.
    pub thin_pools: Vec<ThinPool>,
}

/// The configuration as the file has it: one list of pools, where each pool names its backend.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct File {
    pools: Vec<serde_json::Map<String, serde_json::Value>>,
    #[serde(default)]
    transfer: Transfer,
    #[serde(default = "default_project_id_base")]
    project_id_base: u32,
}

/// The key of a pool that names its backend, that is, how the pool stores its volumes.
const BACKEND: &str = "backend";
const BACKEND_DIRECTORY: &str = "directory";
const BACKEND_THIN_LVM: &str = "thinLvm";

/// Why a configuration of the agent is not valid.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("pool {0:?}: a name and an absolute path are required")]
    PoolWithoutNameOrPath(String),
    #[error("pool {0}: overcommit must be a positive number")]
    Overcommit(String),
    #[error("pool {0}: the name is used twice")]
    PoolNamedTwice(String),
    #[error("pool {pool}: unknown backend {backend}, expected directory or thinLvm")]
    Backend { pool: String, backend: String },
    #[error("pool {0}: a name, a volumeGroup and a thinPool that LVM takes for names are required")]
    ThinPoolWithoutNames(String),
    #[error(
        "pool {0}: reclaimAt must be above 0 and below closeAt, closeAt of data below 100 and closeAt of metadata below 75"
    )]
    FillLimits(String),
    #[error("transfer: concurrency must be at least 1")]
    NoConcurrency,
    #[error("transfer: parallelism must be from 1 to {most}")]
    Parallelism { most: u32 },
    #[error("transfer: compressionLevel must be from {lowest} to {highest} and not 0")]
    CompressionLevel { lowest: i32, highest: i32 },
}

impl Config {
    pub fn parse(json: &str) -> Result<Self, ConfigError> {
        let file: File = serde_json::from_str(json)?;
        let mut config = Config {
            pools: Vec::new(),
            transfer: file.transfer,
            project_id_base: file.project_id_base,
            thin_pools: Vec::new(),
        };
        let mut names: Vec<String> = Vec::new();
        for mut pool in file.pools {
            let backend = pool.remove(BACKEND).unwrap_or_else(|| BACKEND_DIRECTORY.into());
            let pool = serde_json::Value::Object(pool);
            let (name, overcommit) = match backend.as_str() {
                Some(BACKEND_DIRECTORY) => {
                    let pool: Pool = serde_json::from_value(pool)?;
                    if pool.name.is_empty() || !pool.path.is_absolute() {
                        return Err(ConfigError::PoolWithoutNameOrPath(pool.name.clone()));
                    }
                    config.pools.push(pool.clone());
                    (pool.name, pool.overcommit)
                }
                Some(BACKEND_THIN_LVM) => {
                    let pool: ThinPool = serde_json::from_value(pool)?;
                    let group = pool.volume_group.replace(NODE, "node");
                    if pool.name.is_empty() || !lvm_name(&group) || !lvm_name(&pool.thin_pool) {
                        return Err(ConfigError::ThinPoolWithoutNames(pool.name.clone()));
                    }
                    if !pool.fill.valid() {
                        return Err(ConfigError::FillLimits(pool.name.clone()));
                    }
                    config.thin_pools.push(pool.clone());
                    (pool.name, pool.overcommit)
                }
                _ => {
                    let name = pool.get("name").and_then(|name| name.as_str()).unwrap_or_default().to_string();
                    return Err(ConfigError::Backend { pool: name, backend: backend.to_string() });
                }
            };
            if !(overcommit.is_finite() && overcommit > 0.0) {
                return Err(ConfigError::Overcommit(name));
            }
            if names.contains(&name) {
                return Err(ConfigError::PoolNamedTwice(name));
            }
            names.push(name);
        }
        if config.transfer.concurrency == 0 {
            return Err(ConfigError::NoConcurrency);
        }
        if !(1..=crate::transfer::MOST_PARTS).contains(&config.transfer.parallelism) {
            return Err(ConfigError::Parallelism { most: crate::transfer::MOST_PARTS });
        }
        let level = config.transfer.compression_level;
        if level == 0 || !compression::ZSTD_LEVELS.contains(&level) {
            return Err(ConfigError::CompressionLevel {
                lowest: *compression::ZSTD_LEVELS.start(),
                highest: *compression::ZSTD_LEVELS.end(),
            });
        }
        Ok(config)
    }

    pub fn pool(&self, name: &str) -> Option<&Pool> {
        self.pools.iter().find(|p| p.name == name)
    }

    /// Returns the configuration of the cluster as it applies on `node`: `{node}` in the volume
    /// groups is replaced with the name of the node.
    pub fn on_node(mut self, node: &str) -> Self {
        for pool in &mut self.thin_pools {
            pool.volume_group = pool.volume_group.replace(NODE, node);
        }
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pool_defaults_are_the_safe_ones() {
        let config = Config::parse(r#"{"pools":[{"name":"default","path":"/mnt/pool"}]}"#).unwrap();
        let pool = config.pool("default").unwrap();
        assert!(pool.quota && pool.require_mountpoint);
        assert_eq!(pool.overcommit, 1.0);
        assert_eq!(config.project_id_base, 1_000_000);
    }

    #[test]
    fn transfer_settings_have_defaults_and_take_durations() {
        let config = Config::parse(r#"{"pools":[]}"#).unwrap();
        assert_eq!(
            config.transfer,
            Transfer {
                port: 9754,
                concurrency: 1,
                bandwidth_limit_kib: 0,
                keep_source_seconds: 86400,
                ..Default::default()
            }
        );
        let json =
            r#"{"pools":[],"transfer":{"port":7000,"concurrency":3,"bandwidthLimitKiB":20480,"keepSource":"30m"}}"#;
        assert_eq!(
            Config::parse(json).unwrap().transfer,
            Transfer {
                port: 7000,
                concurrency: 3,
                bandwidth_limit_kib: 20480,
                keep_source_seconds: 1800,
                ..Default::default()
            }
        );
        for json in [
            r#"{"pools":[],"transfer":{"concurrency":0}}"#,
            r#"{"pools":[],"transfer":{"keepSource":"soon"}}"#,
            r#"{"pools":[],"transfer":{"keepSource":3600}}"#,
        ] {
            assert!(Config::parse(json).is_err(), "{json}");
        }
    }

    #[test]
    fn data_is_compressed_on_its_way_unless_told_otherwise() {
        let transfer = Config::parse(r#"{"pools":[]}"#).unwrap().transfer;
        assert_eq!((transfer.compression, transfer.compression_level), (compression::Compression::Zstd, 1));
        assert_eq!(transfer.zstd_level(), Some(1));

        let transfer = Config::parse(r#"{"pools":[],"transfer":{"compressionLevel":-3}}"#).unwrap().transfer;
        assert_eq!(transfer.zstd_level(), Some(-3));
        let transfer = Config::parse(r#"{"pools":[],"transfer":{"compressionLevel":19}}"#).unwrap().transfer;
        assert_eq!(transfer.zstd_level(), Some(19));

        let transfer =
            Config::parse(r#"{"pools":[],"transfer":{"compression":"none","compressionLevel":5}}"#).unwrap().transfer;
        assert_eq!(transfer.compression, compression::Compression::None);
        assert_eq!(transfer.zstd_level(), None);

        for json in [
            r#"{"pools":[],"transfer":{"compression":"gzip"}}"#,
            r#"{"pools":[],"transfer":{"compressionLevel":0}}"#,
            r#"{"pools":[],"transfer":{"compressionLevel":20}}"#,
            r#"{"pools":[],"transfer":{"compressionLevel":-8}}"#,
            r#"{"pools":[],"transfer":{"compressionLevel":"fast"}}"#,
        ] {
            assert!(Config::parse(json).is_err(), "{json}");
        }
    }

    #[test]
    fn broken_pools_are_rejected() {
        for json in [
            r#"{"pools":[{"name":"a","path":"relative"}]}"#,
            r#"{"pools":[{"name":"","path":"/p"}]}"#,
            r#"{"pools":[{"name":"a","path":"/p","overcommit":0}]}"#,
            r#"{"pools":[{"name":"a","path":"/p"},{"name":"a","path":"/q"}]}"#,
            r#"{"pools":[{"name":"a","path":"/p","qouta":false}]}"#,
        ] {
            assert!(Config::parse(json).is_err(), "{json}");
        }
    }

    #[test]
    fn refusal_of_a_configuration_names_what_is_wrong_with_it() {
        let refusal = |json: &str| Config::parse(json).unwrap_err();
        let twice = refusal(r#"{"pools":[{"name":"a","path":"/p"},{"name":"a","path":"/q"}]}"#);
        assert!(matches!(&twice, ConfigError::PoolNamedTwice(pool) if pool == "a"), "{twice:?}");
        assert_eq!(twice.to_string(), "pool a: the name is used twice");
        let relative = refusal(r#"{"pools":[{"name":"a","path":"relative"}]}"#);
        assert!(matches!(relative, ConfigError::PoolWithoutNameOrPath(_)), "{relative:?}");
        let overcommit = refusal(r#"{"pools":[{"name":"a","path":"/p","overcommit":0}]}"#);
        assert!(matches!(overcommit, ConfigError::Overcommit(_)), "{overcommit:?}");
        let idle = refusal(r#"{"pools":[],"transfer":{"concurrency":0}}"#);
        assert!(matches!(idle, ConfigError::NoConcurrency), "{idle:?}");
        // A misspelt field is refused when the JSON is parsed.
        let misspelt = refusal(r#"{"pools":[{"name":"a","path":"/p","qouta":false}]}"#);
        assert!(matches!(&misspelt, ConfigError::Json(_)) && misspelt.to_string().contains("qouta"), "{misspelt}");
    }

    #[test]
    fn pool_is_of_the_backend_it_names_and_a_directory_when_it_names_none() {
        let json = r#"{"pools":[
            {"name":"default","path":"/mnt/pool"},
            {"name":"plain","backend":"directory","path":"/mnt/plain","quota":false},
            {"name":"fast","backend":"thinLvm","volumeGroup":"lpcsi-{node}","thinPool":"pool","overcommit":2}
        ]}"#;
        let config = Config::parse(json).unwrap();
        let names: Vec<&str> = config.pools.iter().map(|pool| pool.name.as_str()).collect();
        assert_eq!(names, ["default", "plain"]);
        let thin = ThinPool {
            name: "fast".into(),
            volume_group: "lpcsi-{node}".into(),
            thin_pool: "pool".into(),
            overcommit: 2.0,
            fill: FillLimits::default(),
        };
        assert_eq!(config.thin_pools, [thin]);

        // Only `on_node` puts the name of the node into the volume group.
        let config = config.on_node("worker-1.example");
        assert_eq!(config.thin_pools[0].volume_group, "lpcsi-worker-1.example");
        let seen = config.thin_pools[0].as_pool();
        assert_eq!((seen.name.as_str(), seen.path.to_str()), ("fast", Some("lpcsi-worker-1.example/pool")));
        assert!(seen.quota && seen.overcommit == 2.0);
    }

    #[test]
    fn broken_thin_pools_are_rejected() {
        let refusal = |json: &str| Config::parse(json).unwrap_err();
        let unknown = refusal(r#"{"pools":[{"name":"a","backend":"zfs","path":"/p"}]}"#);
        assert!(matches!(&unknown, ConfigError::Backend { pool, .. } if pool == "a"), "{unknown:?}");
        assert!(unknown.to_string().contains("zfs"), "{unknown}");
        for json in [
            r#"{"pools":[{"name":"a","backend":"thinLvm","volumeGroup":"vg"}]}"#,
            r#"{"pools":[{"name":"a","backend":"thinLvm","volumeGroup":"","thinPool":"pool"}]}"#,
            r#"{"pools":[{"name":"a","backend":"thinLvm","volumeGroup":"vg","thinPool":"po ol"}]}"#,
            r#"{"pools":[{"name":"a","backend":"thinLvm","volumeGroup":"vg/x","thinPool":"pool"}]}"#,
            r#"{"pools":[{"name":"a","backend":"thinLvm","volumeGroup":"-vg","thinPool":"pool"}]}"#,
            r#"{"pools":[{"name":"","backend":"thinLvm","volumeGroup":"vg","thinPool":"pool"}]}"#,
            r#"{"pools":[{"name":"a","backend":"thinLvm","volumeGroup":"vg","thinPool":"pool","overcommit":0}]}"#,
            // Fields that belong to a directory pool.
            r#"{"pools":[{"name":"a","backend":"thinLvm","volumeGroup":"vg","thinPool":"pool","path":"/p"}]}"#,
            r#"{"pools":[{"name":"a","backend":"thinLvm","volumeGroup":"vg","thinPool":"pool","quota":true}]}"#,
            // The reverse: a field of a thin pool in a directory pool.
            r#"{"pools":[{"name":"a","path":"/p","volumeGroup":"vg"}]}"#,
            // One name for two pools, whatever their backends are.
            r#"{"pools":[{"name":"a","path":"/p"},{"name":"a","backend":"thinLvm","volumeGroup":"vg","thinPool":"pool"}]}"#,
        ] {
            assert!(Config::parse(json).is_err(), "{json}");
        }
    }

    #[test]
    fn thin_pool_gives_way_where_it_is_told_to_and_where_it_is_not_told_at_the_usual_levels() {
        let pool = |levels: &str| {
            let json = format!(
                r#"{{"pools":[{{"name":"fast","backend":"thinLvm","volumeGroup":"vg","thinPool":"pool"{levels}}}]}}"#
            );
            Config::parse(&json).map(|config| config.thin_pools[0].fill)
        };
        let usual =
            FillLimits { short_of_data: 90.0, full_of_data: 95.0, short_of_metadata: 60.0, full_of_metadata: 70.0 };
        assert_eq!(pool("").unwrap(), usual);
        assert_eq!(pool(r#","data":{},"metadata":{}"#).unwrap(), usual);
        // One level is set, the other keeps its default.
        let set = pool(r#","data":{"reclaimAt":70},"metadata":{"closeAt":65.5}"#).unwrap();
        assert_eq!(set, FillLimits { short_of_data: 70.0, full_of_metadata: 65.5, ..usual });
        let set = pool(r#","data":{"reclaimAt":80,"closeAt":85},"metadata":{"reclaimAt":40,"closeAt":50}"#).unwrap();
        let told =
            FillLimits { short_of_data: 80.0, full_of_data: 85.0, short_of_metadata: 40.0, full_of_metadata: 50.0 };
        assert_eq!(set, told);

        // The pool must start to free space before it closes, and it must close before LVM refuses
        // a snapshot in it.
        for levels in [
            r#","data":{"reclaimAt":95}"#,
            r#","data":{"reclaimAt":96,"closeAt":96}"#,
            r#","data":{"closeAt":100}"#,
            r#","data":{"reclaimAt":0}"#,
            r#","data":{"reclaimAt":-5}"#,
            r#","metadata":{"closeAt":75}"#,
            r#","metadata":{"reclaimAt":70}"#,
            r#","metadata":{"closeAt":60}"#,
        ] {
            let refused = pool(levels).unwrap_err();
            assert!(matches!(&refused, ConfigError::FillLimits(name) if name == "fast"), "{levels}: {refused:?}");
        }
        // A key that is not a level is a typo.
        assert!(matches!(pool(r#","data":{"closeAtPercent":90}"#).unwrap_err(), ConfigError::Json(_)));
        assert!(matches!(pool(r#","fill":{}"#).unwrap_err(), ConfigError::Json(_)));
        // The levels belong to a thin pool. A directory pool has none.
        let directory = r#"{"pools":[{"name":"default","path":"/mnt/pool","data":{"closeAt":90}}]}"#;
        assert!(matches!(Config::parse(directory).unwrap_err(), ConfigError::Json(_)));
    }

    #[test]
    fn parts_of_a_copy_are_one_unless_set_and_at_most_what_a_pass_is_given_out_in() {
        assert_eq!(Config::parse(r#"{"pools":[]}"#).unwrap().transfer.parallelism, 1);
        let set = Config::parse(r#"{"pools":[],"transfer":{"parallelism":64}}"#).unwrap();
        assert_eq!(set.transfer.parallelism, 64);
        for outside in [0, 65] {
            let json = format!(r#"{{"pools":[],"transfer":{{"parallelism":{outside}}}}}"#);
            let error = Config::parse(&json).unwrap_err();
            assert_eq!(error.to_string(), "transfer: parallelism must be from 1 to 64", "{outside}");
        }
    }
}
