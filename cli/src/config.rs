use std::collections::{BTreeMap, HashMap};
use std::path::Path;

use anyhow::{Context, Result, bail};
use serde::Deserialize;

/// Default kafka-clients version for envs that don't set `kafka_client_version`.
/// Picked so that pre-multi-version env files keep producing 4.2.0 builds
/// without any change. Any future change here should be a deliberate decision
/// to flip the implicit default for existing configs.
pub const DEFAULT_KAFKA_VERSION: &str = "4.2.0";

/// Flink image for envs with a `flink:` block that set no `flink.image`.
/// Must match `flink.version` in dimster-flink/pom.xml: the runner jar the
/// coordinator submits is built against that Flink version and its Kafka
/// connector.
pub const DEFAULT_FLINK_IMAGE: &str = "flink:2.2.1-java21";

/// Available Kafka client flavors, in ascending version order. Each entry
/// defines a flavor module that can be used for versions >= the min version
/// and < the next flavor's min version (or unbounded if it's the last entry).
/// The tuple is (min_major, min_minor, min_patch, flavor_name).
static KAFKA_FLAVORS: &[(u32, u32, u32, &str)] = &[
    (3, 0, 0, "3.x"),   // 3.0.0 <= v < 4.1.0
    (4, 1, 0, "4.1"),   // 4.1.0 <= v < 4.2.0
    (4, 2, 0, "4.2.0"), // 4.2.0 <= v (highest available flavor)
];

/// Maps a concrete kafka-clients version string (e.g. "3.7.2", "4.1.0",
/// "4.2.0", "4.3.0") to the dimster-kafka-X impl module that should be built
/// against it. Returns (flavor, version) where flavor is the module suffix
/// (e.g. "3.x", "4.1", "4.2.0") and version is the requested version string
/// passed through unchanged.
///
/// Automatically matches the requested version to the highest available flavor
/// that is <= the requested version. This means:
///   - 3.x.y versions use the "3.x" flavor
///   - 4.0.y versions use the "3.x" flavor (4.0 < 4.1, so uses highest below)
///   - 4.1.y versions use the "4.1" flavor
///   - 4.2.y and above (4.3.x, 4.4.x, etc.) use the "4.2.0" flavor
///
/// To add support for a new Kafka line: create the dimster-kafka-X module,
/// add the .dockerignore re-include, then add an entry to KAFKA_FLAVORS above.
pub fn parse_kafka_client_version(version: &str) -> Result<(&'static str, &str)> {
    let parts: Vec<&str> = version.split('.').collect();
    if parts.len() < 3 {
        bail!(
            "Invalid Kafka version '{}'. Expected format: major.minor.patch",
            version
        );
    }

    let major: u32 = parts[0].parse().context("Invalid major version number")?;
    let minor: u32 = parts[1].parse().context("Invalid minor version number")?;
    let patch: u32 = parts[2].parse().context("Invalid patch version number")?;

    // Find the highest flavor where flavor_version <= requested_version
    let mut best_flavor: Option<&'static str> = None;
    for &(min_major, min_minor, min_patch, flavor) in KAFKA_FLAVORS {
        if (major, minor, patch) >= (min_major, min_minor, min_patch) {
            best_flavor = Some(flavor);
        } else {
            break; // flavors are sorted ascending, so we can stop early
        }
    }

    match best_flavor {
        Some(flavor) => Ok((flavor, version)),
        None => bail!(
            "Kafka version {} is older than the minimum supported version (3.0.0)",
            version
        ),
    }
}

#[derive(Debug, Deserialize, Default)]
pub struct DimsterConfig {
    #[serde(default)]
    pub kubernetes: KubernetesConfig,
    #[serde(default)]
    pub image: ImageConfig,
    #[serde(default)]
    pub results: ResultsConfig,
    #[serde(default)]
    pub environments: HashMap<String, Environment>,
}

#[derive(Debug, Deserialize)]
pub struct KubernetesConfig {
    #[serde(default = "default_namespace")]
    pub namespace: String,
    pub context: Option<String>,
}

// Hand-written rather than derived: when the whole `kubernetes:` block is
// absent, `#[serde(default)]` on DimsterConfig uses this impl, and a derived
// Default would leave the namespace empty instead of the field default.
impl Default for KubernetesConfig {
    fn default() -> Self {
        Self {
            namespace: default_namespace(),
            context: None,
        }
    }
}

fn default_namespace() -> String {
    "dimster".to_string()
}

#[derive(Debug, Deserialize)]
pub struct ImageConfig {
    #[serde(default = "default_tag")]
    pub tag: String,
}

// Hand-written for the same reason as KubernetesConfig: `dimster init` writes
// no `image:` block, and a derived Default would give an empty tag (images
// tagged `dimster:-kafka4.2.0`, which docker rejects).
impl Default for ImageConfig {
    fn default() -> Self {
        Self { tag: default_tag() }
    }
}

// Default image tag is the CLI's own package version (set at compile time
// from cli/Cargo.toml). Keeping the tag in lock-step with the CLI version
// means a freshly-built `dimster` and the images it builds always agree on
// what "this version" is, so two co-existing checkouts at different versions
// don't overwrite each other's local image. Users can still override with
// `image.tag` in dimster-config.yaml when they need a custom tag (e.g. a
// registry pipeline that tags differently).
fn default_tag() -> String {
    env!("CARGO_PKG_VERSION").to_string()
}

#[derive(Debug, Deserialize)]
pub struct ResultsConfig {
    #[serde(default = "default_results_dir")]
    pub dir: String,
}

impl Default for ResultsConfig {
    fn default() -> Self {
        Self {
            dir: default_results_dir(),
        }
    }
}

fn default_results_dir() -> String {
    "./results".to_string()
}

#[derive(Debug, Deserialize, Clone, Default, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum DeployMode {
    /// Dimster deploys and owns the Kafka cluster.
    #[default]
    Full,
    /// Kafka is reached through the env's own `connection` block.
    External,
    /// Kafka is the cluster of another env, named in the `externalEnv` block,
    /// so several envs can run workloads against one cluster at once. Deploys
    /// like `external`; the connection is resolved from that env at run time
    /// (see `DimsterConfig::kafka_source`).
    #[serde(rename = "external-env")]
    ExternalEnv,
}

/// The `externalEnv` block of a `deploy: external-env` env: which env hosts
/// the Kafka cluster it shares. Strict, so a misplaced field (e.g. this env's
/// own `namespace`, which stays top-level) fails loudly rather than vanishing.
#[derive(Debug, Deserialize, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ExternalEnvConfig {
    /// Name of the env whose Kafka cluster this env uses: a `full` env (its
    /// in-cluster brokers) or an `external` env (its `connection` block).
    pub environment: String,
}

/// Where an env's Kafka cluster is and how to reach it, after following a
/// `deploy: external-env` reference to the env that hosts it. Commands that
/// talk to Kafka (run, inspect, kafka, logs) branch on this instead of on the
/// deploy mode, so `full`, `external` and `external-env` share one code path.
#[derive(Debug, Clone, PartialEq)]
pub enum KafkaSource {
    /// Brokers Dimster deployed for the `full` env `env`, in `namespace`.
    InCluster { env: String, namespace: String },
    /// A cluster reached with these client connection properties.
    Connection(ConnectionConfig),
}

/// One way of saving a run's Prometheus metrics into its result directory.
/// An env lists the outputs it wants under `metricsOutput`; the end-of-run
/// export (results.rs `export_metrics`) writes each listed output.
#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum MetricsOutput {
    /// Static Chart.js HTML rendering of each Grafana dashboard.
    Html,
    /// Raw samples of every metric the dashboards reference, as gzipped
    /// OpenMetrics, viewable later with `dimster dashboard --snapshot`.
    Snapshot,
}

impl MetricsOutput {
    pub fn as_str(self) -> &'static str {
        match self {
            MetricsOutput::Html => "html",
            MetricsOutput::Snapshot => "snapshot",
        }
    }
}

impl std::str::FromStr for MetricsOutput {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim() {
            "html" => Ok(MetricsOutput::Html),
            "snapshot" => Ok(MetricsOutput::Snapshot),
            other => bail!(
                "unknown metrics output '{}' (expected html, snapshot or none)",
                other
            ),
        }
    }
}

/// Parse a `--metrics-output` value: a comma-separated list of outputs, or
/// `none` for no metrics at all. `none` can't be combined with other values.
pub fn parse_metrics_output_arg(s: &str) -> Result<Vec<MetricsOutput>> {
    if s.trim() == "none" {
        return Ok(Vec::new());
    }
    let mut outputs = Vec::new();
    for item in s.split(',') {
        if item.trim().is_empty() {
            bail!("empty item in metrics output list '{}'", s);
        }
        if item.trim() == "none" {
            bail!("'none' cannot be combined with other metrics outputs");
        }
        outputs.push(item.parse()?);
    }
    Ok(outputs)
}

/// Resolve which metrics outputs to write: the CLI flag wins, then the env's
/// `metricsOutput`, then the default of HTML only. An explicitly empty list
/// (from either source) means no metrics are saved.
pub fn resolve_metrics_output(
    cli: Option<Vec<MetricsOutput>>,
    env: Option<&Environment>,
) -> Vec<MetricsOutput> {
    let chosen = cli
        .or_else(|| env.and_then(|e| e.metrics_output.clone()))
        .unwrap_or_else(|| vec![MetricsOutput::Html]);
    // Dedupe while keeping the listed order.
    let mut outputs = Vec::new();
    for o in chosen {
        if !outputs.contains(&o) {
            outputs.push(o);
        }
    }
    outputs
}

/// Kubelet CPU Manager mode that a Dimster environment expects its target
/// nodes to be running with. This is cluster/node configuration, not a
/// namespaced Kubernetes object, so Dimster validates it during deploy rather
/// than trying to mutate kubelet settings.
#[derive(Debug, Deserialize, Clone, Copy, Default, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum CpuManagerPolicy {
    /// Kubernetes' default CPU placement behaviour. In Dimster this also means
    /// "do not run CPU Manager preflight validation" for the environment.
    #[default]
    #[serde(alias = "None", alias = "NONE")]
    None,
    /// Kubelet static CPU Manager policy. Guaranteed pods with integer CPU
    /// requests can receive exclusive CPUs from the node cpuset.
    #[serde(alias = "Static", alias = "STATIC")]
    Static,
}

/// Desired kubelet CPU Manager shape for benchmark-fidelity deployments.
/// The struct exists at the environment level because CPU Manager settings are
/// properties of the nodes selected by an environment, while Kafka/worker
/// manifests only provide the Guaranteed, integer-CPU pod shape that lets the
/// kubelet use those settings.
#[derive(Debug, Deserialize, Clone, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CpuManagerConfig {
    #[serde(default)]
    pub policy: CpuManagerPolicy,
    /// When true, `policy` must be `static`, and deploy validates that kubelet
    /// has `cpuManagerPolicyOptions.full-pcpus-only` enabled. Kubernetes then
    /// allocates whole physical cores on SMT systems instead of individual
    /// hardware threads.
    #[serde(default)]
    pub full_pcpus_only: bool,
}

/// Local Kubernetes distribution. Determines how a freshly built image is
/// loaded into the cluster — each distro has its own loader command (or
/// none, in the case of Docker Desktop / OrbStack which share the host's
/// Docker daemon with the embedded cluster). Only meaningful for envs
/// that build local images (image name without a registry); ignored for
/// envs whose image is pushed to a registry.
// Implements both serde::Deserialize (for parsing dimster-config.yaml)
// AND clap::ValueEnum (for use as a CLI flag value, e.g.
// `dimster init --local-k8s-distro k3d`). clap's default rename is
// kebab-case-lower of the variant name, which already matches our serde
// rename map (Minikube → "minikube", DockerDesktop → "docker-desktop", …)
// so no per-variant clap attribute is needed.
#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Distro {
    #[serde(rename = "minikube")]
    Minikube,
    #[serde(rename = "k3d")]
    K3d,
    #[serde(rename = "kind")]
    Kind,
    /// Covers both Docker Desktop's built-in Kubernetes and OrbStack's
    /// Kubernetes — both expose the cluster via the host docker daemon,
    /// so a `docker build` is immediately visible to the cluster and no
    /// explicit image-load step is required.
    #[serde(rename = "docker-desktop", alias = "orbstack")]
    DockerDesktop,
}

#[derive(Debug, Deserialize, Default, Clone)]
pub struct Environment {
    pub image: Option<String>,
    pub context: Option<String>,
    /// Per-environment namespace override. When set, this env deploys
    /// into the named namespace; when absent, falls back to the global
    /// `kubernetes.namespace` field. Lets you run two `dimster deploy`
    /// instances side-by-side (e.g. `local` and `localTwo`) without
    /// keeping separate config files — even on the same cluster.
    pub namespace: Option<String>,
    /// Local Kubernetes distribution. Only consulted when the image is
    /// local (no registry URL). Defaults to Minikube when absent so
    /// existing configs without a `distro:` field keep their prior
    /// behavior.
    pub distro: Option<Distro>,
    pub system: Option<String>,
    pub hardware: Option<String>,
    /// Concrete kafka-clients version this env's worker and coordinator pods
    /// should be built against (e.g. "3.7.2", "3.9.0", "4.1.0", "4.2.0").
    /// `parse_kafka_client_version` maps it to the matching dimster-kafka-X
    /// impl module and to the `-Dkafka.version=...` Maven override. Defaults
    /// to `DEFAULT_KAFKA_VERSION` ("4.2.0") so env files written before the
    /// multi-version refactor keep deploying the historical 4.2.0 image.
    #[serde(default)]
    pub kafka_client_version: Option<String>,
    /// The dimster-kafka-X impl module to build against, instead of the one
    /// `kafka_client_version` maps to: one of `KAFKA_FLAVORS` (`3.x`, `4.1`,
    /// `4.2.0`). Useful for clients whose versions are not standard releases
    /// (e.g. local snapshots), so the version is passed through as is.
    #[serde(default)]
    pub kafka_client_flavor: Option<String>,
    #[serde(default)]
    pub deploy: DeployMode,
    /// For `deploy: external-env`: the env hosting the Kafka cluster.
    #[serde(default, rename = "externalEnv")]
    pub external_env: Option<ExternalEnvConfig>,
    /// Tag that scopes the Kafka topics and groups this env's coordinator
    /// creates and deletes (`dimster-<tag>-...`), so envs sharing a cluster
    /// leave each other's alone. Defaults to the env name (see
    /// `DimsterConfig::topic_tag`).
    #[serde(default, rename = "topicTag")]
    pub topic_tag: Option<String>,
    /// Optional validation-only kubelet CPU Manager expectation. Omitted or
    /// `policy: none` keeps current behaviour. `policy: static` asks deploy to
    /// verify that benchmark pods can receive exclusive CPUs on their selected
    /// nodes before any manifests are applied.
    #[serde(default, rename = "cpuManager")]
    pub cpu_manager: Option<CpuManagerConfig>,
    #[serde(default)]
    pub connection: Option<ConnectionConfig>,
    #[serde(default)]
    pub kafka: Option<KafkaEnvConfig>,
    #[serde(default)]
    pub workers: Option<WorkersEnvConfig>,
    #[serde(default)]
    pub coordinator: Option<CoordinatorEnvConfig>,
    #[serde(default)]
    pub monitoring: Option<MonitoringEnvConfig>,
    /// Optional Flink session cluster for workloads with a Flink SQL stage.
    /// Absent means no Flink is deployed.
    #[serde(default)]
    pub flink: Option<FlinkEnvConfig>,
    /// Which metrics outputs to save after a run. `None` (key absent) means
    /// the default of `[html]`; an explicit `[]` saves no metrics. Overridden
    /// by `--metrics-output` on the CLI (see `resolve_metrics_output`).
    #[serde(default, rename = "metricsOutput")]
    pub metrics_output: Option<Vec<MetricsOutput>>,
}

/// Kubernetes resource requests (cpu and memory) for a pod.
#[derive(Debug, Deserialize, Default, Clone)]
pub struct ResourceRequests {
    pub cpu: Option<String>,
    pub memory: Option<String>,
}

#[derive(Debug, Deserialize, Default, Clone)]
#[serde(rename_all = "camelCase")]
pub struct KafkaEnvConfig {
    pub replicas: Option<u32>,
    /// Docker image name (without tag). Defaults to "apache/kafka".
    /// Combined with `version` to form the full image reference, e.g. "apache/kafka:4.2.0".
    pub image: Option<String>,
    pub version: Option<String>,
    /// True when `image:version` is an image built on this host rather than
    /// one in a registry. Deploy then loads it into the env's local Kubernetes
    /// distribution (see `distro`), the broker pods never pull it, and a
    /// rebuilt image recreates the brokers.
    #[serde(default)]
    pub local_image: bool,
    pub pvc_size: Option<String>,
    pub pvc_storage_class: Option<String>,
    pub heap: Option<String>,
    /// Arbitrary environment variables to set on broker pods. Env var names
    /// are case-sensitive and passed through verbatim (e.g. "KAFKA_OPTS",
    /// "CUSTOM_VAR"). When both `heap` and `env.KAFKA_HEAP_OPTS` are set,
    /// the explicit env map value wins.
    #[serde(default)]
    pub env: HashMap<String, String>,
    #[serde(default)]
    pub requests: Option<ResourceRequests>,
    pub broker_config: Option<String>,
    pub extra_config: Option<String>,
    pub log_config: Option<String>,
    /// Override log4j MaxFileSize for the server log file (e.g. "200MB").
    /// Applied on top of the log config file if specified.
    pub log_max_file_size: Option<String>,
    /// Override log4j MaxBackupIndex for the server log file (e.g. 20).
    /// Applied on top of the log config file if specified.
    pub log_max_backup_index: Option<u32>,
    pub node_label: Option<String>,
    /// Optional TLS / mTLS configuration. When `enabled: true`, deploy adds
    /// an SSL listener (default port 9094) alongside the existing PLAINTEXT
    /// listener (9092), provisions a self-signed CA + broker + client cert
    /// into Kubernetes Secrets, and mounts those secrets into the broker,
    /// worker, and coordinator pods. Workloads opt in to TLS by adding
    /// `commonConfig.security.protocol: SSL` to their kafkaConfig — the
    /// run command auto-rewrites the bootstrap port and injects the SSL
    /// keystore/truststore properties at run time. Without that key, a
    /// workload uses PLAINTEXT, so a single campaign can mix TLS and
    /// non-TLS workloads against the same cluster.
    pub tls: Option<KafkaTlsConfig>,
}

/// In-cluster mTLS settings for `full` deploy mode. All fields optional —
/// `enabled` is the only switch a user typically sets. Lives under
/// `kafka.tls` in dimster-config.yaml.
#[derive(Debug, Deserialize, Default, Clone)]
#[serde(rename_all = "camelCase")]
pub struct KafkaTlsConfig {
    /// Master switch. When false (or the section is absent), deploy behaves
    /// exactly as before: no SSL listener, no certificate provisioning.
    #[serde(default)]
    pub enabled: bool,
    /// When true, also flip inter-broker traffic to SSL. Default false so
    /// the SSL listener only adds **client-side** TLS overhead — useful for
    /// isolating the cost of TLS for producers/consumers from the cost of
    /// TLS for replication.
    #[serde(default)]
    pub inter_broker: bool,
    /// Port for the SSL listener. Defaults to 9094 (keeping 9092 for
    /// PLAINTEXT and 9093 for the controller listener).
    pub ssl_port: Option<u16>,
}

impl KafkaTlsConfig {
    /// Resolved SSL listener port — explicit value or 9094 default.
    pub fn resolved_ssl_port(&self) -> u16 {
        self.ssl_port.unwrap_or(9094)
    }
}

#[derive(Debug, Deserialize, Default, Clone)]
#[serde(rename_all = "camelCase")]
pub struct WorkersEnvConfig {
    pub replicas: Option<u32>,
    pub heap: Option<String>,
    #[serde(default)]
    pub requests: Option<ResourceRequests>,
    pub node_label: Option<String>,
    pub log_config: Option<String>,
    /// Producer/consumer split across the worker pool. When absent, the
    /// coordinator defaults to `mixed` (every worker runs both roles).
    /// In `separated` mode, exactly one of `ratio` or (`producers` +
    /// `consumers`) must be set.
    #[serde(default)]
    pub assignment: Option<WorkerAssignmentConfig>,
}

/// How producer and consumer instances are distributed across the worker
/// pool. Lives under `workers.assignment` in the env config; forwarded to
/// the coordinator for `run`, `drain-backlog`, and `explore` (ignored by
/// `correctness`, which co-locates producers and consumers per topic).
#[derive(Debug, Deserialize, Default, Clone)]
#[serde(rename_all = "camelCase")]
pub struct WorkerAssignmentConfig {
    /// `mixed` (default) or `separated`.
    pub mode: Option<String>,
    /// Producer:consumer ratio, e.g. "1:2". Only valid in separated mode.
    pub ratio: Option<String>,
    /// Explicit producer worker count (alternative to `ratio`).
    pub producers: Option<u32>,
    /// Explicit consumer worker count (alternative to `ratio`).
    pub consumers: Option<u32>,
}

impl WorkerAssignmentConfig {
    /// Whether this assignment pins producers and consumers to disjoint worker pools.
    pub fn is_separated(&self) -> bool {
        matches!(self.mode.as_deref(), Some("separated" | "ensemble"))
    }
}

#[derive(Debug, Deserialize, Default, Clone)]
#[serde(rename_all = "camelCase")]
pub struct CoordinatorEnvConfig {
    pub heap: Option<String>,
    #[serde(default)]
    pub requests: Option<ResourceRequests>,
    /// Optional explicit node affinity label (`key=value`). When omitted,
    /// `dimster deploy` inherits `monitoring.nodeLabel` (or `workers.nodeLabel`).
    pub node_label: Option<String>,
}

#[derive(Debug, Deserialize, Default, Clone)]
#[serde(rename_all = "camelCase")]
pub struct MonitoringEnvConfig {
    pub node_label: Option<String>,
    pub prometheus: Option<MonitoringResourceConfig>,
    pub grafana: Option<MonitoringResourceConfig>,
    /// Scrape the kubelets' cAdvisor for per-container (cgroup) CPU, disk
    /// and network, which the resources report splits by service. Off by
    /// default: it needs a cluster-scoped ClusterRole (see `cadvisor.rs`).
    pub cgroup_metrics: Option<bool>,
}

#[derive(Debug, Deserialize, Default, Clone)]
#[serde(rename_all = "camelCase")]
pub struct MonitoringResourceConfig {
    #[serde(default)]
    pub requests: Option<ResourceRequests>,
}

/// A Flink session cluster (one JobManager, N TaskManagers) deployed next to
/// the workers. The coordinator runs one job per test point on it for
/// workloads with a `flink` block. Lives under `flink` in an environment.
#[derive(Debug, Deserialize, Default, Clone)]
#[serde(rename_all = "camelCase")]
pub struct FlinkEnvConfig {
    /// Full image reference. Defaults to `DEFAULT_FLINK_IMAGE`.
    pub image: Option<String>,
    #[serde(default)]
    pub jobmanager: Option<FlinkJobManagerConfig>,
    #[serde(default)]
    pub taskmanagers: Option<FlinkTaskManagerConfig>,
    /// Extra Flink cluster configuration (`key: value`), appended after
    /// the settings Dimster derives, so it can override them. Values may be
    /// YAML scalars of any type (`taskmanager.memory.network.fraction: 0.2`).
    #[serde(default)]
    pub config: BTreeMap<String, serde_yaml::Value>,
}

#[derive(Debug, Deserialize, Default, Clone)]
#[serde(rename_all = "camelCase")]
pub struct FlinkJobManagerConfig {
    /// The memory request also sets `jobmanager.memory.process.size`.
    #[serde(default)]
    pub requests: Option<ResourceRequests>,
    pub node_label: Option<String>,
}

#[derive(Debug, Deserialize, Default, Clone)]
#[serde(rename_all = "camelCase")]
pub struct FlinkTaskManagerConfig {
    pub replicas: Option<u32>,
    /// Task slots per TaskManager. A job of parallelism P needs P free slots.
    pub slots: Option<u32>,
    /// The memory request also sets `taskmanager.memory.process.size`.
    #[serde(default)]
    pub requests: Option<ResourceRequests>,
    pub node_label: Option<String>,
}

impl FlinkEnvConfig {
    pub fn image(&self) -> &str {
        self.image.as_deref().unwrap_or(DEFAULT_FLINK_IMAGE)
    }

    /// `config` with each value rendered as Flink expects it in its
    /// configuration file (scalars as written, `true`/`false`, numbers).
    pub fn config_strings(&self) -> Vec<(String, String)> {
        self.config
            .iter()
            .map(|(k, v)| {
                let value = match v {
                    serde_yaml::Value::String(s) => s.clone(),
                    serde_yaml::Value::Bool(b) => b.to_string(),
                    serde_yaml::Value::Number(n) => n.to_string(),
                    serde_yaml::Value::Null => String::new(),
                    other => serde_yaml::to_string(other)
                        .unwrap_or_default()
                        .trim()
                        .to_string(),
                };
                (k.clone(), value)
            })
            .collect()
    }
}

/// Connection details for an external Kafka-compatible cluster.
/// All keys use standard Kafka dot-syntax (e.g. `bootstrap.servers`,
/// `security.protocol`) and are injected as-is into client configs.
#[derive(Debug, Deserialize, Clone, PartialEq)]
pub struct ConnectionConfig {
    #[serde(flatten)]
    pub properties: BTreeMap<String, String>,
}

impl ConnectionConfig {
    /// Returns the `bootstrap.servers` value, or an error if missing.
    pub fn bootstrap_servers(&self) -> Result<&str> {
        self.properties
            .get("bootstrap.servers")
            .map(|s| s.as_str())
            .ok_or_else(|| {
                anyhow::anyhow!("connection section is missing required key 'bootstrap.servers'")
            })
    }

    /// Format all connection properties as Java-style key=value lines.
    pub fn to_common_config_lines(&self) -> Vec<String> {
        self.properties
            .iter()
            .map(|(key, value)| format!("{}: \"{}\"", key, value))
            .collect()
    }
}

impl Environment {
    /// Whether Prometheus scrapes per-container cgroup metrics
    /// (`monitoring.cgroupMetrics`, default false).
    pub fn cgroup_metrics(&self) -> bool {
        self.monitoring
            .as_ref()
            .and_then(|m| m.cgroup_metrics)
            .unwrap_or(false)
    }

    /// Returns true when the environment does not deploy Kafka: it uses an
    /// external cluster, either its own `connection` or another env's Kafka.
    pub fn is_external(&self) -> bool {
        matches!(self.deploy, DeployMode::External | DeployMode::ExternalEnv)
    }

    /// Returns the resolved TLS config when the env has it enabled. None
    /// when TLS is absent or `enabled: false`. Lets callers check both
    /// presence and the master switch in one call.
    pub fn tls_config(&self) -> Option<&KafkaTlsConfig> {
        self.kafka
            .as_ref()
            .and_then(|k| k.tls.as_ref())
            .filter(|t| t.enabled)
    }

    /// Resolved local-Kubernetes distribution for this env. Defaults to
    /// Minikube when no `distro:` field is set, preserving prior behavior
    /// for configs written before the field existed.
    pub fn distro(&self) -> Distro {
        self.distro.unwrap_or(Distro::Minikube)
    }

    /// Resolves this env's kafka-clients version to a (flavor, version) pair.
    /// The `flavor` is the dimster-kafka-X / package-X module suffix used in
    /// the build pipeline; the `version` is the concrete kafka-clients version
    /// to pass to Maven via `-Dkafka.version=...` and to use as the Docker
    /// image tag suffix. See `parse_kafka_client_version` for the mapping
    /// rules and supported lines.
    ///
    /// Returns the parsed result of `kafka_client_version` if set, or the
    /// `DEFAULT_KAFKA_VERSION` parsed otherwise. Errors on unsupported
    /// versions so typos surface at command time instead of as a confusing
    /// "image not found" later.
    ///
    /// `kafka_client_flavor`, if set, chooses the flavor, and the version is
    /// passed through as is.
    pub fn kafka_flavor(&self) -> Result<(&'static str, &str)> {
        let version = self
            .kafka_client_version
            .as_deref()
            .unwrap_or(DEFAULT_KAFKA_VERSION);
        let Some(requested) = self.kafka_client_flavor.as_deref() else {
            return parse_kafka_client_version(version);
        };
        let flavor = KAFKA_FLAVORS
            .iter()
            .map(|&(_, _, _, flavor)| flavor)
            .find(|&flavor| flavor == requested);
        let Some(flavor) = flavor else {
            let known: Vec<&str> = KAFKA_FLAVORS
                .iter()
                .map(|&(_, _, _, flavor)| flavor)
                .collect();
            bail!(
                "Unknown kafka_client_flavor '{}'. Expected one of: {}",
                requested,
                known.join(", ")
            );
        };
        Ok((flavor, version))
    }

    /// A minimal environment has no kafka, workers, or coordinator config
    /// sections — just identity fields (image, context, distro, etc.).
    /// Minimal environments receive tiny resource defaults suitable for
    /// quick local testing on constrained clusters; non-minimal environments
    /// receive larger production-grade defaults for unspecified fields.
    pub fn is_minimal(&self) -> bool {
        self.kafka.is_none() && self.workers.is_none() && self.coordinator.is_none()
    }

    /// Validate the environment configuration on its own. Checks that need
    /// the rest of the config (the env an `external-env` env points at) live
    /// in `DimsterConfig::validate_external_env`.
    pub fn validate(&self, name: &str) -> Result<()> {
        if self.deploy == DeployMode::External {
            match &self.connection {
                None => bail!(
                    "Environment '{}' has deploy: external but no connection section. \
                     External mode requires a connection with at least bootstrap.servers.",
                    name
                ),
                Some(conn) => {
                    conn.bootstrap_servers()?;
                }
            }
        }
        if self.deploy == DeployMode::ExternalEnv {
            if self.external_env.is_none() {
                bail!(
                    "Environment '{}' has deploy: external-env but no externalEnv section. \
                     Name the env hosting the Kafka cluster with externalEnv.environment.",
                    name
                );
            }
            if self.connection.is_some() || self.kafka.is_some() {
                bail!(
                    "Environment '{}' has deploy: external-env, so its Kafka comes from the env \
                     named in externalEnv. Remove its connection and kafka sections.",
                    name
                );
            }
        } else if self.external_env.is_some() {
            bail!(
                "Environment '{}' has an externalEnv section but deploy is not external-env. \
                 Set deploy: external-env or remove the section.",
                name
            );
        }
        validate_topic_tag(name, self.topic_tag.as_deref().unwrap_or(name))?;
        if let Some(flink) = &self.flink {
            let tm = flink.taskmanagers.as_ref();
            if tm.and_then(|t| t.replicas) == Some(0) || tm.and_then(|t| t.slots) == Some(0) {
                bail!(
                    "Environment '{}' sets flink.taskmanagers.replicas or slots to 0. \
                     A Flink job needs at least one task slot; remove the flink block to deploy no Flink.",
                    name
                );
            }
            crate::commands::flink::check_memory(flink, name)?;
        }
        if let Some(kafka) = &self.kafka
            && kafka.version.is_none()
            && (kafka.image.is_some() || kafka.local_image)
        {
            bail!(
                "Environment '{}' sets kafka.image or kafka.localImage but no kafka.version. \
                 The image is deployed as <image>:<version>, so set kafka.version to its tag.",
                name
            );
        }
        if let Some(cpu_manager) = &self.cpu_manager {
            if cpu_manager.policy == CpuManagerPolicy::None && cpu_manager.full_pcpus_only {
                bail!(
                    "Environment '{}' sets cpuManager.fullPcpusOnly but cpuManager.policy is none. \
                     Set policy: static or remove fullPcpusOnly.",
                    name
                );
            }
        }
        if let Some(assignment) = self.workers.as_ref().and_then(|w| w.assignment.as_ref()) {
            validate_worker_assignment(name, assignment)?;
        }
        Ok(())
    }
}

/// Validates `workers.assignment` so typos (such as `mode: separate`) or
/// partial splits fail at config load instead of silently falling back to
/// `mixed` or a default ratio on the coordinator.
fn validate_worker_assignment(env_name: &str, assignment: &WorkerAssignmentConfig) -> Result<()> {
    let mode = assignment.mode.as_deref().unwrap_or("mixed");
    let is_separated = match mode {
        "mixed" | "swarm" => false,
        "separated" | "ensemble" => true,
        other => bail!(
            "Environment '{}' has invalid workers.assignment.mode '{}'. \
             Expected 'mixed' or 'separated'.",
            env_name,
            other
        ),
    };

    let has_ratio = assignment.ratio.is_some();
    let has_producers = assignment.producers.is_some();
    let has_consumers = assignment.consumers.is_some();

    if !is_separated {
        if has_ratio || has_producers || has_consumers {
            bail!(
                "Environment '{}' sets workers.assignment split options (ratio/producers/consumers) \
                 but workers.assignment.mode is '{}'. Set mode: separated or remove the split fields.",
                env_name,
                mode
            );
        }
        return Ok(());
    }

    if has_ratio && (has_producers || has_consumers) {
        bail!(
            "Environment '{}' sets both workers.assignment.ratio and producers/consumers. \
             Use either ratio or producers + consumers, not both.",
            env_name
        );
    }

    if has_producers != has_consumers {
        bail!(
            "Environment '{}' must set both workers.assignment.producers and \
             workers.assignment.consumers together.",
            env_name
        );
    }

    if let (Some(p), Some(c)) = (assignment.producers, assignment.consumers) {
        if p == 0 || c == 0 {
            bail!(
                "Environment '{}' has workers.assignment.producers={} and consumers={}; \
                 both must be >= 1.",
                env_name,
                p,
                c
            );
        }
    }

    if let Some(ratio) = &assignment.ratio {
        let valid = ratio
            .split_once(':')
            .filter(|(_, rhs)| !rhs.contains(':'))
            .and_then(|(lhs, rhs)| Some((lhs.parse::<u32>().ok()?, rhs.parse::<u32>().ok()?)))
            .is_some_and(|(p, c)| p >= 1 && c >= 1);
        if !valid {
            bail!(
                "Environment '{}' has invalid workers.assignment.ratio '{}'. \
                 Expected '<producers>:<consumers>' with positive integers (e.g. '1:2').",
                env_name,
                ratio
            );
        }
    }

    Ok(())
}

/// A topic tag becomes part of Kafka topic and group names
/// (`dimster-<tag>-...`). It may use what Kafka allows in a topic name except
/// `-`: the `-` after the tag ends it, so no tag's names can start with
/// another tag's prefix (`dimster-a-` never matches `dimster-ab-...`). Must
/// match the coordinator's check in `KafkaCluster.validateTag`.
fn validate_topic_tag(env_name: &str, tag: &str) -> Result<()> {
    let valid = !tag.is_empty()
        && tag
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '_');
    if !valid {
        bail!(
            "Environment '{}' has topic tag '{}', which can only use letters, digits, '.' and '_' \
             (it prefixes Kafka topic names). The tag defaults to the env name; set topicTag to \
             override it.",
            env_name,
            tag
        );
    }
    Ok(())
}

impl DimsterConfig {
    pub fn load(path: &Path) -> Result<Self> {
        if !path.exists() {
            return Ok(Self::default());
        }
        let content = std::fs::read_to_string(path)
            .with_context(|| format!("Failed to read config file: {}", path.display()))?;
        let config: DimsterConfig = serde_yaml::from_str(&content)
            .with_context(|| format!("Failed to parse config file: {}", path.display()))?;
        Ok(config)
    }

    /// Load the config file and apply repeatable `dimster deploy
    /// --env-override path=value` entries to one named environment before
    /// deserializing into the normal typed config model.
    ///
    /// The override layer intentionally lives here instead of in deploy.rs:
    /// deploy should not have a second configuration interpretation path. It
    /// should receive an `Environment` exactly as if the user had edited
    /// `dimster-config.yaml` for this one command invocation.
    pub fn load_with_env_overrides(
        path: &Path,
        env_name: &str,
        overrides: &[String],
    ) -> Result<Self> {
        if overrides.is_empty() {
            return Self::load(path);
        }
        let root = Self::yaml_root_with_env_overrides(path, env_name, overrides)?;
        let config = config_from_yaml_root(path, root)?;
        config.get_env(env_name)?;
        Ok(config)
    }

    pub(crate) fn yaml_root_with_env_overrides(
        path: &Path,
        env_name: &str,
        overrides: &[String],
    ) -> Result<serde_yaml::Value> {
        if !path.exists() {
            bail!(
                "Cannot apply --env-override because config file does not exist: {}",
                path.display()
            );
        }
        let content = std::fs::read_to_string(path)
            .with_context(|| format!("Failed to read config file: {}", path.display()))?;
        let mut root: serde_yaml::Value = serde_yaml::from_str(&content)
            .with_context(|| format!("Failed to parse config file: {}", path.display()))?;
        if !overrides.is_empty() {
            apply_env_overrides(&mut root, env_name, overrides)?;
        }
        Ok(root)
    }

    pub fn get_env(&self, name: &str) -> Result<&Environment> {
        let env = self.environments.get(name).with_context(|| {
            let available: Vec<&String> = self.environments.keys().collect();
            format!("Unknown environment '{}'. Available: {:?}", name, available)
        })?;
        env.validate(name)?;
        if env.deploy == DeployMode::ExternalEnv {
            self.validate_external_env(name, env)?;
        }
        Ok(env)
    }

    /// Checks an `external-env` env against the env hosting its Kafka: the
    /// host must exist and own a cluster (`full` or `external`, not another
    /// reference), an in-cluster host must be reachable by DNS (same k8s
    /// context) and the two envs must not share a namespace, because every
    /// Dimster resource has a fixed name and they would overwrite each other.
    fn validate_external_env(&self, name: &str, env: &Environment) -> Result<()> {
        let host_name = &env
            .external_env
            .as_ref()
            .expect("validate requires externalEnv for external-env")
            .environment;
        if host_name == name {
            bail!(
                "Environment '{}' names itself in externalEnv.environment.",
                name
            );
        }
        let host = self.environments.get(host_name).with_context(|| {
            format!(
                "Environment '{}' uses the Kafka of environment '{}' (externalEnv.environment), \
                 which is not defined",
                name, host_name
            )
        })?;
        host.validate(host_name)?;
        if host.deploy == DeployMode::ExternalEnv {
            bail!(
                "Environment '{}' uses the Kafka of '{}', which itself has deploy: external-env. \
                 Point externalEnv.environment at the env that hosts the cluster.",
                name,
                host_name
            );
        }
        let (context, host_context) = (self.kubectl_context(name), self.kubectl_context(host_name));
        let same_context = context == host_context;
        if host.deploy == DeployMode::Full && !same_context {
            let show = |c: &Option<String>| {
                c.as_deref()
                    .map_or("the current context".to_string(), |c| format!("'{}'", c))
            };
            bail!(
                "Environment '{}' uses the in-cluster Kafka of '{}', so both must run on the same \
                 Kubernetes cluster, but their kubectl contexts differ ({} vs {}). Set the same \
                 `context:` on both.",
                name,
                host_name,
                show(&context),
                show(&host_context)
            );
        }
        let ns = self.kubectl_namespace(name);
        if same_context && ns == self.kubectl_namespace(host_name) {
            bail!(
                "Environment '{}' would deploy into namespace '{}', the namespace of '{}' whose Kafka \
                 it uses. Dimster resources have fixed names, so each env needs its own namespace: \
                 set e.g. `namespace: dimster-{}` on '{}'.",
                name,
                ns,
                host_name,
                name.to_lowercase(),
                name
            );
        }
        Ok(())
    }

    /// Where `env_name`'s Kafka is, following an `external-env` reference to
    /// the env that hosts it. Validates the env (and its host) first.
    pub fn kafka_source(&self, env_name: &str) -> Result<KafkaSource> {
        let env = self.get_env(env_name)?;
        let (host_name, host) = match &env.external_env {
            Some(ext) if env.deploy == DeployMode::ExternalEnv => (
                ext.environment.as_str(),
                &self.environments[&ext.environment],
            ),
            _ => (env_name, env),
        };
        // A connection block wins, as it always has for `dimster run`;
        // without one the host's brokers are Dimster's own, in its namespace.
        Ok(match &host.connection {
            Some(conn) => KafkaSource::Connection(conn.clone()),
            None => KafkaSource::InCluster {
                env: host_name.to_string(),
                namespace: self.kubectl_namespace(host_name),
            },
        })
    }

    /// The `external-env` envs whose Kafka is `env_name`'s, sorted.
    pub fn kafka_users(&self, env_name: &str) -> Vec<String> {
        let mut users: Vec<String> = self
            .environments
            .iter()
            .filter(|(_, e)| {
                e.deploy == DeployMode::ExternalEnv
                    && e.external_env.as_ref().map(|x| x.environment.as_str()) == Some(env_name)
            })
            .map(|(n, _)| n.clone())
            .collect();
        users.sort();
        users
    }

    /// The tag scoping `env_name`'s Kafka topics and groups: its `topicTag`,
    /// or the env name itself.
    pub fn topic_tag(&self, env_name: &str) -> String {
        self.environments
            .get(env_name)
            .and_then(|e| e.topic_tag.clone())
            .unwrap_or_else(|| env_name.to_string())
    }

    /// Get the kubectl context for an environment, falling back to global config.
    pub fn kubectl_context(&self, env_name: &str) -> Option<String> {
        self.environments
            .get(env_name)
            .and_then(|e| e.context.clone())
            .or_else(|| self.kubernetes.context.clone())
    }

    /// Get the kubernetes namespace for an environment, falling back to
    /// the global `kubernetes.namespace`. Mirrors `kubectl_context` so
    /// each env can pin its own namespace (enables side-by-side deploys
    /// of two envs on the same cluster, into different namespaces).
    pub fn kubectl_namespace(&self, env_name: &str) -> String {
        self.environments
            .get(env_name)
            .and_then(|e| e.namespace.clone())
            .unwrap_or_else(|| self.kubernetes.namespace.clone())
    }
}

fn config_from_yaml_root(path: &Path, root: serde_yaml::Value) -> Result<DimsterConfig> {
    // Deserialize through YAML text, matching `load`. `serde_yaml::from_str`
    // accepts common config conveniences such as `cpu: 4` for string-backed
    // resource fields, while `from_value` is stricter and would make
    // deploy-only overrides reject config files that otherwise load fine.
    let overridden = serde_yaml::to_string(&root).with_context(|| {
        format!(
            "Failed to serialize overridden config file: {}",
            path.display()
        )
    })?;
    let config: DimsterConfig = serde_yaml::from_str(&overridden)
        .with_context(|| format!("Failed to parse overridden config file: {}", path.display()))?;
    Ok(config)
}

fn apply_env_overrides(
    root: &mut serde_yaml::Value,
    env_name: &str,
    overrides: &[String],
) -> Result<()> {
    let environments = root
        .get_mut("environments")
        .and_then(|v| v.as_mapping_mut())
        .ok_or_else(|| anyhow::anyhow!("Config has no environments mapping"))?;
    let env_key = serde_yaml::Value::String(env_name.to_string());
    let env = environments
        .get_mut(&env_key)
        .ok_or_else(|| anyhow::anyhow!("Environment '{}' not found", env_name))?;

    for assignment in overrides {
        let (path, value) = parse_override_assignment(assignment)?;
        set_nested_yaml_value(env, &path, value)
            .with_context(|| format!("Invalid --env-override '{}'", assignment))?;
    }
    Ok(())
}

fn parse_override_assignment(raw: &str) -> Result<(Vec<String>, serde_yaml::Value)> {
    let (path, value_raw) = raw
        .split_once('=')
        .ok_or_else(|| anyhow::anyhow!("expected key=value"))?;
    let path: Vec<String> = path.split('.').map(|s| s.to_string()).collect();
    if path.is_empty() || path.iter().any(|s| s.is_empty()) {
        bail!("override path must contain non-empty dot-separated segments");
    }
    Ok((path, coerce_yaml_value(value_raw)))
}

fn coerce_yaml_value(raw: &str) -> serde_yaml::Value {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("true") {
        return serde_yaml::Value::Bool(true);
    }
    if trimmed.eq_ignore_ascii_case("false") {
        return serde_yaml::Value::Bool(false);
    }
    if trimmed.eq_ignore_ascii_case("null") {
        return serde_yaml::Value::Null;
    }
    if let Ok(n) = trimmed.parse::<i64>() {
        return serde_yaml::Value::Number(n.into());
    }
    if let Ok(n) = trimmed.parse::<f64>() {
        return serde_yaml::Value::Number(n.into());
    }
    serde_yaml::Value::String(raw.to_string())
}

fn set_nested_yaml_value(
    root: &mut serde_yaml::Value,
    path: &[String],
    value: serde_yaml::Value,
) -> Result<()> {
    let mut current = root;
    for segment in &path[..path.len() - 1] {
        let map = current
            .as_mapping_mut()
            .ok_or_else(|| anyhow::anyhow!("'{}' is not a mapping", segment))?;
        let key = serde_yaml::Value::String(segment.clone());
        if !map.contains_key(&key) {
            map.insert(key.clone(), serde_yaml::Value::Mapping(Default::default()));
        }
        current = map.get_mut(&key).unwrap();
    }

    let map = current
        .as_mapping_mut()
        .ok_or_else(|| anyhow::anyhow!("target parent is not a mapping"))?;
    map.insert(
        serde_yaml::Value::String(path.last().unwrap().clone()),
        value,
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_top_level_blocks_use_field_defaults() {
        let config: DimsterConfig = serde_yaml::from_str("environments: {}").unwrap();
        assert_eq!(config.kubernetes.namespace, "dimster");
        assert_eq!(config.image.tag, env!("CARGO_PKG_VERSION"));
        assert_eq!(config.results.dir, "./results");
    }

    fn config_with_namespaces(global: &str, envs: &[(&str, Option<&str>)]) -> DimsterConfig {
        let mut environments = HashMap::new();
        for (name, ns) in envs {
            environments.insert(
                (*name).into(),
                Environment {
                    namespace: ns.map(|s| s.to_string()),
                    ..Default::default()
                },
            );
        }
        DimsterConfig {
            kubernetes: KubernetesConfig {
                namespace: global.into(),
                context: None,
            },
            environments,
            ..Default::default()
        }
    }

    /// The whole point of `Environment.namespace`: an env without an
    /// override inherits the global namespace, but an env that sets one
    /// gets its own namespace. This is how two envs in the same config
    /// file can deploy side-by-side on the same cluster.
    #[test]
    fn kubectl_namespace_prefers_env_override_then_falls_back_to_global() {
        let cfg = config_with_namespaces(
            "dimster",
            &[("local", None), ("localTwo", Some("dimster2"))],
        );
        assert_eq!(cfg.kubectl_namespace("local"), "dimster");
        assert_eq!(cfg.kubectl_namespace("localTwo"), "dimster2");
        // Unknown env falls back to global rather than panicking — keeps
        // make_kubectl resilient when called early in command dispatch
        // before env validation runs.
        assert_eq!(cfg.kubectl_namespace("unknown"), "dimster");
    }

    fn env_from_yaml(yaml: &str) -> Result<Environment> {
        Ok(serde_yaml::from_str(yaml)?)
    }

    #[test]
    fn flink_block_is_optional_and_defaults_its_image() {
        let none = env_from_yaml("image: dimster").unwrap();
        assert!(none.flink.is_none());

        let env = env_from_yaml(
            "flink:\n  taskmanagers:\n    replicas: 2\n    slots: 4\n    nodeLabel: role=flink\n  \
             config:\n    taskmanager.memory.network.fraction: 0.2\n    pipeline.object-reuse: true\n",
        )
        .unwrap();
        let flink = env.flink.as_ref().unwrap();
        assert_eq!(flink.image(), DEFAULT_FLINK_IMAGE);
        let tm = flink.taskmanagers.as_ref().unwrap();
        assert_eq!(tm.replicas, Some(2));
        assert_eq!(tm.slots, Some(4));
        assert_eq!(tm.node_label.as_deref(), Some("role=flink"));
        assert_eq!(
            flink.config_strings(),
            vec![
                ("pipeline.object-reuse".to_string(), "true".to_string()),
                (
                    "taskmanager.memory.network.fraction".to_string(),
                    "0.2".to_string()
                ),
            ]
        );
        env.validate("local").unwrap();
    }

    #[test]
    fn cgroup_metrics_is_off_unless_monitoring_enables_it() {
        assert!(!env_from_yaml("image: dimster").unwrap().cgroup_metrics());
        assert!(
            !env_from_yaml("monitoring:\n  nodeLabel: role=infra\n")
                .unwrap()
                .cgroup_metrics()
        );
        assert!(
            !env_from_yaml("monitoring:\n  cgroupMetrics: false\n")
                .unwrap()
                .cgroup_metrics()
        );
        assert!(
            env_from_yaml("monitoring:\n  cgroupMetrics: true\n")
                .unwrap()
                .cgroup_metrics()
        );
    }

    #[test]
    fn flink_with_no_slots_is_rejected() {
        let env = env_from_yaml("flink:\n  taskmanagers:\n    slots: 0\n").unwrap();
        let err = env.validate("local").unwrap_err().to_string();
        assert!(err.contains("flink.taskmanagers"), "{err}");
    }

    /// Absent key keeps today's behaviour (HTML only); an explicit empty
    /// list is a distinct "save nothing" setting, not the default.
    #[test]
    fn metrics_output_unset_vs_empty_vs_both() {
        let unset = env_from_yaml("image: dimster").unwrap();
        assert_eq!(unset.metrics_output, None);
        assert_eq!(
            resolve_metrics_output(None, Some(&unset)),
            vec![MetricsOutput::Html]
        );

        let empty = env_from_yaml("metricsOutput: []").unwrap();
        assert_eq!(empty.metrics_output, Some(vec![]));
        assert!(resolve_metrics_output(None, Some(&empty)).is_empty());

        let both = env_from_yaml("metricsOutput: [html, snapshot]").unwrap();
        assert_eq!(
            resolve_metrics_output(None, Some(&both)),
            vec![MetricsOutput::Html, MetricsOutput::Snapshot]
        );
    }

    #[test]
    fn metrics_output_rejects_unknown_value_in_config() {
        assert!(env_from_yaml("metricsOutput: [html, pdf]").is_err());
    }

    #[test]
    fn metrics_output_cli_overrides_env_including_none() {
        let both = env_from_yaml("metricsOutput: [html, snapshot]").unwrap();
        assert!(resolve_metrics_output(Some(vec![]), Some(&both)).is_empty());
        assert_eq!(
            resolve_metrics_output(Some(vec![MetricsOutput::Snapshot]), Some(&both)),
            vec![MetricsOutput::Snapshot]
        );
        // No env at all (e.g. unknown env in a pure-local command) still
        // falls back to the default.
        assert_eq!(
            resolve_metrics_output(None, None),
            vec![MetricsOutput::Html]
        );
    }

    #[test]
    fn metrics_output_resolution_dedupes_in_order() {
        let dup = vec![
            MetricsOutput::Snapshot,
            MetricsOutput::Html,
            MetricsOutput::Snapshot,
        ];
        assert_eq!(
            resolve_metrics_output(Some(dup), None),
            vec![MetricsOutput::Snapshot, MetricsOutput::Html]
        );
    }

    #[test]
    fn parse_metrics_output_arg_handles_lists_and_none() {
        assert!(parse_metrics_output_arg("none").unwrap().is_empty());
        assert_eq!(
            parse_metrics_output_arg("html,snapshot").unwrap(),
            vec![MetricsOutput::Html, MetricsOutput::Snapshot]
        );
        assert_eq!(
            parse_metrics_output_arg(" snapshot ").unwrap(),
            vec![MetricsOutput::Snapshot]
        );
        assert!(parse_metrics_output_arg("none,html").is_err());
        assert!(parse_metrics_output_arg("html,").is_err());
        assert!(parse_metrics_output_arg("").is_err());
        assert!(parse_metrics_output_arg("pdf").is_err());
    }

    #[test]
    fn default_environment_is_minimal() {
        let env = Environment::default();
        assert!(env.is_minimal());
    }

    #[test]
    fn environment_with_kafka_section_is_not_minimal() {
        let env = Environment {
            kafka: Some(KafkaEnvConfig::default()),
            ..Default::default()
        };
        assert!(!env.is_minimal());
    }

    #[test]
    fn environment_with_workers_section_is_not_minimal() {
        let env = Environment {
            workers: Some(WorkersEnvConfig::default()),
            ..Default::default()
        };
        assert!(!env.is_minimal());
    }

    #[test]
    fn environment_with_coordinator_section_is_not_minimal() {
        let env = Environment {
            coordinator: Some(CoordinatorEnvConfig::default()),
            ..Default::default()
        };
        assert!(!env.is_minimal());
    }

    /// Omitting `cpuManager` keeps old configs validation-free. This is
    /// important because CPU Manager is node/kubelet state that many local and
    /// managed clusters will not expose or configure by default.
    #[test]
    fn cpu_manager_omitted_means_no_policy_requirement() {
        let cfg: DimsterConfig = serde_yaml::from_str(
            r#"
environments:
  local:
    image: dimster
"#,
        )
        .unwrap();
        let env = cfg.get_env("local").unwrap();
        assert!(env.cpu_manager.is_none());
    }

    #[test]
    fn cpu_manager_policy_none_disables_validation_intent() {
        let cfg: DimsterConfig = serde_yaml::from_str(
            r#"
environments:
  local:
    cpuManager:
      policy: none
"#,
        )
        .unwrap();
        let env = cfg.get_env("local").unwrap();
        let cpu_manager = env.cpu_manager.as_ref().unwrap();
        assert_eq!(cpu_manager.policy, CpuManagerPolicy::None);
        assert!(!cpu_manager.full_pcpus_only);
    }

    #[test]
    fn cpu_manager_static_with_full_pcpus_deserializes() {
        let cfg: DimsterConfig = serde_yaml::from_str(
            r#"
environments:
  local:
    cpuManager:
      policy: static
      fullPcpusOnly: true
"#,
        )
        .unwrap();
        let env = cfg.get_env("local").unwrap();
        let cpu_manager = env.cpu_manager.as_ref().unwrap();
        assert_eq!(cpu_manager.policy, CpuManagerPolicy::Static);
        assert!(cpu_manager.full_pcpus_only);
    }

    #[test]
    fn cpu_manager_full_pcpus_requires_static_policy() {
        let cfg: DimsterConfig = serde_yaml::from_str(
            r#"
environments:
  local:
    cpuManager:
      policy: none
      fullPcpusOnly: true
"#,
        )
        .unwrap();
        let err = cfg.get_env("local").unwrap_err();
        assert!(
            err.to_string().contains("cpuManager.fullPcpusOnly"),
            "unexpected error: {err:#}"
        );
    }

    /// Default version must match the historical 4.2.0 image so that env
    /// configs written before the multi-version refactor keep deploying the
    /// same Kafka client version.
    #[test]
    fn kafka_flavor_unset_returns_default() {
        let env = Environment::default();
        let (flavor, version) = env.kafka_flavor().unwrap();
        assert_eq!(flavor, "4.2.0");
        assert_eq!(version, DEFAULT_KAFKA_VERSION);
        assert_eq!(DEFAULT_KAFKA_VERSION, "4.2.0");
    }

    /// 3.x.y of any patch version maps to the 3.x impl module. The version
    /// string is passed through unchanged so the Maven build can override
    /// kafka.version to that exact patch.
    #[test]
    fn kafka_flavor_3x_versions_all_map_to_3x_module() {
        for v in &["3.0.0", "3.5.1", "3.7.2", "3.9.0"] {
            let env = Environment {
                kafka_client_version: Some((*v).into()),
                ..Default::default()
            };
            let (flavor, version) = env.kafka_flavor().unwrap();
            assert_eq!(flavor, "3.x", "version {v}");
            assert_eq!(version, *v, "version {v}");
        }
    }

    #[test]
    fn kafka_flavor_41_versions_map_to_41_module() {
        for v in &["4.1.0", "4.1.1", "4.1.5"] {
            let env = Environment {
                kafka_client_version: Some((*v).into()),
                ..Default::default()
            };
            let (flavor, version) = env.kafka_flavor().unwrap();
            assert_eq!(flavor, "4.1", "version {v}");
            assert_eq!(version, *v, "version {v}");
        }
    }

    #[test]
    fn kafka_flavor_420_maps_to_420_module() {
        let env = Environment {
            kafka_client_version: Some("4.2.0".into()),
            ..Default::default()
        };
        let (flavor, version) = env.kafka_flavor().unwrap();
        assert_eq!(flavor, "4.2.0");
        assert_eq!(version, "4.2.0");
    }

    /// 4.0 routes to the 3.x flavor (classic-only). The 3.x impl module
    /// compiles cleanly against 4.0 and throws on share-group methods,
    /// which is the correct semantic for 4.0 anyway (its admin share-group
    /// APIs are incomplete). Lets users benchmark classic workloads on a
    /// 4.0 broker; share-group workloads fail fast like on 3.x.
    #[test]
    fn kafka_flavor_40_routes_to_3x() {
        for v in &["4.0.0", "4.0.1"] {
            let env = Environment {
                kafka_client_version: Some((*v).into()),
                ..Default::default()
            };
            let (flavor, version) = env.kafka_flavor().unwrap();
            assert_eq!(flavor, "3.x", "version {v}");
            assert_eq!(version, *v, "version {v}");
        }
    }

    /// 4.2.x and higher versions (4.3.x, 4.4.x, etc.) all use the 4.2.0 flavor
    /// (the highest available flavor).
    #[test]
    fn kafka_flavor_42x_and_higher_use_420_flavor() {
        for v in &["4.2.1", "4.3.0", "4.4.5", "4.10.0"] {
            let env = Environment {
                kafka_client_version: Some((*v).into()),
                ..Default::default()
            };
            let (flavor, version) = env.kafka_flavor().unwrap();
            assert_eq!(flavor, "4.2.0", "version {v}");
            assert_eq!(version, *v, "version {v}");
        }
    }

    /// Invalid version formats and versions below 3.0.0 error loudly at
    /// command time rather than as a confusing "ImagePullBackOff" later.
    #[test]
    fn kafka_flavor_invalid_versions_error() {
        for v in &["garbage", "3", "2.8.0"] {
            let env = Environment {
                kafka_client_version: Some((*v).into()),
                ..Default::default()
            };
            let err = env.kafka_flavor().unwrap_err();
            let msg = format!("{err}");
            assert!(
                msg.contains("Invalid") || msg.contains("minimum supported"),
                "version {v}: msg {msg}"
            );
        }
    }

    #[test]
    fn kafka_image_needs_a_version() {
        let parse = |yaml: &str| serde_yaml::from_str::<Environment>(yaml).unwrap();
        assert!(parse("kafka: {image: kafka-custom}").validate("e").is_err());
        assert!(parse("kafka: {localImage: true}").validate("e").is_err());
        let local =
            parse("kafka: {image: kafka-custom, version: 4.2.0-custom, localImage: true}");
        local.validate("e").unwrap();
        assert!(local.kafka.unwrap().local_image);
        assert!(!parse("kafka: {version: 4.2.0}").kafka.unwrap().local_image);
    }

    /// An explicit flavor chooses the module whatever the version is called.
    #[test]
    fn kafka_client_flavor_overrides_the_version_mapping() {
        let env = |flavor: Option<&str>, version: Option<&str>| Environment {
            kafka_client_flavor: flavor.map(Into::into),
            kafka_client_version: version.map(Into::into),
            ..Default::default()
        };
        assert_eq!(
            env(Some("4.2.0"), Some("4.3.0-SNAPSHOT"))
                .kafka_flavor()
                .unwrap(),
            ("4.2.0", "4.3.0-SNAPSHOT")
        );
        // a release version can be built against an explicit flavor too
        assert_eq!(
            env(Some("4.1"), Some("4.2.0")).kafka_flavor().unwrap(),
            ("4.1", "4.2.0")
        );
        assert_eq!(
            env(Some("4.2.0"), None).kafka_flavor().unwrap(),
            ("4.2.0", "4.2.0")
        );
        assert!(env(Some("5.0"), Some("5.0.0")).kafka_flavor().is_err());
        // without a flavor, a non-release version fails
        assert!(env(None, Some("4.3.0-SNAPSHOT")).kafka_flavor().is_err());
        assert!(parse_kafka_client_version("4.5.0-SNAPSHOT").is_err());
    }

    /// Future Kafka versions (beyond our highest flavor) automatically use
    /// the highest available flavor.
    #[test]
    fn kafka_flavor_future_versions_use_highest_flavor() {
        for v in &["4.3.0", "5.0.0", "6.1.2", "10.0.0"] {
            let env = Environment {
                kafka_client_version: Some((*v).into()),
                ..Default::default()
            };
            let (flavor, version) = env.kafka_flavor().unwrap();
            assert_eq!(flavor, "4.2.0", "version {v} should use highest flavor");
            assert_eq!(version, *v, "version {v}");
        }
    }

    #[test]
    fn environment_with_only_metadata_fields_is_still_minimal() {
        let env = Environment {
            namespace: Some("ns".into()),
            system: Some("Apache Kafka 4.2".into()),
            hardware: Some("minikube".into()),
            monitoring: Some(MonitoringEnvConfig::default()),
            ..Default::default()
        };
        assert!(env.is_minimal());
    }

    #[test]
    fn env_overrides_apply_to_selected_environment_only() {
        let tmp = tempfile::tempdir().unwrap();
        let cfg_path = tmp.path().join("dimster-config.yaml");
        std::fs::write(
            &cfg_path,
            r#"
environments:
  local:
    namespace: dimster
    kafka:
      replicas: 1
      tls:
        enabled: false
  other:
    kafka:
      replicas: 2
"#,
        )
        .unwrap();

        let cfg = DimsterConfig::load_with_env_overrides(
            &cfg_path,
            "local",
            &["kafka.replicas=5".into(), "kafka.tls.enabled=true".into()],
        )
        .unwrap();

        let local = cfg.environments.get("local").unwrap();
        assert_eq!(local.kafka.as_ref().unwrap().replicas, Some(5));
        assert!(local.tls_config().is_some());
        let other = cfg.environments.get("other").unwrap();
        assert_eq!(other.kafka.as_ref().unwrap().replicas, Some(2));
    }

    #[test]
    fn env_overrides_keep_normal_yaml_string_coercions() {
        let tmp = tempfile::tempdir().unwrap();
        let cfg_path = tmp.path().join("dimster-config.yaml");
        std::fs::write(
            &cfg_path,
            r#"
environments:
  local:
    kafka:
      replicas: 3
      requests:
        cpu: 4
        memory: "16Gi"
      tls:
        enabled: true
        interBroker: true
"#,
        )
        .unwrap();

        let cfg = DimsterConfig::load_with_env_overrides(
            &cfg_path,
            "local",
            &[
                "kafka.tls.enabled=false".into(),
                "kafka.tls.interBroker=false".into(),
            ],
        )
        .unwrap();

        let kafka = cfg
            .environments
            .get("local")
            .unwrap()
            .kafka
            .as_ref()
            .unwrap();
        assert_eq!(kafka.requests.as_ref().unwrap().cpu.as_deref(), Some("4"));
        assert_eq!(kafka.tls.as_ref().unwrap().enabled, false);
        assert_eq!(kafka.tls.as_ref().unwrap().inter_broker, false);
    }

    #[test]
    fn env_override_errors_on_missing_assignment_separator() {
        let err = parse_override_assignment("kafka.replicas").unwrap_err();
        assert!(err.to_string().contains("expected key=value"));
    }

    // ─── Envs sharing a Kafka cluster (deploy: external-env, topicTag) ───

    /// `local` deploys Kafka, `cc` is an external cluster, and `localB` / `ccB`
    /// share them; every env is on the same cluster unless a test says not.
    fn shared_kafka_config(extra: &str) -> DimsterConfig {
        serde_yaml::from_str(&format!(
            r#"
kubernetes:
  namespace: dimster
  context: minikube
environments:
  local:
    kafka:
      replicas: 3
  cc:
    deploy: external
    namespace: dimster-cc
    connection:
      bootstrap.servers: "pkc-1:9092"
      security.protocol: SASL_SSL
  localB:
    deploy: external-env
    namespace: dimster-b
    externalEnv:
      environment: local
  ccB:
    deploy: external-env
    namespace: dimster-ccb
    externalEnv:
      environment: cc
{extra}"#
        ))
        .unwrap()
    }

    fn env_error(cfg: &DimsterConfig, env: &str) -> String {
        format!("{:#}", cfg.get_env(env).unwrap_err())
    }

    #[test]
    fn external_env_deploys_like_external() {
        let cfg = shared_kafka_config("");
        let env = cfg.get_env("localB").unwrap();
        assert_eq!(env.deploy, DeployMode::ExternalEnv);
        assert!(env.is_external());
        assert!(cfg.get_env("cc").unwrap().is_external());
        assert!(!cfg.get_env("local").unwrap().is_external());
    }

    #[test]
    fn kafka_source_follows_external_env_to_the_host() {
        let cfg = shared_kafka_config("");
        let in_cluster = KafkaSource::InCluster {
            env: "local".into(),
            namespace: "dimster".into(),
        };
        // A full env's own brokers, and the same brokers for an env using them.
        assert_eq!(cfg.kafka_source("local").unwrap(), in_cluster);
        assert_eq!(cfg.kafka_source("localB").unwrap(), in_cluster);
        // An external env's connection, reused by an env using that cluster.
        let cc = cfg.environments["cc"].connection.clone().unwrap();
        assert_eq!(
            cfg.kafka_source("cc").unwrap(),
            KafkaSource::Connection(cc.clone())
        );
        assert_eq!(
            cfg.kafka_source("ccB").unwrap(),
            KafkaSource::Connection(cc)
        );
    }

    #[test]
    fn kafka_users_lists_the_envs_sharing_a_cluster() {
        let cfg = shared_kafka_config(
            r#"
  localC:
    deploy: external-env
    namespace: dimster-c
    externalEnv:
      environment: local
"#,
        );
        assert_eq!(cfg.kafka_users("local"), vec!["localB", "localC"]);
        assert_eq!(cfg.kafka_users("cc"), vec!["ccB"]);
        assert!(cfg.kafka_users("localB").is_empty());
    }

    #[test]
    fn external_env_needs_a_host_that_owns_a_cluster() {
        let cfg = shared_kafka_config(
            r#"
  noBlock:
    deploy: external-env
    namespace: dimster-x
  unknownHost:
    deploy: external-env
    namespace: dimster-x
    externalEnv:
      environment: nope
  chained:
    deploy: external-env
    namespace: dimster-x
    externalEnv:
      environment: localB
  itself:
    deploy: external-env
    namespace: dimster-x
    externalEnv:
      environment: itself
"#,
        );
        assert!(env_error(&cfg, "noBlock").contains("no externalEnv section"));
        let err = env_error(&cfg, "unknownHost");
        assert!(
            err.contains("environment 'nope'") && err.contains("not defined"),
            "{}",
            err
        );
        assert!(env_error(&cfg, "chained").contains("itself has deploy: external-env"));
        assert!(env_error(&cfg, "itself").contains("names itself"));
    }

    #[test]
    fn external_env_takes_its_kafka_only_from_the_host() {
        let cfg = shared_kafka_config(
            r#"
  withConnection:
    deploy: external-env
    namespace: dimster-x
    externalEnv:
      environment: local
    connection:
      bootstrap.servers: "x:9092"
  withKafka:
    deploy: external-env
    namespace: dimster-x
    externalEnv:
      environment: local
    kafka:
      replicas: 1
  strayBlock:
    deploy: external
    connection:
      bootstrap.servers: "x:9092"
    externalEnv:
      environment: local
"#,
        );
        assert!(env_error(&cfg, "withConnection").contains("Remove its connection and kafka"));
        assert!(env_error(&cfg, "withKafka").contains("Remove its connection and kafka"));
        assert!(env_error(&cfg, "strayBlock").contains("deploy is not external-env"));
    }

    #[test]
    fn external_env_block_rejects_unknown_fields() {
        // The env's own namespace is top-level; inside the block it's a mistake.
        let parsed: std::result::Result<DimsterConfig, _> = serde_yaml::from_str(
            r#"
environments:
  b:
    deploy: external-env
    externalEnv:
      environment: local
      namespace: dimster-b
"#,
        );
        assert!(parsed.is_err());
    }

    #[test]
    fn external_env_needs_its_own_namespace_beside_the_host() {
        // No namespace: falls back to the global one, which local also uses.
        let cfg = shared_kafka_config(
            r#"
  sameNs:
    deploy: external-env
    externalEnv:
      environment: local
"#,
        );
        let err = env_error(&cfg, "sameNs");
        assert!(err.contains("namespace 'dimster'"), "{}", err);
        assert!(err.contains("namespace: dimster-samens"), "{}", err);
    }

    #[test]
    fn in_cluster_host_must_be_on_the_same_kubernetes_cluster() {
        let cfg = shared_kafka_config(
            r#"
  elsewhere:
    deploy: external-env
    context: other-cluster
    externalEnv:
      environment: local
  elsewhereCc:
    deploy: external-env
    context: other-cluster
    externalEnv:
      environment: cc
"#,
        );
        let err = env_error(&cfg, "elsewhere");
        assert!(err.contains("'other-cluster' vs 'minikube'"), "{}", err);
        // An external host is reachable from anywhere, and a different
        // cluster can't clash on namespaces.
        assert!(cfg.get_env("elsewhereCc").is_ok());
    }

    #[test]
    fn topic_tag_defaults_to_the_env_name_and_can_be_set() {
        let cfg = shared_kafka_config(
            r#"
  tagged:
    namespace: dimster-t
    topicTag: wl1
"#,
        );
        assert_eq!(cfg.topic_tag("localB"), "localB");
        assert_eq!(cfg.topic_tag("tagged"), "wl1");
        assert!(cfg.get_env("tagged").is_ok());
    }

    #[test]
    fn topic_tag_must_not_contain_a_dash() {
        // A '-' would let tag "a" own tag "a-b"'s topics (dimster-a-...).
        let cfg = shared_kafka_config(
            r#"
  local-two:
    namespace: dimster-two
  badTag:
    namespace: dimster-bad
    topicTag: "a-b"
  renamed-env:
    namespace: dimster-r
    topicTag: renamed
"#,
        );
        let err = env_error(&cfg, "local-two");
        assert!(err.contains("topic tag 'local-two'"), "{}", err);
        assert!(err.contains("set topicTag"), "{}", err);
        assert!(env_error(&cfg, "badTag").contains("topic tag 'a-b'"));
        // An explicit tag rescues an env name that can't be one.
        assert!(cfg.get_env("renamed-env").is_ok());
    }

    #[test]
    fn coordinator_node_label_parses_when_present_and_defaults_none() {
        let with_label = env_from_yaml("coordinator:\n  nodeLabel: role=worker\n").unwrap();
        assert_eq!(
            with_label
                .coordinator
                .as_ref()
                .and_then(|c| c.node_label.as_deref()),
            Some("role=worker")
        );

        let without_label = env_from_yaml("coordinator:\n  heap: -Xms512M -Xmx512M\n").unwrap();
        assert!(
            without_label
                .coordinator
                .as_ref()
                .and_then(|c| c.node_label.as_deref())
                .is_none()
        );
    }

    #[test]
    fn worker_assignment_accepts_valid_configs() {
        for yaml in [
            "workers:\n  assignment:\n    mode: mixed\n",
            "workers:\n  assignment:\n    mode: separated\n",
            "workers:\n  assignment:\n    mode: separated\n    ratio: '1:2'\n",
            "workers:\n  assignment:\n    mode: separated\n    producers: 1\n    consumers: 1\n",
            "workers:\n  assignment:\n    mode: ensemble\n    producers: 2\n    consumers: 3\n",
            "workers:\n  assignment:\n    mode: swarm\n",
        ] {
            let env = env_from_yaml(yaml).unwrap();
            env.validate("test")
                .unwrap_or_else(|e| panic!("expected valid for:\n{yaml}\ngot: {e:#}"));
        }
    }

    #[test]
    fn worker_assignment_rejects_invalid_configs() {
        let cases = [
            (
                "workers:\n  assignment:\n    mode: separate\n",
                "invalid workers.assignment.mode",
            ),
            (
                "workers:\n  assignment:\n    producers: 1\n    consumers: 1\n",
                "Set mode: separated",
            ),
            (
                "workers:\n  assignment:\n    mode: mixed\n    ratio: '1:1'\n",
                "Set mode: separated",
            ),
            (
                "workers:\n  assignment:\n    mode: separated\n    ratio: '1:1'\n    producers: 1\n    consumers: 1\n",
                "not both",
            ),
            (
                "workers:\n  assignment:\n    mode: separated\n    producers: 1\n",
                "together",
            ),
            (
                "workers:\n  assignment:\n    mode: separated\n    producers: 0\n    consumers: 1\n",
                "must be >= 1",
            ),
            (
                "workers:\n  assignment:\n    mode: separated\n    ratio: '0:1'\n",
                "invalid workers.assignment.ratio",
            ),
            (
                "workers:\n  assignment:\n    mode: separated\n    ratio: '1:2:3'\n",
                "invalid workers.assignment.ratio",
            ),
            (
                "workers:\n  assignment:\n    mode: separated\n    ratio: 'abc'\n",
                "invalid workers.assignment.ratio",
            ),
        ];
        for (yaml, expected_substr) in cases {
            let env = env_from_yaml(yaml).unwrap();
            let err = env
                .validate("test")
                .expect_err(&format!("expected error for:\n{yaml}"));
            let msg = format!("{err:#}");
            assert!(
                msg.contains(expected_substr),
                "for:\n{yaml}\nexpected error containing '{expected_substr}', got: {msg}"
            );
        }
    }
}
