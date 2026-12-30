pub mod mock;
#[cfg(feature = "real-virtax")]
pub mod real;

use std::collections::BTreeMap;
use std::path::PathBuf;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub use mock::MockVirtaxBackend;
#[cfg(feature = "real-virtax")]
pub use real::{EndpointMode, RealVirtaxBackend, RealVirtaxConfig};

#[derive(Debug, Error)]
pub enum VirtaxError {
    #[error("virtax backend error: {0}")]
    Backend(String),
    #[error("machine not found: {0}")]
    NotFound(String),
    #[error("point not found: {0}")]
    PointNotFound(String),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("health check timed out for {machine_id} at {url}")]
    HealthTimeout { machine_id: String, url: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PointId(pub String);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EgressPolicy {
    /// Block all outbound network access from the microVM (used in Shadow mode).
    DenyAll,
    /// Allow loopback-only access inside the host/VM boundary.
    AllowLoopbackOnly,
    /// Lift egress restrictions (used when transitioning to Canary / Promoted).
    AllowAll,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MachineSpec {
    pub name: String,
    pub binary: PathBuf,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    pub health_path: String,
}

impl MachineSpec {
    pub fn new(name: impl Into<String>, binary: impl Into<PathBuf>) -> Self {
        Self {
            name: name.into(),
            binary: binary.into(),
            args: Vec::new(),
            env: BTreeMap::new(),
            health_path: "/health".to_string(),
        }
    }

    pub fn with_env(mut self, key: impl Into<String>, val: impl Into<String>) -> Self {
        self.env.insert(key.into(), val.into());
        self
    }

    pub fn with_health_path(mut self, path: impl Into<String>) -> Self {
        self.health_path = path.into();
        self
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ExecSpec {
    /// Replace/update the service binary or environment inside the VM and restart it against the
    /// same persistent disk state.
    RestartService {
        binary: Option<PathBuf>,
        args: Option<Vec<String>>,
        env: BTreeMap<String, String>,
    },
    /// Execute a one-shot command inside the VM's working directory.
    Command {
        program: String,
        args: Vec<String>,
        env: BTreeMap<String, String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecOutput {
    pub exit_code: i32,
    pub stdout: String,
    pub stderr: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MachineHandle {
    pub id: String,
    pub name: String,
    pub endpoint: String,
    pub egress_policy: EgressPolicy,
}

#[async_trait]
pub trait VirtaxBackend: Send + Sync {
    async fn create_machine(&self, spec: MachineSpec) -> Result<MachineHandle, VirtaxError>;
    async fn snapshot_point(&self, machine_id: &str, label: &str) -> Result<PointId, VirtaxError>;
    async fn fork_from_point(
        &self,
        point: &PointId,
        name: &str,
        egress_fenced: bool,
    ) -> Result<MachineHandle, VirtaxError>;
    async fn attach_egress_fence(
        &self,
        machine_id: &str,
        policy: EgressPolicy,
    ) -> Result<(), VirtaxError>;
    async fn exec_in_vm(
        &self,
        machine_id: &str,
        spec: &ExecSpec,
    ) -> Result<ExecOutput, VirtaxError>;
    async fn destroy_vm(&self, machine_id: &str) -> Result<(), VirtaxError>;
}
