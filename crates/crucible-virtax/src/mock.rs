use std::collections::{BTreeMap, HashMap};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tempfile::TempDir;
use tokio::process::{Child, Command};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::{
    EgressPolicy, ExecOutput, ExecSpec, MachineHandle, MachineSpec, PointId, VirtaxBackend,
    VirtaxError,
};

struct MockMachine {
    id: String,
    #[allow(dead_code)]
    name: String,
    endpoint: String,
    port: u16,
    data_dir: PathBuf,
    spec: MachineSpec,
    egress_policy: EgressPolicy,
    child: Child,
}

struct MockPoint {
    #[allow(dead_code)]
    id: PointId,
    #[allow(dead_code)]
    label: String,
    data_dir: PathBuf,
    spec: MachineSpec,
}

struct InnerState {
    machines: HashMap<String, MockMachine>,
    points: HashMap<PointId, MockPoint>,
}

/// Local process + cloned-directory implementation of `VirtaxBackend` for macOS development and
/// deterministic unit/integration testing.
pub struct MockVirtaxBackend {
    root_dir: PathBuf,
    _temp_dir: Option<TempDir>,
    http: reqwest::Client,
    health_timeout: Duration,
    state: Mutex<InnerState>,
}

impl MockVirtaxBackend {
    pub fn new_temp() -> Result<Self, VirtaxError> {
        let temp = TempDir::new()?;
        let root_dir = temp.path().to_path_buf();
        Self::init(root_dir, Some(temp))
    }

    pub fn new_in_dir(root_dir: PathBuf) -> Result<Self, VirtaxError> {
        std::fs::create_dir_all(&root_dir)?;
        Self::init(root_dir, None)
    }

    fn init(root_dir: PathBuf, temp_dir: Option<TempDir>) -> Result<Self, VirtaxError> {
        std::fs::create_dir_all(root_dir.join("machines"))?;
        std::fs::create_dir_all(root_dir.join("points"))?;
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(2))
            .redirect(reqwest::redirect::Policy::none())
            .pool_max_idle_per_host(0)
            .build()
            .map_err(|e| VirtaxError::Backend(format!("failed to build http client: {e}")))?;

        Ok(Self {
            root_dir,
            _temp_dir: temp_dir,
            http,
            health_timeout: Duration::from_secs(10),
            state: Mutex::new(InnerState {
                machines: HashMap::new(),
                points: HashMap::new(),
            }),
        })
    }

    pub async fn egress_policy(&self, machine_id: &str) -> Option<EgressPolicy> {
        let state = self.state.lock().await;
        state.machines.get(machine_id).map(|m| m.egress_policy)
    }

    pub async fn machine_count(&self) -> usize {
        self.state.lock().await.machines.len()
    }

    fn allocate_port() -> Result<u16, VirtaxError> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        Ok(listener.local_addr()?.port())
    }

    fn spawn_process(
        spec: &MachineSpec,
        port: u16,
        data_dir: &Path,
        egress_policy: EgressPolicy,
    ) -> Result<Child, VirtaxError> {
        let db_path = data_dir.join("demo.db");
        let mut cmd = Command::new(&spec.binary);
        // Clear inherited host environment so host secrets (e.g. VIRTAX_API_KEY) never leak
        // into candidate processes, and strip dynamic-linker / shell-injection env vars.
        cmd.env_clear()
            .env("PATH", "/usr/local/bin:/usr/bin:/bin")
            .args(&spec.args)
            .current_dir(data_dir);

        for (k, v) in &spec.env {
            if is_safe_guest_env_key(k) {
                cmd.env(k, v);
            } else {
                tracing::warn!(env_key = %k, "blocked unsafe env key in mock VM spawn");
            }
        }

        // Insert Crucible-managed env vars LAST so callers cannot override them.
        cmd.env("DEMO_LISTEN", format!("127.0.0.1:{port}"))
            .env("DEMO_DB_PATH", &db_path)
            .env(
                "CRUCIBLE_EGRESS_FENCED",
                match egress_policy {
                    EgressPolicy::DenyAll | EgressPolicy::AllowLoopbackOnly => "1",
                    EgressPolicy::AllowAll => "0",
                },
            )
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);

        cmd.spawn().map_err(|e| {
            VirtaxError::Backend(format!(
                "failed to spawn mock VM binary {}: {e}",
                spec.binary.display()
            ))
        })
    }

    async fn wait_for_health(
        &self,
        machine_id: &str,
        endpoint: &str,
        health_path: &str,
    ) -> Result<(), VirtaxError> {
        let url = format!("{endpoint}{health_path}");
        let deadline = Instant::now() + self.health_timeout;
        while Instant::now() < deadline {
            if let Ok(resp) = self.http.get(&url).send().await
                && resp.status().is_success()
            {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        Err(VirtaxError::HealthTimeout {
            machine_id: machine_id.to_string(),
            url,
        })
    }
}

#[async_trait]
impl VirtaxBackend for MockVirtaxBackend {
    async fn create_machine(&self, spec: MachineSpec) -> Result<MachineHandle, VirtaxError> {
        let id = format!("vm-{}", &Uuid::new_v4().to_string()[..8]);
        let port = Self::allocate_port()?;
        let endpoint = format!("http://127.0.0.1:{port}");
        let data_dir = self.root_dir.join("machines").join(&id).join("data");
        std::fs::create_dir_all(&data_dir)?;

        let egress_policy = EgressPolicy::AllowAll;
        let child = Self::spawn_process(&spec, port, &data_dir, egress_policy)?;

        let health_path = spec.health_path.clone();
        let name = spec.name.clone();
        {
            let mut state = self.state.lock().await;
            state.machines.insert(
                id.clone(),
                MockMachine {
                    id: id.clone(),
                    name: name.clone(),
                    endpoint: endpoint.clone(),
                    port,
                    data_dir,
                    spec,
                    egress_policy,
                    child,
                },
            );
        }

        if let Err(err) = self.wait_for_health(&id, &endpoint, &health_path).await {
            let _ = self.destroy_vm(&id).await;
            return Err(err);
        }

        tracing::info!(vm_id = %id, %endpoint, %name, "created mock VM");
        Ok(MachineHandle {
            id,
            name,
            endpoint,
            egress_policy,
        })
    }

    async fn snapshot_point(&self, machine_id: &str, label: &str) -> Result<PointId, VirtaxError> {
        let point_id = PointId(format!("pt-{}", &Uuid::new_v4().to_string()[..8]));
        let point_data_dir = self.root_dir.join("points").join(&point_id.0).join("data");

        let mut state = self.state.lock().await;
        let machine = state
            .machines
            .get(machine_id)
            .ok_or_else(|| VirtaxError::NotFound(machine_id.to_string()))?;

        let src_dir = machine.data_dir.clone();
        let spec = machine.spec.clone();
        let pid = machine.child.id();

        // Pause the live process around the directory copy on Unix to guarantee an atomic
        // snapshot of the SQLite file without mid-write tearing.
        let copy_res = with_paused_pid(pid, || copy_dir_recursive(&src_dir, &point_data_dir));
        copy_res?;

        state.points.insert(
            point_id.clone(),
            MockPoint {
                id: point_id.clone(),
                label: label.to_string(),
                data_dir: point_data_dir,
                spec,
            },
        );

        tracing::info!(vm_id = %machine_id, point_id = %point_id.0, %label, "captured mock point");
        Ok(point_id)
    }

    async fn fork_from_point(
        &self,
        point: &PointId,
        name: &str,
        egress_fenced: bool,
    ) -> Result<MachineHandle, VirtaxError> {
        let (point_data_dir, mut spec) = {
            let state = self.state.lock().await;
            let p = state
                .points
                .get(point)
                .ok_or_else(|| VirtaxError::PointNotFound(point.0.clone()))?;
            (p.data_dir.clone(), p.spec.clone())
        };

        let id = format!("vm-{}", &Uuid::new_v4().to_string()[..8]);
        let port = Self::allocate_port()?;
        let endpoint = format!("http://127.0.0.1:{port}");
        let data_dir = self.root_dir.join("machines").join(&id).join("data");
        copy_dir_recursive(&point_data_dir, &data_dir)?;

        spec.name = name.to_string();
        let egress_policy = if egress_fenced {
            EgressPolicy::DenyAll
        } else {
            EgressPolicy::AllowAll
        };

        let child = Self::spawn_process(&spec, port, &data_dir, egress_policy)?;
        let health_path = spec.health_path.clone();

        {
            let mut state = self.state.lock().await;
            state.machines.insert(
                id.clone(),
                MockMachine {
                    id: id.clone(),
                    name: name.to_string(),
                    endpoint: endpoint.clone(),
                    port,
                    data_dir,
                    spec,
                    egress_policy,
                    child,
                },
            );
        }

        if let Err(err) = self.wait_for_health(&id, &endpoint, &health_path).await {
            let _ = self.destroy_vm(&id).await;
            return Err(err);
        }

        tracing::info!(
            vm_id = %id,
            point_id = %point.0,
            %endpoint,
            egress_fenced,
            "forked mock VM from point"
        );
        Ok(MachineHandle {
            id,
            name: name.to_string(),
            endpoint,
            egress_policy,
        })
    }

    async fn attach_egress_fence(
        &self,
        machine_id: &str,
        policy: EgressPolicy,
    ) -> Result<(), VirtaxError> {
        let mut state = self.state.lock().await;
        let machine = state
            .machines
            .get_mut(machine_id)
            .ok_or_else(|| VirtaxError::NotFound(machine_id.to_string()))?;
        machine.egress_policy = policy;
        tracing::info!(vm_id = %machine_id, ?policy, "updated mock egress fence");
        Ok(())
    }

    async fn exec_in_vm(
        &self,
        machine_id: &str,
        spec: &ExecSpec,
    ) -> Result<ExecOutput, VirtaxError> {
        match spec {
            ExecSpec::RestartService { binary, args, env } => {
                let (endpoint, health_path) = {
                    let mut state = self.state.lock().await;
                    let machine = state
                        .machines
                        .get_mut(machine_id)
                        .ok_or_else(|| VirtaxError::NotFound(machine_id.to_string()))?;

                    let _ = machine.child.kill().await;
                    let _ = machine.child.wait().await;

                    if let Some(bin) = binary {
                        machine.spec.binary = bin.clone();
                    }
                    if let Some(a) = args {
                        machine.spec.args = a.clone();
                    }
                    for (k, v) in env {
                        machine.spec.env.insert(k.clone(), v.clone());
                    }

                    machine.child = Self::spawn_process(
                        &machine.spec,
                        machine.port,
                        &machine.data_dir,
                        machine.egress_policy,
                    )?;
                    (machine.endpoint.clone(), machine.spec.health_path.clone())
                };

                self.wait_for_health(machine_id, &endpoint, &health_path)
                    .await?;
                tracing::info!(vm_id = %machine_id, %endpoint, "restarted patched mock VM service");
                Ok(ExecOutput {
                    exit_code: 0,
                    stdout: "restarted".to_string(),
                    stderr: String::new(),
                })
            }
            ExecSpec::Command { program, args, env } => {
                let data_dir = {
                    let state = self.state.lock().await;
                    let machine = state
                        .machines
                        .get(machine_id)
                        .ok_or_else(|| VirtaxError::NotFound(machine_id.to_string()))?;
                    machine.data_dir.clone()
                };

                let mut cmd = Command::new(program);
                cmd.args(args).current_dir(&data_dir).envs(env);
                let output = cmd.output().await?;
                Ok(ExecOutput {
                    exit_code: output.status.code().unwrap_or(-1),
                    stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
                    stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
                })
            }
        }
    }

    async fn destroy_vm(&self, machine_id: &str) -> Result<(), VirtaxError> {
        let machine = {
            let mut state = self.state.lock().await;
            state
                .machines
                .remove(machine_id)
                .ok_or_else(|| VirtaxError::NotFound(machine_id.to_string()))?
        };

        let mut child = machine.child;
        let _ = child.kill().await;
        let _ = child.wait().await;
        if let Some(parent) = machine.data_dir.parent() {
            let _ = std::fs::remove_dir_all(parent);
        }
        tracing::info!(vm_id = %machine.id, "destroyed mock VM");
        Ok(())
    }
}

fn copy_dir_recursive(src: &Path, dst: &Path) -> Result<(), VirtaxError> {
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let file_type = entry.file_type()?;
        let src_path = entry.path();
        let dst_path = dst.join(entry.file_name());
        if file_type.is_dir() {
            copy_dir_recursive(&src_path, &dst_path)?;
        } else if file_type.is_file() {
            std::fs::copy(&src_path, &dst_path)?;
        }
    }
    Ok(())
}

fn with_paused_pid<F, T>(pid: Option<u32>, f: F) -> Result<T, VirtaxError>
where
    F: FnOnce() -> Result<T, VirtaxError>,
{
    #[cfg(unix)]
    let paused = if let Some(p) = pid {
        std::process::Command::new("kill")
            .args(["-STOP", &p.to_string()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false)
    } else {
        false
    };

    #[cfg(not(unix))]
    let paused = {
        let _ = pid;
        false
    };

    let result = f();

    #[cfg(unix)]
    if paused && let Some(p) = pid {
        let _ = std::process::Command::new("kill")
            .args(["-CONT", &p.to_string()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }

    result
}

/// Convenience helper for building a `RestartService` patch with environment overrides.
pub fn env_patch(env: impl IntoIterator<Item = (String, String)>) -> ExecSpec {
    let map: BTreeMap<String, String> = env.into_iter().collect();
    ExecSpec::RestartService {
        binary: None,
        args: None,
        env: map,
    }
}

pub(crate) fn is_safe_guest_env_key(key: &str) -> bool {
    if key.is_empty()
        || key.contains('=')
        || key.contains('\0')
        || key.chars().any(char::is_whitespace)
    {
        return false;
    }
    let upper = key.to_ascii_uppercase();
    if upper.starts_with("LD_") || upper.starts_with("DYLD_") {
        return false;
    }
    !matches!(
        upper.as_str(),
        "PATH"
            | "ENV"
            | "BASH_ENV"
            | "IFS"
            | "SHELLOPTS"
            | "PS4"
            | "DEMO_LISTEN"
            | "DEMO_DB_PATH"
            | "CRUCIBLE_EGRESS_FENCED"
    )
}
