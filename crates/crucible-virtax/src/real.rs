use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::Path;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use uuid::Uuid;
use virtax::{
    Arrival, Bytes, Client, DiskId, DiskState, Egress, Ended, Exec, Machine, MachineId, Net,
    NetworkId, PointId as VirtaxPointId, PointState, PortId, PortProtocol, RangeUse, RemoveDisks,
    Size, Target, TunnelTo, Typed, WhenItEnds, Written,
};

use crate::{
    EgressPolicy, ExecOutput, ExecSpec, MachineHandle, MachineSpec, PointId, VirtaxBackend,
    VirtaxError,
};

const NET_NAME: &str = "main";
const UPLOAD_CHUNK_BYTES: usize = 256 * 1024;
const MAX_UPLOAD_BINARY_BYTES: u64 = 256 * 1024 * 1024;
const MAX_RETAINED_POINTS: usize = 8;
const SERVICE_LAUNCH_SCRIPT: &str = r#"
set -eu
mkdir -p /run/crucible /var/log /data
is_alive() {
  pid="$1"
  kill -0 "$pid" 2>/dev/null || return 1
  if [ -r "/proc/$pid/status" ] && grep -q '^State:[[:space:]]*Z' "/proc/$pid/status" 2>/dev/null; then
    return 1
  fi
  return 0
}
if [ -f /run/crucible/service.pid ]; then
  old_pid=$(cat /run/crucible/service.pid 2>/dev/null || true)
  if [ -n "$old_pid" ] && is_alive "$old_pid"; then
    kill -TERM "$old_pid" 2>/dev/null || true
    i=0
    while [ "$i" -lt 25 ]; do
      is_alive "$old_pid" || break
      sleep 0.05
      i=$((i + 1))
    done
    if is_alive "$old_pid"; then
      kill -KILL "$old_pid" 2>/dev/null || true
      sleep 0.05
    fi
  fi
fi
bin="$1"
shift
(setsid "$bin" "$@" >/var/log/crucible-service.log 2>&1 </dev/null &
echo $! > /run/crucible/service.pid)
"#;

/// How `crucible-proxy` connects to the HTTP server running inside each Virtax microVM.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EndpointMode {
    /// Try the microVM's Virtax eBPF network IP directly first (fastest on a worker host), and
    /// fall back to a local TCP forwarder over Virtax's native `machine.tunnel()` channel (works
    /// from any client host, including remote macOS laptops and multi-node clusters).
    #[default]
    Auto,
    /// Connect directly to the microVM's Virtax network address (`http://<net_ip>:<service_port>`).
    DirectNet,
    /// Allocate a Virtax PublicPort in the cluster's `RangeUse::Ports` range.
    PublicPort,
    /// Bind a local loopback port backed by Virtax's `machine.tunnel()` gRPC channel.
    Tunnel,
}

#[derive(Debug, Clone)]
pub struct RealVirtaxConfig {
    /// Base OCI image used to construct boot disks (should match host glibc for uploaded binaries).
    pub base_image: String,
    /// vCPUs allocated per microVM.
    pub cpus: u32,
    /// Memory in MiB allocated per microVM.
    pub memory_mib: u64,
    /// HTTP port the managed service listens on inside the microVM.
    pub service_port: u16,
    /// Destination path inside the microVM for uploaded service binaries.
    pub guest_binary_path: String,
    /// Default persistent SQLite database path inside the microVM.
    pub guest_db_path: String,
    /// Optional Virtax range name for `EndpointMode::PublicPort`; auto-discovered when `None`.
    pub port_range: Option<String>,
    /// How HTTP endpoints are exposed to `crucible-proxy`.
    pub endpoint_mode: EndpointMode,
    /// Reuse an existing labeled base boot disk in the cluster instead of pulling anew.
    pub reuse_base_disk: bool,
    /// Timeout when waiting for a microVM service health check to succeed.
    pub health_timeout: Duration,
    /// Prefix applied to Virtax resource names created by this backend.
    pub name_prefix: String,
}

impl Default for RealVirtaxConfig {
    fn default() -> Self {
        Self {
            base_image: std::env::var("CRUCIBLE_VIRTAX_BASE_IMAGE")
                .unwrap_or_else(|_| "docker.io/library/ubuntu:24.04".to_string()),
            cpus: 1,
            memory_mib: 1024,
            service_port: 9001,
            guest_binary_path: "/opt/crucible/service".to_string(),
            guest_db_path: "/data/demo.db".to_string(),
            port_range: None,
            endpoint_mode: EndpointMode::Auto,
            reuse_base_disk: true,
            health_timeout: Duration::from_secs(30),
            name_prefix: "crucible".to_string(),
        }
    }
}

struct ManagedMachine {
    id: MachineId,
    #[allow(dead_code)]
    name: String,
    endpoint: String,
    net_ip: Option<String>,
    network_id: NetworkId,
    owned_network: Option<NetworkId>,
    public_port_id: Option<PortId>,
    tunnel_shutdown: Option<oneshot::Sender<()>>,
    spec: MachineSpec,
    egress_policy: EgressPolicy,
}

struct ManagedPoint {
    id: VirtaxPointId,
    #[allow(dead_code)]
    label: String,
    spec: MachineSpec,
}

struct RealState {
    session_id: String,
    base_disk: Option<DiskId>,
    owns_base_disk: bool,
    machines: HashMap<String, ManagedMachine>,
    points: HashMap<PointId, ManagedPoint>,
    point_order: VecDeque<PointId>,
}

/// Real Virtax control-plane backend using the official `virtax` Rust SDK:
/// - **Machines**: OCI microVMs running the managed service + persistent SQLite state.
/// - **Points**: CoW memory + disk snapshots (`capture` + `point.boot_disk` + `create_from_point`).
/// - **eBPF Networks**: Separate prod vs shadow Virtax networks with live eBPF egress enforcement
///   (`Egress::Nothing` in Shadow mode, `Egress::Everything` on Canary/Promotion).
pub struct RealVirtaxBackend {
    client: Client,
    config: RealVirtaxConfig,
    http: reqwest::Client,
    init_lock: Mutex<()>,
    state: Mutex<RealState>,
}

impl RealVirtaxBackend {
    /// Connects to Virtax using `VIRTAX_API` and `VIRTAX_API_KEY` from the environment.
    pub async fn from_env(config: RealVirtaxConfig) -> Result<Self, VirtaxError> {
        let client = Client::from_env()
            .await
            .map_err(|e| VirtaxError::Backend(format!("failed to connect to Virtax API: {e}")))?;
        Self::new(client, config)
    }

    pub fn new(client: Client, config: RealVirtaxConfig) -> Result<Self, VirtaxError> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(2))
            .redirect(reqwest::redirect::Policy::none())
            .pool_max_idle_per_host(0)
            .build()
            .map_err(|e| VirtaxError::Backend(format!("failed to build http client: {e}")))?;

        let session_id = Uuid::new_v4().to_string()[..8].to_string();
        Ok(Self {
            client,
            config,
            http,
            init_lock: Mutex::new(()),
            state: Mutex::new(RealState {
                session_id,
                base_disk: None,
                owns_base_disk: false,
                machines: HashMap::new(),
                points: HashMap::new(),
                point_order: VecDeque::new(),
            }),
        })
    }

    pub fn client(&self) -> &Client {
        &self.client
    }

    pub fn config(&self) -> &RealVirtaxConfig {
        &self.config
    }

    pub async fn egress_policy(&self, machine_id: &str) -> Option<EgressPolicy> {
        let state = self.state.lock().await;
        state.machines.get(machine_id).map(|m| m.egress_policy)
    }

    pub async fn machine_count(&self) -> usize {
        self.state.lock().await.machines.len()
    }

    pub async fn machine_net_ip(&self, machine_id: &str) -> Option<String> {
        let state = self.state.lock().await;
        state
            .machines
            .get(machine_id)
            .and_then(|m| m.net_ip.clone())
    }

    pub async fn machine_network_id(&self, machine_id: &str) -> Option<String> {
        let state = self.state.lock().await;
        state
            .machines
            .get(machine_id)
            .map(|m| m.network_id.to_string())
    }

    /// Queries the live Virtax control API for the actual eBPF egress configuration on the
    /// machine's `main` network interface.
    pub async fn query_live_egress(&self, machine_id: &str) -> Result<Egress, VirtaxError> {
        let machine = self
            .client
            .machine(machine_id)
            .get()
            .await
            .map_err(|e| VirtaxError::Backend(format!("failed to query machine {machine_id}: {e}")))?;
        machine
            .shape
            .nets()
            .find(|n| n.name == NET_NAME)
            .map(|n| n.egress.clone())
            .ok_or_else(|| {
                VirtaxError::Backend(format!("machine {machine_id} has no '{NET_NAME}' net"))
            })
    }

    /// Queries the live Virtax control API and maps the machine's active eBPF egress state to
    /// `EgressPolicy`.
    pub async fn live_egress_policy(&self, machine_id: &str) -> Result<EgressPolicy, VirtaxError> {
        match self.query_live_egress(machine_id).await? {
            Egress::Nothing => Ok(EgressPolicy::DenyAll),
            Egress::Everything => Ok(EgressPolicy::AllowAll),
            Egress::Rules(_) => Ok(EgressPolicy::AllowLoopbackOnly),
        }
    }

    /// Destroys all remaining machines, points, ports, networks, and owned base disks created by
    /// this backend instance — including a label-based sweep (`crucible.session`) to reap any
    /// resources orphaned by cancelled/interrupted async futures.
    pub async fn cleanup(&self) -> Result<(), VirtaxError> {
        let machine_ids: Vec<String> = {
            let state = self.state.lock().await;
            state.machines.keys().cloned().collect()
        };
        for id in machine_ids {
            if let Err(err) = self.destroy_vm(&id).await {
                tracing::warn!(vm_id = %id, %err, "failed to destroy VM during cleanup");
            }
        }

        let (session_id, points, base_disk_to_remove) = {
            let mut state = self.state.lock().await;
            state.point_order.clear();
            let sid = state.session_id.clone();
            let pts: Vec<VirtaxPointId> = state.points.drain().map(|(_, p)| p.id).collect();
            let base = if state.owns_base_disk {
                state.owns_base_disk = false;
                state.base_disk.take()
            } else {
                state.base_disk = None;
                None
            };
            (sid, pts, base)
        };

        // Sweep any untracked machines belonging to this session (e.g., created in a future that
        // was dropped on SIGINT/SIGTERM before inserting into `state.machines`).
        if let Ok(session_machines) = self
            .client
            .machines()
            .list()
            .label("crucible.session", &session_id)
            .await
        {
            for m in session_machines {
                let _ = self.client.machine(&m.id).stop().force().wait().await;
                if let Err(err) = self
                    .client
                    .machine(&m.id)
                    .remove()
                    .disks(RemoveDisks::All)
                    .await
                {
                    tracing::warn!(vm_id = %m.id, %err, "session sweep failed to remove machine");
                }
            }
        }

        if let Ok(session_ports) = self
            .client
            .ports()
            .list()
            .label("crucible.session", &session_id)
            .await
        {
            for p in session_ports {
                let _ = self.client.port(&p.id).release().await;
            }
        }

        for pt in points {
            let _ = self.client.point(&pt).remove().await;
        }
        if let Ok(session_points) = self
            .client
            .points()
            .list()
            .label("crucible.session", &session_id)
            .await
        {
            for pt in session_points {
                let _ = self.client.point(&pt.id).remove().await;
            }
        }

        if let Some(base_disk) = base_disk_to_remove {
            let _ = self.client.disk(&base_disk).remove().await;
        }
        // Reap any orphaned session disks (excluding shared reusable base disks).
        if let Ok(session_disks) = self
            .client
            .disks()
            .list()
            .label("crucible.session", &session_id)
            .unused()
            .await
        {
            for d in session_disks {
                if self.config.reuse_base_disk && d.labels.contains_key("crucible.base_image") {
                    continue;
                }
                let _ = self.client.disk(&d.id).remove().await;
            }
        }

        if let Ok(session_nets) = self
            .client
            .networks()
            .list()
            .label("crucible.session", &session_id)
            .await
        {
            for n in session_nets {
                if let Err(err) = self.client.network(&n.id).remove().await {
                    tracing::warn!(network_id = %n.id, %err, "session sweep failed to remove network");
                }
            }
        }

        Ok(())
    }

    /// Allocates a dedicated per-VM Virtax eBPF network labeled with this session ID so every
    /// incumbent and shadow candidate is strictly L3-isolated from all other VMs across arbitrary
    /// promotion cycles (even after a previously fenced shadow candidate is promoted to incumbent).
    async fn create_isolated_network(
        &self,
        role: &str,
        vm_name: &str,
    ) -> Result<(NetworkId, String), VirtaxError> {
        let session_id = self.state.lock().await.session_id.clone();
        let suffix = &Uuid::new_v4().to_string()[..6];
        let net = self
            .client
            .networks()
            .create()
            .name(format!(
                "{}-{role}-{vm_name}-{suffix}",
                self.config.name_prefix
            ))
            .label("crucible.session", &session_id)
            .label("crucible.role", role)
            .await
            .map_err(|e| {
                VirtaxError::Backend(format!("failed to create isolated {role} network: {e}"))
            })?;
        tracing::info!(network_id = %net.id, role, vm_name, "created isolated per-VM Virtax eBPF network");
        Ok((net.id, session_id))
    }

    async fn ensure_base_disk(&self) -> Result<DiskId, VirtaxError> {
        let _init_guard = self.init_lock.lock().await;
        let (cached, session_id) = {
            let state = self.state.lock().await;
            (state.base_disk.clone(), state.session_id.clone())
        };
        if let Some(id) = cached {
            return Ok(id);
        }

        if self.config.reuse_base_disk {
            let existing = self
                .client
                .disks()
                .list()
                .label("crucible.base_image", &self.config.base_image)
                .await
                .map_err(|e| VirtaxError::Backend(format!("failed to list base disks: {e}")))?;
            if let Some(found) = existing
                .into_iter()
                .find(|d| d.state == DiskState::Ready && !d.frozen)
            {
                tracing::info!(
                    disk_id = %found.id,
                    image = %self.config.base_image,
                    "reusing cached Virtax base boot disk"
                );
                let mut state = self.state.lock().await;
                state.base_disk = Some(found.id.clone());
                state.owns_base_disk = false;
                return Ok(found.id);
            }
        }

        tracing::info!(
            image = %self.config.base_image,
            "pulling OCI image to create Virtax base boot disk"
        );
        let disk = self
            .client
            .disks()
            .from_image(&self.config.base_image)
            .name(format!("{}-base", self.config.name_prefix))
            .label("crucible.base_image", &self.config.base_image)
            .label("crucible.session", &session_id)
            .wait()
            .await
            .map_err(|e| {
                VirtaxError::Backend(format!(
                    "failed to build base disk from image {}: {e}",
                    self.config.base_image
                ))
            })?;

        match disk.state {
            DiskState::Ready => {
                tracing::info!(disk_id = %disk.id, "Virtax base boot disk ready");
                let mut state = self.state.lock().await;
                state.base_disk = Some(disk.id.clone());
                state.owns_base_disk = !self.config.reuse_base_disk;
                Ok(disk.id)
            }
            DiskState::Failed { why } => Err(VirtaxError::Backend(format!(
                "base disk {} failed: {why}",
                disk.id
            ))),
            DiskState::Making { waiting } => Err(VirtaxError::Backend(format!(
                "base disk {} not ready (waiting: {waiting:?})",
                disk.id
            ))),
        }
    }

    async fn upload_binary(
        &self,
        machine_id: &MachineId,
        local_path: &Path,
        guest_path: &str,
    ) -> Result<(), VirtaxError> {
        let meta = tokio::fs::metadata(local_path).await?;
        if !meta.is_file() {
            return Err(VirtaxError::Backend(format!(
                "refusing to upload non-regular file {}",
                local_path.display()
            )));
        }
        if meta.len() > MAX_UPLOAD_BINARY_BYTES {
            return Err(VirtaxError::Backend(format!(
                "binary {} exceeds maximum upload size ({} > {} bytes)",
                local_path.display(),
                meta.len(),
                MAX_UPLOAD_BINARY_BYTES
            )));
        }
        let bytes = tokio::fs::read(local_path).await?;
        let total_len = bytes.len() as u64;
        let fs = self.client.machine(machine_id).fs();

        if let Some(parent) = Path::new(guest_path).parent() {
            let parent_str = parent.to_string_lossy();
            if !parent_str.is_empty() && parent_str != "/" {
                fs.mkdir(parent_str.as_bytes(), Some(0o755))
                    .await
                    .map_err(|e| {
                        VirtaxError::Backend(format!(
                            "failed to mkdir {parent_str} inside {machine_id}: {e}"
                        ))
                    })?;
            }
        }

        let tmp_path = format!("{guest_path}.new");
        let chunks: Vec<Vec<u8>> = bytes
            .chunks(UPLOAD_CHUNK_BYTES)
            .map(|c| c.to_vec())
            .collect();
        fs.write(
            tmp_path.as_bytes(),
            tokio_stream::iter(chunks),
            Some(0o755),
            Some(Bytes::new(total_len)),
        )
        .await
        .map_err(|e| {
            VirtaxError::Backend(format!(
                "failed to upload {} ({total_len} bytes) to {machine_id}:{tmp_path}: {e}",
                local_path.display()
            ))
        })?;

        fs.rename(tmp_path.as_bytes(), guest_path.as_bytes(), true)
            .await
            .map_err(|e| {
                VirtaxError::Backend(format!(
                    "failed to atomically replace {guest_path} in {machine_id}: {e}"
                ))
            })?;

        tracing::info!(
            vm_id = %machine_id,
            bytes = total_len,
            path = %guest_path,
            "uploaded service binary into Virtax microVM"
        );
        Ok(())
    }

    async fn run_exec(&self, machine_id: &MachineId, exec: Exec) -> Result<ExecOutput, VirtaxError> {
        let mut answers = self
            .client
            .machine(machine_id)
            .exec(exec, tokio_stream::empty::<Typed>())
            .await
            .map_err(|e| {
                VirtaxError::Backend(format!("exec failed to start in {machine_id}: {e}"))
            })?;

        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let mut exit_code = -1;

        while let Some(item) = answers.next().await {
            match item.map_err(|e| {
                VirtaxError::Backend(format!("exec stream error in {machine_id}: {e}"))
            })? {
                Written::Output(bytes) => stdout.extend_from_slice(&bytes),
                Written::Errors(bytes) => stderr.extend_from_slice(&bytes),
                Written::Exited(Ended::Code(code)) => exit_code = code,
                Written::Exited(Ended::Signal(sig)) => {
                    exit_code = -1;
                    stderr.extend_from_slice(format!("terminated by signal {sig}\n").as_bytes());
                }
                Written::Taken | Written::Joined { .. } | Written::Missed(_) => {}
                _ => {}
            }
        }

        Ok(ExecOutput {
            exit_code,
            stdout: String::from_utf8_lossy(&stdout).into_owned(),
            stderr: String::from_utf8_lossy(&stderr).into_owned(),
        })
    }

    async fn start_or_restart_service(
        &self,
        machine_id: &MachineId,
        spec: &MachineSpec,
        egress_policy: EgressPolicy,
    ) -> Result<(), VirtaxError> {
        let mut cmd = vec![
            "/bin/sh".to_string(),
            "-c".to_string(),
            SERVICE_LAUNCH_SCRIPT.to_string(),
            "crucible-launch".to_string(),
            self.config.guest_binary_path.clone(),
        ];
        cmd.extend(spec.args.iter().cloned());

        let mut env_map = BTreeMap::new();
        for (k, v) in &spec.env {
            if crate::mock::is_safe_guest_env_key(k) {
                env_map.insert(k.clone(), v.clone());
            } else {
                tracing::warn!(vm_id = %machine_id, env_key = %k, "blocked unsafe env key in Virtax exec");
            }
        }
        // Insert Crucible-managed env vars LAST so caller-supplied env cannot override them.
        env_map.insert(
            "DEMO_LISTEN".to_string(),
            format!("0.0.0.0:{}", self.config.service_port),
        );
        env_map.insert("DEMO_DB_PATH".to_string(), self.config.guest_db_path.clone());
        env_map.insert(
            "CRUCIBLE_EGRESS_FENCED".to_string(),
            match egress_policy {
                EgressPolicy::DenyAll | EgressPolicy::AllowLoopbackOnly => "1".to_string(),
                EgressPolicy::AllowAll => "0".to_string(),
            },
        );

        let mut exec = Exec::new(cmd).timeout(Duration::from_secs(15));
        for (k, v) in env_map {
            exec = exec.env(k, v);
        }

        let output = self.run_exec(machine_id, exec).await?;
        if output.exit_code != 0 {
            return Err(VirtaxError::Backend(format!(
                "failed to launch service in {machine_id} (exit {}): stdout={:?} stderr={:?}",
                output.exit_code, output.stdout, output.stderr
            )));
        }
        Ok(())
    }

    async fn establish_endpoint(
        &self,
        machine: &Machine,
        health_path: &str,
        session_id: &str,
    ) -> Result<(String, Option<String>, Option<PortId>, Option<oneshot::Sender<()>>), VirtaxError>
    {
        let net_ip = extract_net_ip(machine);

        match self.config.endpoint_mode {
            EndpointMode::DirectNet => {
                let ip = net_ip.clone().ok_or_else(|| {
                    VirtaxError::Backend(format!("machine {} has no IP on '{NET_NAME}'", machine.id))
                })?;
                let endpoint = format!("http://{ip}:{}", self.config.service_port);
                self.wait_for_health(
                    machine.id.as_ref(),
                    &endpoint,
                    health_path,
                    self.config.health_timeout,
                )
                .await?;
                Ok((endpoint, net_ip, None, None))
            }
            EndpointMode::PublicPort => {
                let range_name = self.resolve_port_range().await?;
                let port = self
                    .client
                    .ports()
                    .allocate(range_name.as_str(), PortProtocol::Tcp)
                    .to(Target::new(&machine.id, NET_NAME, self.config.service_port))
                    .name(format!("{}-{}", self.config.name_prefix, machine.name))
                    .label("crucible.session", session_id)
                    .await
                    .map_err(|e| {
                        VirtaxError::Backend(format!(
                            "failed to allocate public port for {}: {e}",
                            machine.id
                        ))
                    })?;
                let endpoint = format!("http://{}:{}", port.address, port.port);
                if let Err(err) = self
                    .wait_for_health(
                        machine.id.as_ref(),
                        &endpoint,
                        health_path,
                        self.config.health_timeout,
                    )
                    .await
                {
                    let _ = self.client.port(&port.id).release().await;
                    return Err(err);
                }
                Ok((endpoint, net_ip, Some(port.id), None))
            }
            EndpointMode::Tunnel => {
                let (endpoint, shutdown) = self
                    .spawn_tunnel_forwarder(machine.id.clone(), self.config.service_port)
                    .await?;
                if let Err(err) = self
                    .wait_for_health(
                        machine.id.as_ref(),
                        &endpoint,
                        health_path,
                        self.config.health_timeout,
                    )
                    .await
                {
                    let _ = shutdown.send(());
                    return Err(err);
                }
                Ok((endpoint, net_ip, None, Some(shutdown)))
            }
            EndpointMode::Auto => {
                if let Some(ip) = &net_ip {
                    let direct = format!("http://{ip}:{}", self.config.service_port);
                    let probe_timeout = Duration::from_secs(2).min(self.config.health_timeout);
                    if self
                        .wait_for_health(machine.id.as_ref(), &direct, health_path, probe_timeout)
                        .await
                        .is_ok()
                    {
                        tracing::info!(
                            vm_id = %machine.id,
                            endpoint = %direct,
                            "using direct Virtax eBPF network endpoint"
                        );
                        return Ok((direct, net_ip, None, None));
                    }
                    tracing::debug!(
                        vm_id = %machine.id,
                        direct = %direct,
                        "direct net endpoint not reachable from host; falling back to Virtax tunnel"
                    );
                }

                let (endpoint, shutdown) = self
                    .spawn_tunnel_forwarder(machine.id.clone(), self.config.service_port)
                    .await?;
                if let Err(err) = self
                    .wait_for_health(
                        machine.id.as_ref(),
                        &endpoint,
                        health_path,
                        self.config.health_timeout,
                    )
                    .await
                {
                    let _ = shutdown.send(());
                    return Err(err);
                }
                tracing::info!(
                    vm_id = %machine.id,
                    %endpoint,
                    "using Virtax native tunnel endpoint"
                );
                Ok((endpoint, net_ip, None, Some(shutdown)))
            }
        }
    }

    async fn resolve_port_range(&self) -> Result<String, VirtaxError> {
        if let Some(name) = &self.config.port_range {
            return Ok(name.clone());
        }
        let ranges = self
            .client
            .ranges()
            .list()
            .await
            .map_err(|e| VirtaxError::Backend(format!("failed to list Virtax ranges: {e}")))?;
        ranges
            .into_iter()
            .find(|r| r.used_for == RangeUse::Ports)
            .map(|r| r.name.to_string())
            .ok_or_else(|| {
                VirtaxError::Backend("Virtax cluster has no configured RangeUse::Ports range".into())
            })
    }

    async fn spawn_tunnel_forwarder(
        &self,
        machine_id: MachineId,
        guest_port: u16,
    ) -> Result<(String, oneshot::Sender<()>), VirtaxError> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let local_addr = listener.local_addr()?;
        let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
        let client = self.client.clone();

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => {
                        break;
                    }
                    accept_res = listener.accept() => {
                        let Ok((stream, _peer)) = accept_res else {
                            break;
                        };
                        let client = client.clone();
                        let machine_id = machine_id.clone();
                        tokio::spawn(async move {
                            let _ = proxy_tcp_to_virtax_tunnel(client, machine_id, guest_port, stream).await;
                        });
                    }
                }
            }
        });

        Ok((format!("http://{local_addr}"), shutdown_tx))
    }

    async fn wait_for_health(
        &self,
        machine_id: &str,
        endpoint: &str,
        health_path: &str,
        timeout: Duration,
    ) -> Result<(), VirtaxError> {
        let url = format!("{endpoint}{health_path}");
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if let Ok(resp) = self.http.get(&url).send().await
                && resp.status().is_success()
            {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Err(VirtaxError::HealthTimeout {
            machine_id: machine_id.to_string(),
            url,
        })
    }
}

struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn proxy_tcp_to_virtax_tunnel(
    client: Client,
    machine_id: MachineId,
    guest_port: u16,
    stream: tokio::net::TcpStream,
) -> Result<(), VirtaxError> {
    let _ = stream.set_nodelay(true);
    let (mut tcp_read, mut tcp_write) = stream.into_split();
    let (tx, rx) = mpsc::channel::<Vec<u8>>(32);

    // Ensure `reader_task` (which owns `tcp_read`) is ALWAYS aborted on every exit path,
    // including early tunnel open errors, so TCP clients fail fast instead of hanging until timeout.
    let _reader_guard = AbortOnDrop(tokio::spawn(async move {
        let mut buf = vec![0u8; 16 * 1024];
        loop {
            match tcp_read.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    if tx.send(buf[..n].to_vec()).await.is_err() {
                        break;
                    }
                }
            }
        }
    }));

    let mut back = match client
        .machine(&machine_id)
        .tunnel(
            TunnelTo::Port {
                port: guest_port,
                address: None,
            },
            ReceiverStream::new(rx),
        )
        .await
    {
        Ok(stream) => stream,
        Err(err) => {
            let _ = tcp_write.shutdown().await;
            return Err(VirtaxError::Backend(format!("virtax tunnel failed: {err}")));
        }
    };

    while let Some(chunk) = back.next().await {
        match chunk {
            Ok(bytes) => {
                if !bytes.is_empty() && tcp_write.write_all(&bytes).await.is_err() {
                    break;
                }
            }
            Err(_) => break,
        }
    }

    let _ = tcp_write.shutdown().await;
    Ok(())
}

fn extract_net_ip(machine: &Machine) -> Option<String> {
    machine
        .shape
        .nets()
        .find(|n| n.name == NET_NAME)
        .and_then(|n| n.address.as_deref())
        .map(|addr| addr.split('/').next().unwrap_or(addr).to_string())
}

fn to_virtax_egress(policy: EgressPolicy) -> Egress {
    match policy {
        EgressPolicy::DenyAll | EgressPolicy::AllowLoopbackOnly => Egress::Nothing,
        EgressPolicy::AllowAll => Egress::Everything,
    }
}

#[async_trait]
impl VirtaxBackend for RealVirtaxBackend {
    async fn create_machine(&self, spec: MachineSpec) -> Result<MachineHandle, VirtaxError> {
        let start = Instant::now();
        let (vm_net, session_id) = self.create_isolated_network("prod", &spec.name).await?;
        let base_disk = match self.ensure_base_disk().await {
            Ok(d) => d,
            Err(err) => {
                let _ = self.client.network(&vm_net).remove().await;
                return Err(err);
            }
        };

        let boot_disk = match self
            .client
            .disk(&base_disk)
            .copy()
            .name(format!("{}-{}-boot", self.config.name_prefix, spec.name))
            .label("crucible.session", &session_id)
            .wait()
            .await
        {
            Ok(d) => d,
            Err(e) => {
                let _ = self.client.network(&vm_net).remove().await;
                return Err(VirtaxError::Backend(format!(
                    "failed to copy base boot disk: {e}"
                )));
            }
        };

        if boot_disk.state != DiskState::Ready {
            let _ = self.client.disk(&boot_disk.id).remove().await;
            let _ = self.client.network(&vm_net).remove().await;
            return Err(VirtaxError::Backend(format!(
                "copied boot disk {} not ready: {:?}",
                boot_disk.id, boot_disk.state
            )));
        }

        let size = Size::new(self.config.cpus, Bytes::mib(self.config.memory_mib));
        let arrival = self
            .client
            .machines()
            .create_oci(&boot_disk.id, size)
            .name(&spec.name)
            .label("crucible.session", &session_id)
            .label("crucible.role", "incumbent")
            .command(["/bin/sh", "-c"])
            .args(["mkdir -p /opt/crucible /data /run/crucible && exec sleep infinity"])
            .when_it_ends(WhenItEnds::RestartOnFailure)
            .net(Net::new(NET_NAME, &vm_net).egress(Egress::Everything))
            .wait()
            .await
            .map_err(|e| VirtaxError::Backend(format!("failed to create Virtax machine: {e}")));

        let machine = match arrival {
            Ok(Arrival::Arrived(machine)) => machine,
            Ok(other) => {
                let id = other.machine().id.clone();
                let _ = self.client.machine(&id).stop().force().wait().await;
                let _ = self
                    .client
                    .machine(&id)
                    .remove()
                    .disks(RemoveDisks::All)
                    .await;
                let _ = self.client.network(&vm_net).remove().await;
                return Err(VirtaxError::Backend(format!(
                    "machine did not arrive in Running phase: {other:?}"
                )));
            }
            Err(err) => {
                let _ = self.client.disk(&boot_disk.id).remove().await;
                let _ = self.client.network(&vm_net).remove().await;
                return Err(err);
            }
        };

        let egress_policy = EgressPolicy::AllowAll;
        let setup_res: Result<(String, Option<String>, Option<PortId>, Option<oneshot::Sender<()>>), VirtaxError> = async {
            self.upload_binary(&machine.id, &spec.binary, &self.config.guest_binary_path)
                .await?;
            self.start_or_restart_service(&machine.id, &spec, egress_policy)
                .await?;
            self.establish_endpoint(&machine, &spec.health_path, &session_id)
                .await
        }
        .await;

        let (endpoint, net_ip, public_port_id, tunnel_shutdown) = match setup_res {
            Ok(v) => v,
            Err(err) => {
                let _ = self.client.machine(&machine.id).stop().force().wait().await;
                let _ = self
                    .client
                    .machine(&machine.id)
                    .remove()
                    .disks(RemoveDisks::All)
                    .await;
                let _ = self.client.network(&vm_net).remove().await;
                return Err(err);
            }
        };

        let id_str = machine.id.to_string();
        let name = spec.name.clone();
        {
            let mut state = self.state.lock().await;
            state.machines.insert(
                id_str.clone(),
                ManagedMachine {
                    id: machine.id.clone(),
                    name: name.clone(),
                    endpoint: endpoint.clone(),
                    net_ip: net_ip.clone(),
                    network_id: vm_net.clone(),
                    owned_network: Some(vm_net),
                    public_port_id,
                    tunnel_shutdown,
                    spec,
                    egress_policy,
                },
            );
        }

        tracing::info!(
            vm_id = %id_str,
            %endpoint,
            net_ip = ?net_ip,
            elapsed_ms = start.elapsed().as_millis() as u64,
            "created real Virtax microVM"
        );
        Ok(MachineHandle {
            id: id_str,
            name,
            endpoint,
            egress_policy,
        })
    }

    async fn snapshot_point(&self, machine_id: &str, label: &str) -> Result<PointId, VirtaxError> {
        let start = Instant::now();
        let (spec, session_id) = {
            let state = self.state.lock().await;
            let machine = state
                .machines
                .get(machine_id)
                .ok_or_else(|| VirtaxError::NotFound(machine_id.to_string()))?;
            (machine.spec.clone(), state.session_id.clone())
        };

        let point = tokio::time::timeout(
            Duration::from_secs(15),
            self.client
                .machine(machine_id)
                .capture()
                .name(label)
                .label("crucible.session", &session_id)
                .label("crucible.source_vm", machine_id)
                .wait(),
        )
        .await
        .map_err(|_| {
            VirtaxError::Backend(format!(
                "timed out after 15s capturing Virtax point of {machine_id}"
            ))
        })?
        .map_err(|e| {
            VirtaxError::Backend(format!(
                "failed to capture Virtax point of {machine_id}: {e}"
            ))
        })?;

        match point.state {
            PointState::Ready => {}
            PointState::Failed { why } => {
                let _ = self.client.point(&point.id).remove().await;
                return Err(VirtaxError::Backend(format!(
                    "Virtax point {} failed: {why}",
                    point.id
                )));
            }
            PointState::Keeping => {
                let _ = self.client.point(&point.id).remove().await;
                return Err(VirtaxError::Backend(format!(
                    "Virtax point {} still keeping after wait",
                    point.id
                )));
            }
        }

        let point_id = PointId(point.id.to_string());
        let evicted: Option<VirtaxPointId> = {
            let mut state = self.state.lock().await;
            state.points.insert(
                point_id.clone(),
                ManagedPoint {
                    id: point.id.clone(),
                    label: label.to_string(),
                    spec,
                },
            );
            state.point_order.push_back(point_id.clone());
            if state.point_order.len() > MAX_RETAINED_POINTS {
                state
                    .point_order
                    .pop_front()
                    .and_then(|old_id| state.points.remove(&old_id))
                    .map(|p| p.id)
            } else {
                None
            }
        };
        if let Some(old_pt) = evicted
            && let Err(err) = self.client.point(&old_pt).remove().await
        {
            tracing::debug!(point_id = %old_pt, %err, "failed to prune old retained point");
        }

        tracing::info!(
            vm_id = %machine_id,
            point_id = %point_id.0,
            %label,
            elapsed_ms = start.elapsed().as_millis() as u64,
            "captured real Virtax CoW point"
        );
        Ok(point_id)
    }

    async fn fork_from_point(
        &self,
        point: &PointId,
        name: &str,
        egress_fenced: bool,
    ) -> Result<MachineHandle, VirtaxError> {
        let start = Instant::now();

        let mut spec = {
            let state = self.state.lock().await;
            state
                .points
                .get(point)
                .map(|p| p.spec.clone())
                .ok_or_else(|| VirtaxError::PointNotFound(point.0.clone()))?
        };
        spec.name = name.to_string();

        // Allocate a dedicated per-VM Virtax network so every shadow fork is strictly isolated
        // from the live incumbent (even across multiple promotion cycles where a former candidate
        // has become the new incumbent).
        let role = if egress_fenced { "shadow" } else { "candidate" };
        let (target_net, session_id) = self.create_isolated_network(role, name).await?;

        // CoW-clone the point's frozen boot disk with session labels so cleanup() can reap it
        // even if this async task is cancelled before `create_from_point` attaches it.
        let ready_point = match self.client.point(point.0.as_str()).ready().await {
            Ok(p) => p,
            Err(e) => {
                let _ = self.client.network(&target_net).remove().await;
                return Err(VirtaxError::Backend(format!(
                    "failed waiting for point {}: {e}",
                    point.0
                )));
            }
        };
        if let PointState::Failed { why } = ready_point.state {
            let _ = self.client.network(&target_net).remove().await;
            return Err(VirtaxError::Backend(format!(
                "point {} failed: {why}",
                point.0
            )));
        }
        let Some(source_boot) = ready_point.disk("boot") else {
            let _ = self.client.network(&target_net).remove().await;
            return Err(VirtaxError::Backend(format!(
                "point {} has no 'boot' disk",
                point.0
            )));
        };
        let copy_disk = match self
            .client
            .disk(source_boot)
            .copy()
            .name(format!("{}-{name}-boot", self.config.name_prefix))
            .label("crucible.session", &session_id)
            .label("crucible.point", &point.0)
            .wait()
            .await
        {
            Ok(d) => d,
            Err(e) => {
                let _ = self.client.network(&target_net).remove().await;
                return Err(VirtaxError::Backend(format!(
                    "failed to CoW-clone boot disk for point {}: {e}",
                    point.0
                )));
            }
        };
        if copy_disk.state != DiskState::Ready {
            let _ = self.client.disk(&copy_disk.id).remove().await;
            let _ = self.client.network(&target_net).remove().await;
            return Err(VirtaxError::Backend(format!(
                "copied boot disk {} for point {} not ready: {:?}",
                copy_disk.id, point.0, copy_disk.state
            )));
        }

        let egress_policy = if egress_fenced {
            EgressPolicy::DenyAll
        } else {
            EgressPolicy::AllowAll
        };
        let virtax_egress = to_virtax_egress(egress_policy);

        let arrival = self
            .client
            .machines()
            .create_from_point(point.0.as_str(), &copy_disk.id)
            .name(name)
            .label("crucible.session", &session_id)
            .label("crucible.point", &point.0)
            .label(
                "crucible.role",
                if egress_fenced {
                    "candidate-shadow"
                } else {
                    "candidate"
                },
            )
            .net(Net::new(NET_NAME, &target_net).egress(virtax_egress))
            .wait()
            .await
            .map_err(|e| {
                VirtaxError::Backend(format!(
                    "failed to fork machine from point {}: {e}",
                    point.0
                ))
            });

        let machine = match arrival {
            Ok(Arrival::Arrived(machine)) => machine,
            Ok(other) => {
                let id = other.machine().id.clone();
                let _ = self.client.machine(&id).stop().force().wait().await;
                let _ = self
                    .client
                    .machine(&id)
                    .remove()
                    .disks(RemoveDisks::All)
                    .await;
                let _ = self.client.network(&target_net).remove().await;
                return Err(VirtaxError::Backend(format!(
                    "forked machine did not arrive in Running phase: {other:?}"
                )));
            }
            Err(err) => {
                let _ = self.client.disk(&copy_disk.id).remove().await;
                let _ = self.client.network(&target_net).remove().await;
                return Err(err);
            }
        };

        let (endpoint, net_ip, public_port_id, tunnel_shutdown) = match self
            .establish_endpoint(&machine, &spec.health_path, &session_id)
            .await
        {
            Ok(v) => v,
            Err(err) => {
                let _ = self.client.machine(&machine.id).stop().force().wait().await;
                let _ = self
                    .client
                    .machine(&machine.id)
                    .remove()
                    .disks(RemoveDisks::All)
                    .await;
                let _ = self.client.network(&target_net).remove().await;
                return Err(err);
            }
        };

        let id_str = machine.id.to_string();
        {
            let mut state = self.state.lock().await;
            state.machines.insert(
                id_str.clone(),
                ManagedMachine {
                    id: machine.id.clone(),
                    name: name.to_string(),
                    endpoint: endpoint.clone(),
                    net_ip: net_ip.clone(),
                    network_id: target_net.clone(),
                    owned_network: Some(target_net),
                    public_port_id,
                    tunnel_shutdown,
                    spec,
                    egress_policy,
                },
            );
        }

        tracing::info!(
            vm_id = %id_str,
            point_id = %point.0,
            %endpoint,
            net_ip = ?net_ip,
            egress_fenced,
            elapsed_ms = start.elapsed().as_millis() as u64,
            "forked real Virtax microVM from CoW point"
        );
        Ok(MachineHandle {
            id: id_str,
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
        let vm_id = {
            let state = self.state.lock().await;
            state
                .machines
                .get(machine_id)
                .map(|m| m.id.clone())
                .ok_or_else(|| VirtaxError::NotFound(machine_id.to_string()))?
        };

        tokio::time::timeout(
            Duration::from_secs(5),
            self.client
                .machine(&vm_id)
                .egress(NET_NAME, to_virtax_egress(policy)),
        )
        .await
        .map_err(|_| {
            VirtaxError::Backend(format!(
                "timed out after 5s updating eBPF egress policy on {machine_id}"
            ))
        })?
        .map_err(|e| {
            VirtaxError::Backend(format!(
                "failed to update eBPF egress policy on {machine_id}: {e}"
            ))
        })?;

        {
            let mut state = self.state.lock().await;
            if let Some(m) = state.machines.get_mut(machine_id) {
                m.egress_policy = policy;
            }
        }

        tracing::info!(
            vm_id = %machine_id,
            ?policy,
            "updated Virtax eBPF egress fence"
        );
        Ok(())
    }

    async fn exec_in_vm(
        &self,
        machine_id: &str,
        spec: &ExecSpec,
    ) -> Result<ExecOutput, VirtaxError> {
        match spec {
            ExecSpec::RestartService { binary, args, env } => {
                let (vm_id, endpoint, updated_spec, egress_policy) = {
                    let mut state = self.state.lock().await;
                    let machine = state
                        .machines
                        .get_mut(machine_id)
                        .ok_or_else(|| VirtaxError::NotFound(machine_id.to_string()))?;

                    if let Some(bin) = binary {
                        machine.spec.binary = bin.clone();
                    }
                    if let Some(a) = args {
                        machine.spec.args = a.clone();
                    }
                    for (k, v) in env {
                        machine.spec.env.insert(k.clone(), v.clone());
                    }

                    (
                        machine.id.clone(),
                        machine.endpoint.clone(),
                        machine.spec.clone(),
                        machine.egress_policy,
                    )
                };

                if let Some(bin_path) = binary {
                    self.upload_binary(&vm_id, bin_path, &self.config.guest_binary_path)
                        .await?;
                }

                self.start_or_restart_service(&vm_id, &updated_spec, egress_policy)
                    .await?;
                self.wait_for_health(
                    machine_id,
                    &endpoint,
                    &updated_spec.health_path,
                    self.config.health_timeout,
                )
                .await?;

                tracing::info!(
                    vm_id = %machine_id,
                    %endpoint,
                    "restarted patched service inside real Virtax microVM"
                );
                Ok(ExecOutput {
                    exit_code: 0,
                    stdout: "restarted".to_string(),
                    stderr: String::new(),
                })
            }
            ExecSpec::Command { program, args, env } => {
                let vm_id = {
                    let state = self.state.lock().await;
                    state
                        .machines
                        .get(machine_id)
                        .map(|m| m.id.clone())
                        .ok_or_else(|| VirtaxError::NotFound(machine_id.to_string()))?
                };

                let mut exec = Exec::new(
                    std::iter::once(program.clone()).chain(args.iter().cloned()),
                )
                .timeout(Duration::from_secs(30));
                for (k, v) in env {
                    exec = exec.env(k.clone(), v.clone());
                }

                self.run_exec(&vm_id, exec).await
            }
        }
    }

    async fn destroy_vm(&self, machine_id: &str) -> Result<(), VirtaxError> {
        let mut managed = {
            let mut state = self.state.lock().await;
            state
                .machines
                .remove(machine_id)
                .ok_or_else(|| VirtaxError::NotFound(machine_id.to_string()))?
        };

        if let Some(shutdown) = managed.tunnel_shutdown.take() {
            let _ = shutdown.send(());
        }
        if let Some(port_id) = managed.public_port_id.take()
            && let Err(err) = self.client.port(&port_id).release().await
        {
            tracing::warn!(vm_id = %managed.id, port_id = %port_id, %err, "failed to release public port");
        }

        if let Err(err) = self
            .client
            .machine(&managed.id)
            .stop()
            .force()
            .wait()
            .await
        {
            tracing::debug!(vm_id = %managed.id, %err, "stop returned error before removal");
        }

        if let Err(err) = self
            .client
            .machine(&managed.id)
            .remove()
            .disks(RemoveDisks::All)
            .await
        {
            // Retain machine entry on transient failure so cleanup() can retry removal later.
            let vm_id = managed.id.to_string();
            self.state.lock().await.machines.insert(vm_id, managed);
            return Err(VirtaxError::Backend(format!(
                "failed to remove Virtax machine {machine_id} and its disks: {err}"
            )));
        }

        if let Some(net_id) = managed.owned_network.take()
            && let Err(err) = self.client.network(&net_id).remove().await
        {
            tracing::warn!(vm_id = %managed.id, network_id = %net_id, %err, "failed to remove per-VM network");
        }

        tracing::info!(vm_id = %managed.id, "destroyed real Virtax microVM, disks, and isolated network");
        Ok(())
    }
}
