"""
Madison Logic Platform Engineering POC
=======================================
Five classes demonstrating Platform Engineering capabilities relevant to Madison Logic:
- EKSPlatformManager: AWS EKS cluster lifecycle and operations
- ServerlessOrchestrator: AWS Lambda/Fargate serverless workload management
- B2BSaaSReliabilityEngine: SLO tracking and incident management for B2B SaaS
- TerraformModuleRegistry: IaC module management with OPA policy validation
- ObservabilityDashboard: Grafana/Loki/Prometheus observability stack management
"""

from __future__ import annotations

import hashlib
import json
import re
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple


# ---------------------------------------------------------------------------
# Class 1: EKSPlatformManager
# ---------------------------------------------------------------------------

class ClusterState(Enum):
    PENDING = "PENDING"
    ACTIVE = "ACTIVE"
    UPDATING = "UPDATING"
    DEGRADED = "DEGRADED"
    DELETING = "DELETING"


@dataclass
class NodeGroup:
    name: str
    instance_type: str
    min_size: int
    max_size: int
    desired_size: int
    labels: Dict[str, str] = field(default_factory=dict)
    taints: List[str] = field(default_factory=list)

    def validate(self) -> List[str]:
        errors = []
        if self.min_size < 0:
            errors.append(f"NodeGroup {self.name}: min_size cannot be negative")
        if self.max_size < self.min_size:
            errors.append(f"NodeGroup {self.name}: max_size must be >= min_size")
        if not (self.min_size <= self.desired_size <= self.max_size):
            errors.append(
                f"NodeGroup {self.name}: desired_size must be between min_size and max_size"
            )
        valid_instances = {"t3.medium", "t3.large", "m5.large", "m5.xlarge",
                           "c5.large", "c5.xlarge", "r5.large", "r5.xlarge"}
        if self.instance_type not in valid_instances:
            errors.append(f"NodeGroup {self.name}: unrecognised instance type {self.instance_type}")
        return errors


@dataclass
class EKSCluster:
    name: str
    region: str
    k8s_version: str
    node_groups: List[NodeGroup] = field(default_factory=list)
    state: ClusterState = ClusterState.PENDING
    endpoint: Optional[str] = None
    created_at: Optional[datetime] = None

    def total_nodes(self) -> int:
        return sum(ng.desired_size for ng in self.node_groups)

    def max_capacity(self) -> int:
        return sum(ng.max_size for ng in self.node_groups)


class EKSPlatformManager:
    """Manage AWS EKS clusters for the Madison Logic platform."""

    SUPPORTED_VERSIONS = {"1.27", "1.28", "1.29", "1.30"}

    def __init__(self) -> None:
        self._clusters: Dict[str, EKSCluster] = {}
        self._namespaces: Dict[str, List[str]] = {}  # cluster_name -> namespaces
        self._helm_releases: Dict[str, List[Dict[str, Any]]] = {}  # cluster_name -> releases

    # Cluster lifecycle

    def create_cluster(self, name: str, region: str, k8s_version: str,
                       node_groups: List[NodeGroup]) -> EKSCluster:
        if name in self._clusters:
            raise ValueError(f"Cluster '{name}' already exists")
        if k8s_version not in self.SUPPORTED_VERSIONS:
            raise ValueError(
                f"Unsupported Kubernetes version '{k8s_version}'. "
                f"Supported: {sorted(self.SUPPORTED_VERSIONS)}"
            )
        if not node_groups:
            raise ValueError("At least one node group is required")
        for ng in node_groups:
            errs = ng.validate()
            if errs:
                raise ValueError(f"NodeGroup validation failed: {errs}")
        cluster = EKSCluster(
            name=name,
            region=region,
            k8s_version=k8s_version,
            node_groups=node_groups,
            state=ClusterState.ACTIVE,
            endpoint=f"https://{name}.{region}.eks.amazonaws.com",
            created_at=datetime.now(timezone.utc),
        )
        self._clusters[name] = cluster
        self._namespaces[name] = ["default", "kube-system", "kube-public"]
        self._helm_releases[name] = []
        return cluster

    def delete_cluster(self, name: str) -> None:
        if name not in self._clusters:
            raise KeyError(f"Cluster '{name}' not found")
        self._clusters[name].state = ClusterState.DELETING
        del self._clusters[name]
        self._namespaces.pop(name, None)
        self._helm_releases.pop(name, None)

    def get_cluster(self, name: str) -> EKSCluster:
        if name not in self._clusters:
            raise KeyError(f"Cluster '{name}' not found")
        return self._clusters[name]

    def list_clusters(self) -> List[str]:
        return sorted(self._clusters.keys())

    def upgrade_cluster(self, name: str, target_version: str) -> EKSCluster:
        cluster = self.get_cluster(name)
        if target_version not in self.SUPPORTED_VERSIONS:
            raise ValueError(f"Target version '{target_version}' not supported")
        current = cluster.k8s_version
        # Only allow one minor version bump at a time
        cur_minor = int(current.split(".")[1])
        tgt_minor = int(target_version.split(".")[1])
        if tgt_minor - cur_minor > 1:
            raise ValueError(
                f"Cannot skip minor versions: {current} -> {target_version}. "
                "Upgrade one minor version at a time."
            )
        if tgt_minor <= cur_minor:
            raise ValueError(f"Target version {target_version} must be newer than {current}")
        cluster.state = ClusterState.UPDATING
        cluster.k8s_version = target_version
        cluster.state = ClusterState.ACTIVE
        return cluster

    # Namespace management

    def create_namespace(self, cluster_name: str, namespace: str,
                         labels: Optional[Dict[str, str]] = None) -> str:
        cluster = self.get_cluster(cluster_name)
        if cluster.state != ClusterState.ACTIVE:
            raise RuntimeError(f"Cluster '{cluster_name}' is not ACTIVE")
        if namespace in self._namespaces[cluster_name]:
            raise ValueError(f"Namespace '{namespace}' already exists in cluster '{cluster_name}'")
        self._namespaces[cluster_name].append(namespace)
        return namespace

    def list_namespaces(self, cluster_name: str) -> List[str]:
        self.get_cluster(cluster_name)  # validates existence
        return sorted(self._namespaces.get(cluster_name, []))

    def delete_namespace(self, cluster_name: str, namespace: str) -> None:
        self.get_cluster(cluster_name)
        protected = {"default", "kube-system", "kube-public"}
        if namespace in protected:
            raise ValueError(f"Cannot delete protected namespace '{namespace}'")
        ns_list = self._namespaces.get(cluster_name, [])
        if namespace not in ns_list:
            raise KeyError(f"Namespace '{namespace}' not found")
        ns_list.remove(namespace)

    # Helm release management

    def helm_install(self, cluster_name: str, release_name: str,
                     chart: str, namespace: str, values: Optional[Dict] = None) -> Dict[str, Any]:
        cluster = self.get_cluster(cluster_name)
        if cluster.state != ClusterState.ACTIVE:
            raise RuntimeError(f"Cluster '{cluster_name}' is not ACTIVE")
        if namespace not in self._namespaces.get(cluster_name, []):
            raise ValueError(f"Namespace '{namespace}' does not exist in cluster '{cluster_name}'")
        existing = [r for r in self._helm_releases[cluster_name] if r["release_name"] == release_name]
        if existing:
            raise ValueError(f"Helm release '{release_name}' already installed in cluster '{cluster_name}'")
        release = {
            "release_name": release_name,
            "chart": chart,
            "namespace": namespace,
            "values": values or {},
            "status": "deployed",
            "revision": 1,
            "installed_at": datetime.now(timezone.utc).isoformat(),
        }
        self._helm_releases[cluster_name].append(release)
        return release

    def helm_upgrade(self, cluster_name: str, release_name: str,
                     values: Optional[Dict] = None) -> Dict[str, Any]:
        self.get_cluster(cluster_name)
        releases = self._helm_releases.get(cluster_name, [])
        for release in releases:
            if release["release_name"] == release_name:
                release["revision"] += 1
                if values:
                    release["values"].update(values)
                return release
        raise KeyError(f"Helm release '{release_name}' not found in cluster '{cluster_name}'")

    def list_helm_releases(self, cluster_name: str) -> List[Dict[str, Any]]:
        self.get_cluster(cluster_name)
        return self._helm_releases.get(cluster_name, [])

    def scale_node_group(self, cluster_name: str, ng_name: str, desired: int) -> NodeGroup:
        cluster = self.get_cluster(cluster_name)
        for ng in cluster.node_groups:
            if ng.name == ng_name:
                if not (ng.min_size <= desired <= ng.max_size):
                    raise ValueError(
                        f"desired={desired} out of range [{ng.min_size}, {ng.max_size}] "
                        f"for node group '{ng_name}'"
                    )
                ng.desired_size = desired
                return ng
        raise KeyError(f"NodeGroup '{ng_name}' not found in cluster '{cluster_name}'")

    def cluster_health_score(self, cluster_name: str) -> int:
        """Return a 0-100 health score for the cluster."""
        cluster = self.get_cluster(cluster_name)
        if cluster.state != ClusterState.ACTIVE:
            return 0
        # Check node groups are at or above min
        total_score = 100
        for ng in cluster.node_groups:
            if ng.desired_size < ng.min_size:
                total_score -= 20
        return max(0, total_score)


# ---------------------------------------------------------------------------
# Class 2: ServerlessOrchestrator
# ---------------------------------------------------------------------------

class FunctionRuntime(Enum):
    PYTHON_311 = "python3.11"
    PYTHON_312 = "python3.12"
    NODEJS_20 = "nodejs20.x"
    GO_1_X = "go1.x"
    JAVA_21 = "java21"


class FunctionState(Enum):
    PENDING = "PENDING"
    ACTIVE = "ACTIVE"
    INACTIVE = "INACTIVE"
    FAILED = "FAILED"


@dataclass
class LambdaFunction:
    name: str
    runtime: FunctionRuntime
    handler: str
    memory_mb: int
    timeout_seconds: int
    environment: Dict[str, str] = field(default_factory=dict)
    state: FunctionState = FunctionState.ACTIVE
    version: str = "1"
    arn: Optional[str] = None

    def validate(self) -> List[str]:
        errors = []
        if self.memory_mb < 128 or self.memory_mb > 10240:
            errors.append(f"memory_mb={self.memory_mb} must be between 128 and 10240")
        if self.timeout_seconds < 1 or self.timeout_seconds > 900:
            errors.append(f"timeout_seconds={self.timeout_seconds} must be between 1 and 900")
        if not re.match(r"^[a-zA-Z0-9_\-\.]+$", self.handler):
            errors.append(f"handler='{self.handler}' contains invalid characters")
        return errors


@dataclass
class FargateTask:
    family: str
    cpu: int
    memory_mb: int
    container_image: str
    environment: Dict[str, str] = field(default_factory=dict)
    task_arn: Optional[str] = None
    status: str = "STOPPED"

    def validate(self) -> List[str]:
        errors = []
        valid_cpu = {256, 512, 1024, 2048, 4096}
        if self.cpu not in valid_cpu:
            errors.append(f"cpu={self.cpu} must be one of {sorted(valid_cpu)}")
        if self.memory_mb < 512:
            errors.append("memory_mb must be at least 512")
        return errors


class ServerlessOrchestrator:
    """Manage AWS Lambda and Fargate serverless workloads for the Madison Logic platform."""

    def __init__(self, region: str = "eu-west-1") -> None:
        self.region = region
        self._functions: Dict[str, LambdaFunction] = {}
        self._fargate_tasks: Dict[str, FargateTask] = {}
        self._invocation_log: List[Dict[str, Any]] = []

    # Lambda management

    def deploy_function(self, name: str, runtime: FunctionRuntime,
                        handler: str, memory_mb: int = 256,
                        timeout_seconds: int = 30,
                        environment: Optional[Dict[str, str]] = None) -> LambdaFunction:
        fn = LambdaFunction(
            name=name,
            runtime=runtime,
            handler=handler,
            memory_mb=memory_mb,
            timeout_seconds=timeout_seconds,
            environment=environment or {},
        )
        errs = fn.validate()
        if errs:
            raise ValueError(f"Function validation failed: {errs}")
        fn.arn = f"arn:aws:lambda:{self.region}:123456789012:function:{name}"
        self._functions[name] = fn
        return fn

    def update_function_config(self, name: str, memory_mb: Optional[int] = None,
                               timeout_seconds: Optional[int] = None,
                               environment: Optional[Dict[str, str]] = None) -> LambdaFunction:
        if name not in self._functions:
            raise KeyError(f"Function '{name}' not found")
        fn = self._functions[name]
        if memory_mb is not None:
            fn.memory_mb = memory_mb
        if timeout_seconds is not None:
            fn.timeout_seconds = timeout_seconds
        if environment is not None:
            fn.environment.update(environment)
        errs = fn.validate()
        if errs:
            raise ValueError(f"Updated config is invalid: {errs}")
        fn.version = str(int(fn.version) + 1)
        return fn

    def invoke_function(self, name: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        if name not in self._functions:
            raise KeyError(f"Function '{name}' not found")
        fn = self._functions[name]
        if fn.state != FunctionState.ACTIVE:
            raise RuntimeError(f"Function '{name}' is not ACTIVE (state={fn.state.value})")
        # Simulate invocation
        invocation = {
            "function_name": name,
            "payload": payload,
            "status_code": 200,
            "duration_ms": 45,
            "invoked_at": datetime.now(timezone.utc).isoformat(),
            "billed_duration_ms": 100,
        }
        self._invocation_log.append(invocation)
        return invocation

    def delete_function(self, name: str) -> None:
        if name not in self._functions:
            raise KeyError(f"Function '{name}' not found")
        del self._functions[name]

    def list_functions(self) -> List[str]:
        return sorted(self._functions.keys())

    def get_function(self, name: str) -> LambdaFunction:
        if name not in self._functions:
            raise KeyError(f"Function '{name}' not found")
        return self._functions[name]

    # Fargate task management

    def register_fargate_task(self, family: str, cpu: int, memory_mb: int,
                               container_image: str,
                               environment: Optional[Dict[str, str]] = None) -> FargateTask:
        task = FargateTask(
            family=family,
            cpu=cpu,
            memory_mb=memory_mb,
            container_image=container_image,
            environment=environment or {},
        )
        errs = task.validate()
        if errs:
            raise ValueError(f"Fargate task validation failed: {errs}")
        task.task_arn = f"arn:aws:ecs:{self.region}:123456789012:task-definition/{family}"
        self._fargate_tasks[family] = task
        return task

    def run_fargate_task(self, family: str, overrides: Optional[Dict] = None) -> Dict[str, Any]:
        if family not in self._fargate_tasks:
            raise KeyError(f"Fargate task family '{family}' not registered")
        task = self._fargate_tasks[family]
        task.status = "RUNNING"
        run_arn = f"{task.task_arn}:{int(time.time())}"
        return {
            "family": family,
            "task_arn": run_arn,
            "status": "RUNNING",
            "cpu": task.cpu,
            "memory_mb": task.memory_mb,
            "container_image": task.container_image,
            "overrides": overrides or {},
            "started_at": datetime.now(timezone.utc).isoformat(),
        }

    def stop_fargate_task(self, family: str) -> FargateTask:
        if family not in self._fargate_tasks:
            raise KeyError(f"Fargate task family '{family}' not registered")
        self._fargate_tasks[family].status = "STOPPED"
        return self._fargate_tasks[family]

    def list_fargate_tasks(self) -> List[str]:
        return sorted(self._fargate_tasks.keys())

    def invocation_count(self, function_name: str) -> int:
        return sum(1 for inv in self._invocation_log if inv["function_name"] == function_name)

    def cost_estimate_usd(self, function_name: str) -> float:
        """Rough Lambda cost estimate (GB-seconds billing)."""
        if function_name not in self._functions:
            raise KeyError(f"Function '{function_name}' not found")
        fn = self._functions[function_name]
        count = self.invocation_count(function_name)
        gb_seconds = (fn.memory_mb / 1024) * (fn.timeout_seconds * count)
        # $0.0000166667 per GB-second
        return round(gb_seconds * 0.0000166667, 6)


# ---------------------------------------------------------------------------
# Class 3: B2BSaaSReliabilityEngine
# ---------------------------------------------------------------------------

class SLOStatus(Enum):
    HEALTHY = "HEALTHY"
    WARNING = "WARNING"
    BREACHED = "BREACHED"
    UNKNOWN = "UNKNOWN"


class IncidentSeverity(Enum):
    P1 = "P1"  # Critical — platform down
    P2 = "P2"  # Major — significant degradation
    P3 = "P3"  # Minor — partial impact
    P4 = "P4"  # Low — minimal impact


class IncidentState(Enum):
    OPEN = "OPEN"
    INVESTIGATING = "INVESTIGATING"
    MITIGATING = "MITIGATING"
    RESOLVED = "RESOLVED"


@dataclass
class SLO:
    name: str
    target_percent: float
    window_hours: int
    metric_type: str  # e.g. "availability", "latency_p99", "error_rate"
    current_value: float = 100.0

    @property
    def status(self) -> SLOStatus:
        if self.current_value >= self.target_percent:
            return SLOStatus.HEALTHY
        deficit = self.target_percent - self.current_value
        if deficit <= 0.5:
            return SLOStatus.WARNING
        return SLOStatus.BREACHED

    @property
    def error_budget_remaining_percent(self) -> float:
        allowed_error = 100.0 - self.target_percent
        if allowed_error <= 0:
            return 0.0
        used_error = max(0.0, 100.0 - self.current_value)
        remaining = max(0.0, allowed_error - used_error)
        return round((remaining / allowed_error) * 100, 2)


@dataclass
class Incident:
    id: str
    title: str
    severity: IncidentSeverity
    affected_services: List[str]
    state: IncidentState = IncidentState.OPEN
    created_at: Optional[datetime] = None
    resolved_at: Optional[datetime] = None
    runbook_steps: List[str] = field(default_factory=list)

    @property
    def duration_seconds(self) -> Optional[float]:
        if self.resolved_at and self.created_at:
            return (self.resolved_at - self.created_at).total_seconds()
        return None


class B2BSaaSReliabilityEngine:
    """SLO management, incident tracking, and reliability automation for B2B SaaS platforms."""

    def __init__(self, platform_name: str) -> None:
        self.platform_name = platform_name
        self._slos: Dict[str, SLO] = {}
        self._incidents: Dict[str, Incident] = {}
        self._runbooks: Dict[str, List[str]] = {}  # trigger -> steps
        self._alert_history: List[Dict[str, Any]] = []

    # SLO management

    def register_slo(self, name: str, target_percent: float,
                     window_hours: int, metric_type: str) -> SLO:
        if not (0 < target_percent <= 100):
            raise ValueError(f"target_percent={target_percent} must be between 0 and 100")
        if window_hours <= 0:
            raise ValueError("window_hours must be positive")
        slo = SLO(name=name, target_percent=target_percent,
                  window_hours=window_hours, metric_type=metric_type)
        self._slos[name] = slo
        return slo

    def update_slo_value(self, name: str, current_value: float) -> SLO:
        if name not in self._slos:
            raise KeyError(f"SLO '{name}' not registered")
        if not (0 <= current_value <= 100):
            raise ValueError(f"current_value={current_value} must be between 0 and 100")
        slo = self._slos[name]
        slo.current_value = current_value
        # Auto-alert on breach
        if slo.status == SLOStatus.BREACHED:
            self._alert_history.append({
                "slo": name,
                "type": "SLO_BREACHED",
                "value": current_value,
                "target": slo.target_percent,
                "timestamp": datetime.now(timezone.utc).isoformat(),
            })
        return slo

    def get_slo(self, name: str) -> SLO:
        if name not in self._slos:
            raise KeyError(f"SLO '{name}' not registered")
        return self._slos[name]

    def list_slos(self) -> List[str]:
        return sorted(self._slos.keys())

    def platform_health_summary(self) -> Dict[str, Any]:
        if not self._slos:
            return {"status": "UNKNOWN", "slos": {}, "open_incidents": 0}
        statuses = [slo.status for slo in self._slos.values()]
        if any(s == SLOStatus.BREACHED for s in statuses):
            overall = "DEGRADED"
        elif any(s == SLOStatus.WARNING for s in statuses):
            overall = "WARNING"
        else:
            overall = "HEALTHY"
        open_incidents = sum(
            1 for inc in self._incidents.values()
            if inc.state != IncidentState.RESOLVED
        )
        return {
            "status": overall,
            "slos": {name: slo.status.value for name, slo in self._slos.items()},
            "open_incidents": open_incidents,
            "alert_count": len(self._alert_history),
        }

    # Incident management

    def open_incident(self, title: str, severity: IncidentSeverity,
                      affected_services: List[str]) -> Incident:
        inc_id = f"INC-{hashlib.md5(f'{title}{time.time()}'.encode()).hexdigest()[:6].upper()}"
        incident = Incident(
            id=inc_id,
            title=title,
            severity=severity,
            affected_services=affected_services,
            created_at=datetime.now(timezone.utc),
        )
        # Auto-attach runbook if available
        for trigger, steps in self._runbooks.items():
            if trigger.lower() in title.lower():
                incident.runbook_steps = steps
                break
        self._incidents[inc_id] = incident
        return incident

    def update_incident_state(self, inc_id: str, new_state: IncidentState) -> Incident:
        if inc_id not in self._incidents:
            raise KeyError(f"Incident '{inc_id}' not found")
        incident = self._incidents[inc_id]
        if incident.state == IncidentState.RESOLVED:
            raise RuntimeError(f"Incident '{inc_id}' is already resolved")
        incident.state = new_state
        if new_state == IncidentState.RESOLVED:
            incident.resolved_at = datetime.now(timezone.utc)
        return incident

    def resolve_incident(self, inc_id: str) -> Incident:
        return self.update_incident_state(inc_id, IncidentState.RESOLVED)

    def get_incident(self, inc_id: str) -> Incident:
        if inc_id not in self._incidents:
            raise KeyError(f"Incident '{inc_id}' not found")
        return self._incidents[inc_id]

    def list_open_incidents(self) -> List[Incident]:
        return [inc for inc in self._incidents.values() if inc.state != IncidentState.RESOLVED]

    def register_runbook(self, trigger: str, steps: List[str]) -> None:
        if not steps:
            raise ValueError("Runbook must have at least one step")
        self._runbooks[trigger] = steps

    def error_budget_report(self) -> Dict[str, float]:
        return {name: slo.error_budget_remaining_percent for name, slo in self._slos.items()}

    def alert_count(self) -> int:
        return len(self._alert_history)


# ---------------------------------------------------------------------------
# Class 4: TerraformModuleRegistry
# ---------------------------------------------------------------------------

class ModuleStatus(Enum):
    DRAFT = "DRAFT"
    PUBLISHED = "PUBLISHED"
    DEPRECATED = "DEPRECATED"


@dataclass
class TerraformModule:
    name: str
    version: str
    provider: str
    description: str
    variables: Dict[str, Dict[str, Any]]  # var_name -> {type, required, default}
    outputs: List[str]
    status: ModuleStatus = ModuleStatus.DRAFT
    opa_policies: List[str] = field(default_factory=list)
    created_at: Optional[datetime] = None

    def validate_inputs(self, inputs: Dict[str, Any]) -> List[str]:
        """Check required variables are provided and type constraints."""
        errors = []
        for var_name, var_def in self.variables.items():
            if var_def.get("required", False) and var_name not in inputs:
                errors.append(f"Required variable '{var_name}' not provided")
        return errors


class TerraformModuleRegistry:
    """Registry for reusable Terraform modules with OPA policy validation."""

    def __init__(self) -> None:
        self._modules: Dict[str, TerraformModule] = {}
        self._policy_violations: List[Dict[str, Any]] = []
        self._plan_history: List[Dict[str, Any]] = []

    def _module_key(self, name: str, version: str) -> str:
        return f"{name}@{version}"

    def register_module(self, name: str, version: str, provider: str,
                        description: str,
                        variables: Dict[str, Dict[str, Any]],
                        outputs: List[str],
                        opa_policies: Optional[List[str]] = None) -> TerraformModule:
        key = self._module_key(name, version)
        if key in self._modules:
            raise ValueError(f"Module '{key}' already registered")
        # Validate version semver format
        if not re.match(r"^\d+\.\d+\.\d+$", version):
            raise ValueError(f"Version '{version}' must be semver (e.g. 1.2.3)")
        module = TerraformModule(
            name=name,
            version=version,
            provider=provider,
            description=description,
            variables=variables,
            outputs=outputs,
            opa_policies=opa_policies or [],
            created_at=datetime.now(timezone.utc),
        )
        self._modules[key] = module
        return module

    def publish_module(self, name: str, version: str) -> TerraformModule:
        key = self._module_key(name, version)
        if key not in self._modules:
            raise KeyError(f"Module '{key}' not found")
        module = self._modules[key]
        if module.status == ModuleStatus.DEPRECATED:
            raise RuntimeError(f"Cannot publish deprecated module '{key}'")
        module.status = ModuleStatus.PUBLISHED
        return module

    def deprecate_module(self, name: str, version: str) -> TerraformModule:
        key = self._module_key(name, version)
        if key not in self._modules:
            raise KeyError(f"Module '{key}' not found")
        self._modules[key].status = ModuleStatus.DEPRECATED
        return self._modules[key]

    def get_module(self, name: str, version: str) -> TerraformModule:
        key = self._module_key(name, version)
        if key not in self._modules:
            raise KeyError(f"Module '{key}' not found")
        return self._modules[key]

    def list_modules(self, status_filter: Optional[ModuleStatus] = None) -> List[str]:
        keys = sorted(self._modules.keys())
        if status_filter:
            keys = [k for k in keys if self._modules[k].status == status_filter]
        return keys

    def latest_version(self, name: str) -> Optional[str]:
        """Return the latest published version of a module."""
        published = [
            m for m in self._modules.values()
            if m.name == name and m.status == ModuleStatus.PUBLISHED
        ]
        if not published:
            return None
        # Sort by semver
        def semver_key(m: TerraformModule) -> Tuple[int, int, int]:
            parts = m.version.split(".")
            return (int(parts[0]), int(parts[1]), int(parts[2]))
        return max(published, key=semver_key).version

    def validate_plan(self, module_name: str, version: str,
                      inputs: Dict[str, Any]) -> Dict[str, Any]:
        module = self.get_module(module_name, version)
        if module.status != ModuleStatus.PUBLISHED:
            raise RuntimeError(
                f"Module '{module_name}@{version}' is not published (status={module.status.value})"
            )
        input_errors = module.validate_inputs(inputs)
        policy_violations = self._run_opa_checks(module, inputs)
        plan = {
            "module": module_name,
            "version": version,
            "inputs": inputs,
            "input_validation": "PASS" if not input_errors else "FAIL",
            "input_errors": input_errors,
            "opa_check": "PASS" if not policy_violations else "FAIL",
            "policy_violations": policy_violations,
            "plan_status": "APPROVED" if not input_errors and not policy_violations else "REJECTED",
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        self._plan_history.append(plan)
        if policy_violations:
            self._policy_violations.extend(policy_violations)
        return plan

    def _run_opa_checks(self, module: TerraformModule, inputs: Dict[str, Any]) -> List[str]:
        violations = []
        # Built-in policy rules
        for policy in module.opa_policies:
            if policy == "require-tags":
                required_tags = {"Environment", "Team", "CostCenter"}
                provided_tags = set(inputs.get("tags", {}).keys())
                missing = required_tags - provided_tags
                if missing:
                    violations.append(f"require-tags: missing tags {sorted(missing)}")
            elif policy == "no-public-access":
                if inputs.get("public_access", False):
                    violations.append("no-public-access: public_access must be false")
            elif policy == "min-node-count":
                count = inputs.get("node_count", 0)
                if count < 2:
                    violations.append(f"min-node-count: node_count={count} must be >= 2")
            elif policy == "approved-regions":
                approved = {"eu-west-1", "eu-west-2", "us-east-1", "ap-southeast-1"}
                region = inputs.get("region", "")
                if region and region not in approved:
                    violations.append(f"approved-regions: '{region}' is not in approved list")
        return violations

    def plan_history_count(self) -> int:
        return len(self._plan_history)

    def total_policy_violations(self) -> int:
        return len(self._policy_violations)


# ---------------------------------------------------------------------------
# Class 5: ObservabilityDashboard
# ---------------------------------------------------------------------------

class AlertState(Enum):
    OK = "OK"
    PENDING = "PENDING"
    FIRING = "FIRING"
    RESOLVED = "RESOLVED"


@dataclass
class PrometheusAlert:
    name: str
    expr: str
    severity: str
    summary: str
    for_duration: str = "5m"
    state: AlertState = AlertState.OK
    fired_at: Optional[datetime] = None

    def fire(self) -> None:
        self.state = AlertState.FIRING
        self.fired_at = datetime.now(timezone.utc)

    def resolve(self) -> None:
        self.state = AlertState.RESOLVED
        self.fired_at = None


@dataclass
class GrafanaDashboard:
    uid: str
    title: str
    datasource: str
    panels: List[Dict[str, Any]] = field(default_factory=list)
    tags: List[str] = field(default_factory=list)
    refresh_interval: str = "30s"

    def add_panel(self, panel_type: str, title: str, metric_expr: str,
                  description: str = "") -> Dict[str, Any]:
        panel = {
            "id": len(self.panels) + 1,
            "type": panel_type,
            "title": title,
            "expr": metric_expr,
            "description": description,
        }
        self.panels.append(panel)
        return panel

    def panel_count(self) -> int:
        return len(self.panels)


class ObservabilityDashboard:
    """Manage Grafana dashboards, Prometheus alerts, and Loki log queries for B2B SaaS observability."""

    def __init__(self, stack_name: str) -> None:
        self.stack_name = stack_name
        self._dashboards: Dict[str, GrafanaDashboard] = {}
        self._alerts: Dict[str, PrometheusAlert] = {}
        self._loki_queries: Dict[str, str] = {}  # query_name -> LogQL
        self._otel_pipelines: List[Dict[str, Any]] = []

    # Dashboard management

    def create_dashboard(self, uid: str, title: str, datasource: str,
                         tags: Optional[List[str]] = None,
                         refresh_interval: str = "30s") -> GrafanaDashboard:
        if uid in self._dashboards:
            raise ValueError(f"Dashboard UID '{uid}' already exists")
        dashboard = GrafanaDashboard(
            uid=uid,
            title=title,
            datasource=datasource,
            tags=tags or [],
            refresh_interval=refresh_interval,
        )
        self._dashboards[uid] = dashboard
        return dashboard

    def get_dashboard(self, uid: str) -> GrafanaDashboard:
        if uid not in self._dashboards:
            raise KeyError(f"Dashboard '{uid}' not found")
        return self._dashboards[uid]

    def delete_dashboard(self, uid: str) -> None:
        if uid not in self._dashboards:
            raise KeyError(f"Dashboard '{uid}' not found")
        del self._dashboards[uid]

    def list_dashboards(self) -> List[str]:
        return sorted(self._dashboards.keys())

    def add_panel_to_dashboard(self, uid: str, panel_type: str,
                                title: str, metric_expr: str,
                                description: str = "") -> Dict[str, Any]:
        dashboard = self.get_dashboard(uid)
        valid_types = {"graph", "stat", "gauge", "table", "timeseries", "heatmap", "logs"}
        if panel_type not in valid_types:
            raise ValueError(f"panel_type='{panel_type}' must be one of {sorted(valid_types)}")
        return dashboard.add_panel(panel_type, title, metric_expr, description)

    # Alert management

    def register_alert(self, name: str, expr: str, severity: str,
                       summary: str, for_duration: str = "5m") -> PrometheusAlert:
        if name in self._alerts:
            raise ValueError(f"Alert '{name}' already registered")
        valid_severities = {"critical", "warning", "info"}
        if severity not in valid_severities:
            raise ValueError(f"severity='{severity}' must be one of {sorted(valid_severities)}")
        alert = PrometheusAlert(
            name=name, expr=expr, severity=severity,
            summary=summary, for_duration=for_duration,
        )
        self._alerts[name] = alert
        return alert

    def fire_alert(self, name: str) -> PrometheusAlert:
        if name not in self._alerts:
            raise KeyError(f"Alert '{name}' not found")
        self._alerts[name].fire()
        return self._alerts[name]

    def resolve_alert(self, name: str) -> PrometheusAlert:
        if name not in self._alerts:
            raise KeyError(f"Alert '{name}' not found")
        self._alerts[name].resolve()
        return self._alerts[name]

    def list_firing_alerts(self) -> List[str]:
        return [name for name, alert in self._alerts.items()
                if alert.state == AlertState.FIRING]

    def get_alert(self, name: str) -> PrometheusAlert:
        if name not in self._alerts:
            raise KeyError(f"Alert '{name}' not found")
        return self._alerts[name]

    # Loki log queries

    def register_loki_query(self, name: str, logql: str) -> str:
        if not logql.strip():
            raise ValueError("LogQL query cannot be empty")
        # Basic LogQL syntax check: must start with a stream selector
        if not re.match(r"^\{", logql.strip()):
            raise ValueError(f"LogQL must start with a stream selector '{{...}}': got '{logql[:50]}'")
        self._loki_queries[name] = logql
        return logql

    def get_loki_query(self, name: str) -> str:
        if name not in self._loki_queries:
            raise KeyError(f"Loki query '{name}' not registered")
        return self._loki_queries[name]

    def list_loki_queries(self) -> List[str]:
        return sorted(self._loki_queries.keys())

    def simulate_log_query(self, name: str, log_lines: List[str]) -> List[str]:
        """Simulate running a Loki query against a list of log lines."""
        query = self.get_loki_query(name)
        # Extract stream selector labels for simple simulation
        match = re.search(r"\{([^}]+)\}", query)
        if not match:
            return log_lines
        selector_str = match.group(1)
        # Filter lines that contain all key=value pairs in the selector
        filters = []
        for part in selector_str.split(","):
            part = part.strip()
            kv = re.match(r'(\w+)\s*=\s*"([^"]+)"', part)
            if kv:
                filters.append(kv.group(2))
        result = []
        for line in log_lines:
            if all(f in line for f in filters):
                result.append(line)
        return result

    # OTEL pipeline management

    def register_otel_pipeline(self, name: str, receivers: List[str],
                                processors: List[str], exporters: List[str]) -> Dict[str, Any]:
        if not receivers:
            raise ValueError("OTEL pipeline must have at least one receiver")
        if not exporters:
            raise ValueError("OTEL pipeline must have at least one exporter")
        pipeline = {
            "name": name,
            "receivers": receivers,
            "processors": processors,
            "exporters": exporters,
            "created_at": datetime.now(timezone.utc).isoformat(),
        }
        self._otel_pipelines.append(pipeline)
        return pipeline

    def list_otel_pipelines(self) -> List[str]:
        return [p["name"] for p in self._otel_pipelines]

    def export_alert_rules_yaml(self) -> str:
        """Generate Prometheus alert rules YAML for all registered alerts."""
        lines = ["groups:", "- name: madison_logic_platform", "  rules:"]
        for alert in self._alerts.values():
            lines += [
                f"  - alert: {alert.name}",
                f"    expr: {alert.expr}",
                f"    for: {alert.for_duration}",
                f"    labels:",
                f"      severity: {alert.severity}",
                f"    annotations:",
                f"      summary: \"{alert.summary}\"",
            ]
        return "\n".join(lines)

    def total_panel_count(self) -> int:
        return sum(d.panel_count() for d in self._dashboards.values())
