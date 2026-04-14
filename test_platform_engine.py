"""
pytest tests for madison-logic-platform-poc platform_engine.py
40-50 tests covering all 5 classes.
"""
import pytest
from datetime import datetime, timezone
from platform_engine import (
    # EKSPlatformManager
    EKSPlatformManager, EKSCluster, NodeGroup, ClusterState,
    # ServerlessOrchestrator
    ServerlessOrchestrator, FunctionRuntime, FunctionState,
    # B2BSaaSReliabilityEngine
    B2BSaaSReliabilityEngine, SLOStatus, IncidentSeverity, IncidentState,
    # TerraformModuleRegistry
    TerraformModuleRegistry, ModuleStatus,
    # ObservabilityDashboard
    ObservabilityDashboard, AlertState,
)


# ===========================================================================
# EKSPlatformManager tests (10 tests)
# ===========================================================================

@pytest.fixture
def eks_mgr():
    return EKSPlatformManager()

@pytest.fixture
def default_ng():
    return NodeGroup(
        name="workers", instance_type="m5.large",
        min_size=2, max_size=10, desired_size=3,
    )

def test_eks_create_cluster(eks_mgr, default_ng):
    cluster = eks_mgr.create_cluster("prod", "eu-west-1", "1.29", [default_ng])
    assert cluster.name == "prod"
    assert cluster.state == ClusterState.ACTIVE
    assert cluster.endpoint is not None

def test_eks_create_cluster_duplicate_raises(eks_mgr, default_ng):
    eks_mgr.create_cluster("prod", "eu-west-1", "1.29", [default_ng])
    with pytest.raises(ValueError, match="already exists"):
        eks_mgr.create_cluster("prod", "eu-west-1", "1.29", [default_ng])

def test_eks_create_cluster_unsupported_version(eks_mgr, default_ng):
    with pytest.raises(ValueError, match="Unsupported"):
        eks_mgr.create_cluster("prod", "eu-west-1", "1.20", [default_ng])

def test_eks_node_group_validation_invalid_range():
    ng = NodeGroup("bad", "m5.large", min_size=5, max_size=3, desired_size=4)
    errors = ng.validate()
    assert any("max_size" in e for e in errors)

def test_eks_node_group_desired_out_of_range():
    ng = NodeGroup("bad", "m5.large", min_size=2, max_size=5, desired_size=10)
    errors = ng.validate()
    assert any("desired_size" in e for e in errors)

def test_eks_create_namespace(eks_mgr, default_ng):
    eks_mgr.create_cluster("prod", "eu-west-1", "1.29", [default_ng])
    ns = eks_mgr.create_namespace("prod", "platform-team")
    assert ns == "platform-team"
    assert "platform-team" in eks_mgr.list_namespaces("prod")

def test_eks_delete_protected_namespace_raises(eks_mgr, default_ng):
    eks_mgr.create_cluster("prod", "eu-west-1", "1.29", [default_ng])
    with pytest.raises(ValueError, match="protected"):
        eks_mgr.delete_namespace("prod", "kube-system")

def test_eks_helm_install_and_upgrade(eks_mgr, default_ng):
    eks_mgr.create_cluster("prod", "eu-west-1", "1.29", [default_ng])
    release = eks_mgr.helm_install("prod", "prometheus", "prometheus-community/kube-prometheus-stack", "default")
    assert release["status"] == "deployed"
    assert release["revision"] == 1
    upgraded = eks_mgr.helm_upgrade("prod", "prometheus", {"retention": "30d"})
    assert upgraded["revision"] == 2

def test_eks_scale_node_group(eks_mgr, default_ng):
    eks_mgr.create_cluster("prod", "eu-west-1", "1.29", [default_ng])
    ng = eks_mgr.scale_node_group("prod", "workers", desired=5)
    assert ng.desired_size == 5

def test_eks_scale_node_group_out_of_range_raises(eks_mgr, default_ng):
    eks_mgr.create_cluster("prod", "eu-west-1", "1.29", [default_ng])
    with pytest.raises(ValueError, match="out of range"):
        eks_mgr.scale_node_group("prod", "workers", desired=20)

def test_eks_cluster_health_score(eks_mgr, default_ng):
    eks_mgr.create_cluster("prod", "eu-west-1", "1.29", [default_ng])
    score = eks_mgr.cluster_health_score("prod")
    assert score == 100

def test_eks_upgrade_cluster(eks_mgr, default_ng):
    eks_mgr.create_cluster("prod", "eu-west-1", "1.28", [default_ng])
    cluster = eks_mgr.upgrade_cluster("prod", "1.29")
    assert cluster.k8s_version == "1.29"

def test_eks_upgrade_cluster_skip_version_raises(eks_mgr, default_ng):
    eks_mgr.create_cluster("prod", "eu-west-1", "1.27", [default_ng])
    with pytest.raises(ValueError, match="skip"):
        eks_mgr.upgrade_cluster("prod", "1.29")

def test_eks_delete_cluster(eks_mgr, default_ng):
    eks_mgr.create_cluster("prod", "eu-west-1", "1.29", [default_ng])
    eks_mgr.delete_cluster("prod")
    assert "prod" not in eks_mgr.list_clusters()

def test_eks_total_nodes(default_ng):
    ng2 = NodeGroup("gpu", "m5.xlarge", min_size=1, max_size=4, desired_size=2)
    cluster = EKSCluster("x", "eu-west-1", "1.29", [default_ng, ng2])
    assert cluster.total_nodes() == 5

def test_eks_get_nonexistent_cluster_raises(eks_mgr):
    with pytest.raises(KeyError):
        eks_mgr.get_cluster("nonexistent")


# ===========================================================================
# ServerlessOrchestrator tests (10 tests)
# ===========================================================================

@pytest.fixture
def orchestrator():
    return ServerlessOrchestrator(region="eu-west-1")

def test_serverless_deploy_function(orchestrator):
    fn = orchestrator.deploy_function(
        "data-ingest", FunctionRuntime.PYTHON_311, "handler.main",
        memory_mb=512, timeout_seconds=60,
    )
    assert fn.name == "data-ingest"
    assert fn.state == FunctionState.ACTIVE
    assert fn.arn is not None

def test_serverless_deploy_function_invalid_memory(orchestrator):
    with pytest.raises(ValueError, match="memory_mb"):
        orchestrator.deploy_function("fn", FunctionRuntime.GO_1_X, "main.handler", memory_mb=50)

def test_serverless_deploy_function_invalid_timeout(orchestrator):
    with pytest.raises(ValueError, match="timeout_seconds"):
        orchestrator.deploy_function("fn", FunctionRuntime.GO_1_X, "main.handler", timeout_seconds=0)

def test_serverless_invoke_function(orchestrator):
    orchestrator.deploy_function("etl", FunctionRuntime.PYTHON_311, "etl.handler")
    result = orchestrator.invoke_function("etl", {"event": "s3"})
    assert result["status_code"] == 200
    assert orchestrator.invocation_count("etl") == 1

def test_serverless_invoke_nonexistent_raises(orchestrator):
    with pytest.raises(KeyError):
        orchestrator.invoke_function("ghost", {})

def test_serverless_update_function_config(orchestrator):
    orchestrator.deploy_function("fn", FunctionRuntime.NODEJS_20, "index.handler")
    fn = orchestrator.update_function_config("fn", memory_mb=1024, environment={"LOG_LEVEL": "DEBUG"})
    assert fn.memory_mb == 1024
    assert fn.environment["LOG_LEVEL"] == "DEBUG"
    assert fn.version == "2"

def test_serverless_fargate_register_and_run(orchestrator):
    task = orchestrator.register_fargate_task(
        "batch-processor", cpu=1024, memory_mb=2048,
        container_image="123456789012.dkr.ecr.eu-west-1.amazonaws.com/batch:latest",
    )
    assert task.task_arn is not None
    run = orchestrator.run_fargate_task("batch-processor")
    assert run["status"] == "RUNNING"

def test_serverless_fargate_invalid_cpu_raises(orchestrator):
    with pytest.raises(ValueError, match="cpu"):
        orchestrator.register_fargate_task("bad", cpu=100, memory_mb=512, container_image="img:latest")

def test_serverless_fargate_stop(orchestrator):
    orchestrator.register_fargate_task("job", cpu=256, memory_mb=512, container_image="img:latest")
    orchestrator.run_fargate_task("job")
    task = orchestrator.stop_fargate_task("job")
    assert task.status == "STOPPED"

def test_serverless_cost_estimate(orchestrator):
    orchestrator.deploy_function("billing", FunctionRuntime.PYTHON_311, "billing.handler",
                                  memory_mb=256, timeout_seconds=10)
    for _ in range(5):
        orchestrator.invoke_function("billing", {})
    cost = orchestrator.cost_estimate_usd("billing")
    assert cost >= 0

def test_serverless_delete_function(orchestrator):
    orchestrator.deploy_function("temp", FunctionRuntime.GO_1_X, "main.handler")
    orchestrator.delete_function("temp")
    assert "temp" not in orchestrator.list_functions()


# ===========================================================================
# B2BSaaSReliabilityEngine tests (10 tests)
# ===========================================================================

@pytest.fixture
def reliability():
    return B2BSaaSReliabilityEngine("madison-logic-platform")

def test_reliability_register_slo(reliability):
    slo = reliability.register_slo("api-availability", 99.9, 24, "availability")
    assert slo.name == "api-availability"
    assert slo.target_percent == 99.9

def test_reliability_slo_invalid_target(reliability):
    with pytest.raises(ValueError):
        reliability.register_slo("bad", 0.0, 24, "availability")

def test_reliability_slo_healthy(reliability):
    reliability.register_slo("api", 99.9, 24, "availability")
    reliability.update_slo_value("api", 99.95)
    assert reliability.get_slo("api").status == SLOStatus.HEALTHY

def test_reliability_slo_breached(reliability):
    reliability.register_slo("api", 99.9, 24, "availability")
    reliability.update_slo_value("api", 98.0)
    assert reliability.get_slo("api").status == SLOStatus.BREACHED
    assert reliability.alert_count() == 1

def test_reliability_error_budget(reliability):
    reliability.register_slo("api", 99.9, 24, "availability")
    reliability.update_slo_value("api", 99.95)
    budget = reliability.get_slo("api").error_budget_remaining_percent
    assert budget > 0

def test_reliability_open_incident(reliability):
    inc = reliability.open_incident("API latency spike", IncidentSeverity.P2, ["api-gateway"])
    assert inc.id.startswith("INC-")
    assert inc.state == IncidentState.OPEN

def test_reliability_resolve_incident(reliability):
    inc = reliability.open_incident("DB connection pool exhausted", IncidentSeverity.P1, ["postgres"])
    reliability.update_incident_state(inc.id, IncidentState.INVESTIGATING)
    resolved = reliability.resolve_incident(inc.id)
    assert resolved.state == IncidentState.RESOLVED
    assert resolved.resolved_at is not None
    assert resolved.duration_seconds is not None

def test_reliability_resolve_incident_twice_raises(reliability):
    inc = reliability.open_incident("test", IncidentSeverity.P4, ["service"])
    reliability.resolve_incident(inc.id)
    with pytest.raises(RuntimeError, match="already resolved"):
        reliability.resolve_incident(inc.id)

def test_reliability_runbook_auto_attach(reliability):
    reliability.register_runbook("latency", ["Check p99", "Scale pods", "Check DB"])
    inc = reliability.open_incident("High latency detected", IncidentSeverity.P2, ["api"])
    assert len(inc.runbook_steps) == 3

def test_reliability_platform_health_summary(reliability):
    reliability.register_slo("api", 99.9, 24, "availability")
    reliability.update_slo_value("api", 99.95)
    summary = reliability.platform_health_summary()
    assert summary["status"] == "HEALTHY"
    assert summary["open_incidents"] == 0

def test_reliability_platform_health_degraded(reliability):
    reliability.register_slo("api", 99.9, 24, "availability")
    reliability.update_slo_value("api", 97.0)
    summary = reliability.platform_health_summary()
    assert summary["status"] == "DEGRADED"


# ===========================================================================
# TerraformModuleRegistry tests (10 tests)
# ===========================================================================

@pytest.fixture
def registry():
    return TerraformModuleRegistry()

@pytest.fixture
def eks_module_vars():
    return {
        "cluster_name": {"type": "string", "required": True},
        "region": {"type": "string", "required": True},
        "node_count": {"type": "number", "required": False, "default": 3},
        "tags": {"type": "map", "required": False, "default": {}},
        "public_access": {"type": "bool", "required": False, "default": False},
    }

def test_registry_register_module(registry, eks_module_vars):
    module = registry.register_module(
        "eks-cluster", "1.0.0", "aws", "EKS cluster module",
        eks_module_vars, ["cluster_endpoint", "cluster_arn"],
    )
    assert module.name == "eks-cluster"
    assert module.status == ModuleStatus.DRAFT

def test_registry_invalid_semver_raises(registry, eks_module_vars):
    with pytest.raises(ValueError, match="semver"):
        registry.register_module("eks", "v1", "aws", "desc", eks_module_vars, [])

def test_registry_publish_module(registry, eks_module_vars):
    registry.register_module("eks", "1.0.0", "aws", "desc", eks_module_vars, [])
    module = registry.publish_module("eks", "1.0.0")
    assert module.status == ModuleStatus.PUBLISHED

def test_registry_deprecate_module(registry, eks_module_vars):
    registry.register_module("eks", "1.0.0", "aws", "desc", eks_module_vars, [])
    registry.deprecate_module("eks", "1.0.0")
    assert registry.get_module("eks", "1.0.0").status == ModuleStatus.DEPRECATED

def test_registry_latest_version(registry, eks_module_vars):
    for v in ["1.0.0", "1.1.0", "2.0.0"]:
        registry.register_module("eks", v, "aws", "desc", eks_module_vars, [])
        registry.publish_module("eks", v)
    assert registry.latest_version("eks") == "2.0.0"

def test_registry_validate_plan_missing_required_input(registry, eks_module_vars):
    registry.register_module("eks", "1.0.0", "aws", "desc", eks_module_vars, [])
    registry.publish_module("eks", "1.0.0")
    plan = registry.validate_plan("eks", "1.0.0", {"region": "eu-west-1"})
    assert plan["plan_status"] == "REJECTED"
    assert any("cluster_name" in e for e in plan["input_errors"])

def test_registry_validate_plan_opa_require_tags(registry, eks_module_vars):
    registry.register_module(
        "eks", "1.0.0", "aws", "desc", eks_module_vars, [],
        opa_policies=["require-tags"],
    )
    registry.publish_module("eks", "1.0.0")
    plan = registry.validate_plan("eks", "1.0.0", {
        "cluster_name": "prod", "region": "eu-west-1",
        "tags": {"Environment": "prod"},  # missing Team and CostCenter
    })
    assert plan["opa_check"] == "FAIL"
    assert registry.total_policy_violations() > 0

def test_registry_validate_plan_opa_no_public_access(registry, eks_module_vars):
    registry.register_module(
        "eks", "1.0.0", "aws", "desc", eks_module_vars, [],
        opa_policies=["no-public-access"],
    )
    registry.publish_module("eks", "1.0.0")
    plan = registry.validate_plan("eks", "1.0.0", {
        "cluster_name": "prod", "region": "eu-west-1", "public_access": True,
    })
    assert plan["opa_check"] == "FAIL"

def test_registry_validate_plan_opa_approved_regions(registry, eks_module_vars):
    registry.register_module(
        "eks", "1.0.0", "aws", "desc", eks_module_vars, [],
        opa_policies=["approved-regions"],
    )
    registry.publish_module("eks", "1.0.0")
    plan = registry.validate_plan("eks", "1.0.0", {
        "cluster_name": "prod", "region": "ap-northeast-1",
    })
    assert plan["opa_check"] == "FAIL"

def test_registry_plan_history_count(registry, eks_module_vars):
    registry.register_module("eks", "1.0.0", "aws", "desc", eks_module_vars, [])
    registry.publish_module("eks", "1.0.0")
    for _ in range(3):
        registry.validate_plan("eks", "1.0.0", {"cluster_name": "x", "region": "eu-west-1"})
    assert registry.plan_history_count() == 3

def test_registry_plan_unpublished_module_raises(registry, eks_module_vars):
    registry.register_module("eks", "1.0.0", "aws", "desc", eks_module_vars, [])
    with pytest.raises(RuntimeError, match="not published"):
        registry.validate_plan("eks", "1.0.0", {"cluster_name": "x", "region": "eu-west-1"})


# ===========================================================================
# ObservabilityDashboard tests (10 tests)
# ===========================================================================

@pytest.fixture
def observability():
    return ObservabilityDashboard("madison-logic-observability")

def test_obs_create_dashboard(observability):
    dashboard = observability.create_dashboard(
        "platform-overview", "Platform Overview", "Prometheus",
        tags=["platform", "sre"], refresh_interval="30s",
    )
    assert dashboard.uid == "platform-overview"
    assert "platform-overview" in observability.list_dashboards()

def test_obs_create_dashboard_duplicate_raises(observability):
    observability.create_dashboard("uid1", "Title", "Prometheus")
    with pytest.raises(ValueError, match="already exists"):
        observability.create_dashboard("uid1", "Title2", "Prometheus")

def test_obs_add_panel_timeseries(observability):
    observability.create_dashboard("dash1", "Test", "Prometheus")
    panel = observability.add_panel_to_dashboard(
        "dash1", "timeseries", "Request Rate",
        "rate(http_requests_total[5m])",
    )
    assert panel["type"] == "timeseries"
    assert panel["id"] == 1

def test_obs_add_panel_invalid_type_raises(observability):
    observability.create_dashboard("dash1", "Test", "Prometheus")
    with pytest.raises(ValueError, match="panel_type"):
        observability.add_panel_to_dashboard("dash1", "barchart", "Title", "expr")

def test_obs_total_panel_count(observability):
    observability.create_dashboard("d1", "D1", "Prometheus")
    observability.create_dashboard("d2", "D2", "Prometheus")
    observability.add_panel_to_dashboard("d1", "stat", "Uptime", "up")
    observability.add_panel_to_dashboard("d1", "gauge", "CPU", "cpu_usage")
    observability.add_panel_to_dashboard("d2", "table", "Errors", "error_rate")
    assert observability.total_panel_count() == 3

def test_obs_register_and_fire_alert(observability):
    alert = observability.register_alert(
        "HighErrorRate",
        "rate(http_errors_total[5m]) > 0.05",
        "critical",
        "HTTP error rate exceeded 5%",
    )
    assert alert.state == AlertState.OK
    fired = observability.fire_alert("HighErrorRate")
    assert fired.state == AlertState.FIRING
    assert fired.fired_at is not None
    assert "HighErrorRate" in observability.list_firing_alerts()

def test_obs_resolve_alert(observability):
    observability.register_alert("HighLatency", "p99 > 500", "warning", "p99 latency high")
    observability.fire_alert("HighLatency")
    resolved = observability.resolve_alert("HighLatency")
    assert resolved.state == AlertState.RESOLVED
    assert "HighLatency" not in observability.list_firing_alerts()

def test_obs_register_alert_invalid_severity(observability):
    with pytest.raises(ValueError, match="severity"):
        observability.register_alert("Alert", "expr", "urgent", "summary")

def test_obs_loki_query_registration_and_simulation(observability):
    logql = '{app="api-server", env="production"} |= "ERROR"'
    observability.register_loki_query("api-errors", logql)
    assert observability.get_loki_query("api-errors") == logql
    logs = [
        'app="api-server" env="production" level=ERROR msg="Timeout"',
        'app="api-server" env="production" level=INFO msg="Request OK"',
        'app="worker" env="production" level=ERROR msg="Queue failure"',
    ]
    results = observability.simulate_log_query("api-errors", logs)
    assert all('api-server' in r for r in results)

def test_obs_loki_query_invalid_logql_raises(observability):
    with pytest.raises(ValueError, match="stream selector"):
        observability.register_loki_query("bad", "app = api | json")

def test_obs_export_alert_rules_yaml(observability):
    observability.register_alert(
        "EKSNodeNotReady", "kube_node_status_condition{condition='Ready'} == 0",
        "critical", "EKS node not ready",
    )
    yaml_str = observability.export_alert_rules_yaml()
    assert "EKSNodeNotReady" in yaml_str
    assert "severity: critical" in yaml_str

def test_obs_otel_pipeline(observability):
    pipeline = observability.register_otel_pipeline(
        "traces", receivers=["otlp"], processors=["batch"], exporters=["tempo"],
    )
    assert pipeline["name"] == "traces"
    assert "traces" in observability.list_otel_pipelines()

def test_obs_otel_pipeline_no_receivers_raises(observability):
    with pytest.raises(ValueError, match="receiver"):
        observability.register_otel_pipeline("bad", receivers=[], processors=[], exporters=["tempo"])

def test_obs_delete_dashboard(observability):
    observability.create_dashboard("del-me", "Delete me", "Loki")
    observability.delete_dashboard("del-me")
    assert "del-me" not in observability.list_dashboards()

def test_obs_get_nonexistent_alert_raises(observability):
    with pytest.raises(KeyError):
        observability.get_alert("ghost")
