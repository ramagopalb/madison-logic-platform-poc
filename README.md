# Madison Logic Platform Engineering POC

Proof-of-concept demonstrating Platform Engineering capabilities for the Madison Logic Platform Engineer role.

## Overview

This POC implements five Python classes covering the core technical competencies required by Madison Logic:

| Class | Demonstrates |
|-------|-------------|
| `EKSPlatformManager` | AWS EKS cluster lifecycle, namespace management, Helm releases, node scaling |
| `ServerlessOrchestrator` | AWS Lambda and Fargate serverless workload management with cost estimation |
| `B2BSaaSReliabilityEngine` | SLO tracking, error budget management, and incident lifecycle for B2B SaaS |
| `TerraformModuleRegistry` | IaC module registry with OPA policy validation and plan approval gates |
| `ObservabilityDashboard` | Grafana dashboards, Prometheus alerts, Loki queries, and OTEL pipelines |

## Running Tests

```bash
pip install pytest
pytest test_platform_engine.py -v
```

## Technology Alignment with Madison Logic

- **AWS EKS**: `EKSPlatformManager` — cluster operations, Helm, namespaces, node group scaling
- **Lambda/Fargate serverless**: `ServerlessOrchestrator` — deploy, invoke, cost estimation
- **B2B SaaS reliability**: `B2BSaaSReliabilityEngine` — SLOs, error budgets, incident management
- **Terraform IaC**: `TerraformModuleRegistry` — module registry, OPA policy gates, plan validation
- **Grafana/Loki observability**: `ObservabilityDashboard` — dashboards, alerts, LogQL, OTEL
- **Go/Python**: Core modules implemented in Python; Go-oriented patterns (EKS, serverless)

## Candidate

Ram Gopal Reddy Basireddy — Platform Engineer
[LinkedIn](https://www.linkedin.com/in/ram-ba-29b110261/) | [GitHub](https://github.com/ramagopalb)
