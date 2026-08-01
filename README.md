# SentryGrid

A reliability controller for services on Kubernetes. SentryGrid reads
Kubernetes events, Prometheus SLOs, OpenTelemetry traces and Argo CD release
history, works out which service an incident actually started in and what
kind of incident it is, and applies a bounded fix: scale out, evict a bad
replica, restart a hung cache, or roll back a release. Releases also go out as
canaries that a gate compares against stable before they are promoted.

## What it does

- **Finds the cause, not the loudest symptom.** A failure shows up wherever
  users feel it, usually upstream. Traces say which downstream each failing
  call was waiting on, so SentryGrid follows that blame to where it stops and
  files the incident there.
- **Classifies it.** Saturation (CPU at its limit, consumers behind their
  topic), dependency (callers failing on a downstream, a wedged replica),
  crash loop, or rollout (trouble that started with a new release).
- **Plans the obvious fix, then bounds it.** The planner proposes; a separate
  guard decides. Cooldowns per service and action, a retry budget per
  incident, one action at a time per service, never below a
  PodDisruptionBudget, never scaling down or to zero, never restarting a
  stateful dependency, rollback only to the last release that ran healthy,
  and every action held while more than three incidents are open at once.
- **Has no delete rights.** Pods are removed through the Eviction API, so
  the API server checks the PodDisruptionBudget a second time; nothing else
  can be removed at all.
- **Qualifies releases.** A canary runs beside stable and is compared on
  availability, p99 latency, Kafka lag and CPU per request before it is
  promoted.

## Results

The test bed is twelve services (HTTP services, three Kafka workers, Redis
and Postgres behind them) under steady load. A fault injector running inside
the cluster starts each incident from a fixed seed, and a judge outside the
controller decides recovery from the SLOs and checks every action against
its own timeline of the cluster, until the controller has closed the incident.
For the recovery-time comparison, a scripted on-call runbook handles the first
three incidents of each class in the plan, with SentryGrid switched off, and
its times are set against SentryGrid's on the same incidents.

<!-- results:start -->
| Run | Result |
|---|---|
| `incidents` | 60 injected incidents across 12 services plus Postgres and Redis (crash loop 15, dependency 15, rollout 15, saturation 15); **60 of 60 classified correctly**; **58 of 60 resolved without intervention**; **0 destructive remediations**; recovery mean 1.8 min, p50 2.0, p95 2.8; resolved by class: crash loop 15/15; dependency 13/15; rollout 15/15; saturation 15/15; the API server's audit log holds 74 writes by the controller, 0 of them outside any judged action |
| `recovery-runbook` | a scripted runbook (fixed steps per alert, no correlation) against SentryGrid on the same 12 incidents; runbook recovered 11 of 12; SentryGrid recovered 12 of 12; **mean recovery over the 11 both recovered: runbook 7.0 min, SentryGrid 1.8 min** |
| `releases` | 20 canary releases (15 regressed, 5 good); **15 of 15 regressed releases blocked**; 5 of 5 good releases promoted; blocked by kind: cpu 3/3, crash 2/2, errors 3/3, latency 3/3, slow consumer 3/3, unready 1/1 |

Rendered by `uv run python -m script.readme_numbers` from `evidence/*/summary.json`; CI fails if this table and the evidence disagree.
<!-- results:end -->

## Architecture

```mermaid
flowchart TB
    subgraph SIG[signals]
        K8S[Kubernetes events<br/>and pod status]
        PROM[Prometheus SLOs]
        TEMPO[Tempo traces]
        ARGO[Argo CD history]
    end
    subgraph SG[sentrygrid controller]
        C[collect] --> D[diagnose<br/>blame to the cause, classify]
        D --> P[plan]
        P --> G{guard}
    end
    SIG --> C
    G -->|allowed| A[act: scale, evict,<br/>restart, roll back]
    G -->|refused| L[logged with its reason]
    A --> SHOP[the shop: 12 services,<br/>Kafka, Redis, Postgres]
    A -->|rollback| ARGO

    classDef sig fill:#e8f1fb,stroke:#3b78c3,color:#0b2545
    classDef core fill:#e9f7ef,stroke:#2e8b57,color:#0b3d20
    classDef act fill:#fff4e0,stroke:#d08a00,color:#4a3000
    classDef shop fill:#f2ecfb,stroke:#7a4fc2,color:#2b1452
    class K8S,PROM,TEMPO,ARGO sig
    class C,D,P,G core
    class A,L act
    class SHOP shop
    style SIG fill:#f4f8fd,stroke:#3b78c3
    style SG fill:#f5fbf7,stroke:#2e8b57
```

### Following the blame

```mermaid
flowchart LR
    GW[gateway<br/>p99 high] -->|calls failing| CAT[catalog<br/>availability low]
    CAT -->|calls failing| PR[pricing]
    PR -->|calls timing out| R[(redis)]
    R -.->|no further blame| X[incident filed on redis:<br/>dependency, restart it]

    classDef sym fill:#fde9ec,stroke:#c2405a,color:#4a0f1c
    classDef cause fill:#fff4e0,stroke:#d08a00,color:#4a3000
    class GW,CAT,PR sym
    class R,X cause
```

## Layout

| Path | What it holds |
|---|---|
| `src/sentrygrid/core` | Diagnosis, planning, guards and the release gate: plain functions over plain data, standard library only (checked in CI) |
| `src/sentrygrid/collect.py`, `act.py`, `controller.py` | Reading the cluster, acting on it, and the loop between |
| `src/sentrygrid/qualify.py` | Canary releases through Argo CD, judged by the gate |
| `src/sentrygrid/runbook.py` | A scripted on-call runbook, the baseline for recovery time |
| `src/sentrygrid/chaos` | The fault plan, the injector and the judge |
| `src/sentrygrid/demo` | The twelve demo services and the load generator |
| `deploy/` | Helm charts, the Argo CD Application, monitoring values, Terraform for GKE |
| `evidence/` | Raw results, summaries and manifests |

## Running it

Locally on kind:

```bash
./script/kind_up.sh
kubectl apply -f deploy/argocd/shop.yaml
helm upgrade --install sentrygrid deploy/chart/sentrygrid -n sentrygrid --create-namespace
```

Checks:

```bash
uv sync --all-groups
uv run ruff check . && uv run mypy && uv run pytest
```
