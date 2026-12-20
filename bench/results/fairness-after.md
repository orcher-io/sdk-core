# Benchmark: fairness-after

- date: `2026-12-20T18:20:56Z`
- docker_cpus: `4`
- docker_memory_bytes: `16868483072`
- engine_env: ``
- engine_image: `orcher-local/engine:turns`
- engine_release: `24.04`
- engine_revision: ``
- host_cpus: `4`
- load_average_at_start: `6.35, 5.18, 4.01`
- os: `linux`
- postgres_image: `postgres:17-alpine`
- sdk_core_revision: `061c894361dbeb4e1ee017d1b645acbc4bd3bddb+changes`
- upstream: `mirror`
- worker: `rust`
- worker_sdk: `sdk-core (this checkout)`

## Workflow workloads

| scenario | success | activations | tasks | RPCs/activation | journal rows read | journal rows/activation | PG blocks/activation | bytes/activation | partial activations | worker CPU µs/activation | allocs/activation |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| fairness-2-tenants | 1 | 8,440 | 6,330 | 1.91 | 50,640 | 6 | 1,245 | 567 | 0.750 | 449 | 371 |

## Two tenants on one queue

| scenario | success | busy p50 ms | busy p99 ms | quiet p50 ms | quiet p99 ms | quiet slowdown | busy task wait p50 ms | quiet task wait p50 ms | busy first activation p50 ms | quiet first activation p50 ms | busy activation gap p50 ms | quiet activation gap p50 ms | quiet run in engine p50 ms | quiet last activation p50 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| fairness-2-tenants | 1 | 18,409 | 33,696 | 2,713 | 3,454 | 19.38 | 21.56 | 20.73 | 16,508 | 1,421 | 323 | 270 | 2,583 | 253 |

## Task-only, idle and heartbeat workloads

(none)

## Postgres by statement class (rows / blocks touched)

- **fairness-2-tenants**: update workflow_executions 13441 / 5950462; select workflow_executions 50141 / 1557644; update task_executions 18990 / 786081; select workflow_execution_journal 50640 / 493382
