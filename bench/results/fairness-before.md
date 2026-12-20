# Benchmark: fairness-before

- date: `2026-12-20T18:20:11Z`
- docker_cpus: `4`
- docker_memory_bytes: `16868483072`
- engine_env: ``
- engine_image: `orcher-local/engine:main-1fc8b94`
- engine_release: `main`
- engine_revision: `1fc8b94`
- host_cpus: `4`
- load_average_at_start: `4.46, 4.69, 3.80`
- os: `linux`
- postgres_image: `postgres:17-alpine`
- sdk_core_revision: `061c894361dbeb4e1ee017d1b645acbc4bd3bddb+changes`
- upstream: `mirror`
- worker: `rust`
- worker_sdk: `sdk-core (this checkout)`

## Workflow workloads

| scenario | success | activations | tasks | RPCs/activation | journal rows read | journal rows/activation | PG blocks/activation | bytes/activation | partial activations | worker CPU µs/activation | allocs/activation |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| fairness-2-tenants | 1 | 8,440 | 6,330 | 1.91 | 50,640 | 6 | 1,554 | 567 | 0.750 | 415 | 371 |

## Two tenants on one queue

| scenario | success | busy p50 ms | busy p99 ms | quiet p50 ms | quiet p99 ms | quiet slowdown | busy task wait p50 ms | quiet task wait p50 ms | busy first activation p50 ms | quiet first activation p50 ms | busy activation gap p50 ms | quiet activation gap p50 ms | quiet run in engine p50 ms | quiet last activation p50 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| fairness-2-tenants | 1 | 17,220 | 32,319 | 30,179 | 31,944 | 236 | 21.10 | 20.95 | 15,421 | 28,635 | 298 | 291 | 29,829 | 210 |

## Task-only, idle and heartbeat workloads

(none)

## Postgres by statement class (rows / blocks touched)

- **fairness-2-tenants**: select workflow_executions 50558 / 8071574; insert task_executions 6330 / 887867; select task_executions 12660 / 828785; update task_executions 18990 / 794739
