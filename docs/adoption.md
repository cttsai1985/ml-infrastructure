# Shared deployment adoption

The intent is one shared service deployment for quant research and the three solution repositories, with this repository owning the reviewed infrastructure definition and operating procedures. Repository ownership and running-deployment ownership are different until an explicit handover is completed.

## Audited running state — 2026-11-08

Read-only Docker labels, image versions, network membership and volume names established:

| Service | Current owner | Version | Client boundary |
|---|---|---|---|
| MLflow | `kaggle-quant-collections` Compose project | 3.18.0 | Host `127.0.0.1:5500`; Docker `mlflow:5000` on `kaggle-quant-collections_ui` |
| PostgreSQL for MLflow | Same quant deployment | 17.11 | Private network only; volume `kaggle-quant-collections_postgres_data` |
| SeaweedFS | Same quant deployment | 4.52 | Private network only; volume `kaggle-quant-collections_seaweed_data`; existing bucket `mlflow` |
| Prefect | Separately managed production deployment | 3.8.1, PostgreSQL 16.13 | Port 4200; outside this repository's operational ownership |

The existing quant MLflow starts without the portable stack's basic-auth option. Do not claim that adopting the client names has retrofitted authentication. No services, images, secrets, old experiments or volumes were changed during this inventory. The portable stack's integration test ran only in disposable, independently named projects.

New experiments were provisioned on the existing MLflow by the solution integration work: `kaggle/iceberg` (ID 5), `kaggle/home-credit` (ID 6), and `kaggle/quest` (ID 7), with artifact locations `mlflow-artifacts:/projects/<project>`. The server still proxies to its original bucket. IDs are observations, not client configuration. The quant-research base experiment was not created, and historical collection experiments were not renamed.

## Running state and direction — 2026-12-07

The intent above, one shared deployment, has not been reached. Instead, each project runs its own copy. Measured with `docker ps` on the P620 on 2026-12-07:

| Service | Copies | Owners |
|---|---|---|
| Prefect | 2 (3.8.6, 3.8.1) | agentic-lightroom, predictive-research |
| MLflow | 2 | kaggle-quant-collections, predictive-research |
| SeaweedFS | 2 (4.52, 4.17) | kaggle-quant-collections, predictive-research |
| PostgreSQL | 3 | one per project above |

Aqua (server-aqua01) runs the Numerai production Prefect separately. The operator named the cause on 2026-12-07: "所以問題在我們所有平台沒couple在一起，不能共用結構" (the problem is that our platforms are not coupled together, so they cannot share structure). Disk caps, monitoring and job logs therefore have no common place to live.

Direction, not yet approved or built. It covers two to three machines.

- **Control plane on aqua**, the always-on host. It runs one Prefect with its database, one MLflow, one SeaweedFS and the monitoring parent.
- **Workers on each machine.** The P620 serves a GPU work pool. Aqua VMs serve CPU pools.
- **Projects are tenants.** Each project gets its own bucket, MLflow experiment and Prefect work pool. Each tenant's quota and work-pool concurrency limit are set in config.
- **Jobs.** A job is submitted as a Prefect flow run, and its logs live in Prefect. Scratch stays in the worker's local Docker volume, and only kept results cross the LAN to SeaweedFS.
- **Monitoring.** One Netdata agent runs per host and streams to one parent. The operator rejected the full Prometheus, Grafana and Loki stack as wasteful ("有點浪費").

Open questions:

- Does aqua's production Prefect become the shared control plane, or does a new one stand beside it? The suggestion is beside it, moving Numerai last.
- What happens to submission when aqua is down?
- How fast are large artifacts over the LAN?
- Does the Prefect Docker worker forward container stdout into the Prefect run logs? This is unverified.

The P620's host facts are in proxmox-serving `docs/hosts/p620.md`.

## Connect a project now

Host clients use `MLFLOW_TRACKING_URI=http://127.0.0.1:5500`. Project containers join the external `kaggle-quant-collections_ui` network and use `MLFLOW_TRACKING_URI=http://mlflow:5000`.

```yaml
services:
  lab:
    environment:
      MLFLOW_TRACKING_URI: http://mlflow:5000
    networks: [mlops]
networks:
  mlops:
    external: true
    name: ${MLOPS_DOCKER_NETWORK:-kaggle-quant-collections_ui}
```

Project overrides may default to the canonical future network `mlops-platform_clients`; set `MLOPS_DOCKER_NETWORK=kaggle-quant-collections_ui` for the existing deployment. `MLOPS_NETWORK_NAME` configures the platform's actual network, whereas `MLOPS_DOCKER_NETWORK` selects an existing network in project clients. Neither clients nor notebooks join the database/storage network.

`host.docker.internal` does not solve access to a service bound exclusively to the host's loopback address. Use the approved Docker client network. On future authenticated services, inject only application credentials at runtime; never hand project clients the database or SeaweedFS credentials.

There is no approved shared Prefect endpoint for these clients yet. Do not silently reuse port 4200 or point the portable Compose file at production volumes. Real model runs can be imported into shared MLflow now; the isolated Prefect fixture proves the platform workflow, not a completed migration of all training schedules.

## Complete the operational handover

1. Agree with the existing service owners which deployment becomes authoritative, including Prefect ownership, endpoint/auth policy, and change windows.
2. Inventory existing projects, experiments, registry models, schedules, backup policy, ports, networks, storage layout and credential distribution without exporting secret values.
3. Make the reviewed configuration in this repository reproduce the existing deployment's names, volume identities, bucket and endpoints before switching operational ownership. Keep adopted overrides separate from portable fresh-install defaults.
4. Back up metadata, credentials and object storage; prove restoration in an isolated project. Test versions and migrations against copies.
5. Plan a reversible cutover, validate real project artifact retrieval and workflow visibility, then retire the old configuration entry point. Existing files and dirty work are not deleted as part of a repository refactor.

Changing Compose project names normally creates new volumes; assigning the old names without a reviewed adoption can target live state. Neither action is performed by this release. Authentication changes and the Prefect version upgrade are separate changes, not implicit side effects of sharing the new repository.
