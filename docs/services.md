# Services (1.3, in development)

A **service** is a set of long-running *replicas* that ComputeMesh keeps
running: model servers, web apps, queue consumers. Jobs are made of tasks that
run once. A replica is started again whenever it exits, until you stop the
service.

```sh
# Two replicas of a web server, each on a free port, checked over HTTP
cmesh service run -n web -r 2 --port --health http:/ -- python3 -m http.server {port}

# A GGUF model served by llama.cpp (llama-server must be on the worker's PATH)
cmesh service run -n llm --runtime llama.cpp --model ./qwen2.5-7b-q4_k_m.gguf -- -c 8192

cmesh service list          # replicas ready, restarts, endpoints
cmesh service stop 2        # kill the replicas; they are not restarted
```

`cmesh service list` prints one row per service:

```
  ID     NAME                 READY  RESTARTS  ENDPOINTS
  1      web                   2/2          1  192.168.1.20:55805 192.168.1.31:55785
  2      llm                   1/1          0  192.168.1.31:55789
```

## How a replica runs

- **Placement and resources** are the same as for tasks. `--cpus`, `--mem`,
  `--gpus`, `--vram` and `--require` all apply, and the reservation lasts as
  long as the replica runs.
- **Ports.** With `--port` the worker picks a free TCP port for each run of
  each replica. The port appears as `{port}` in the command and as `PORT` and
  `CMESH_PORT` in the environment. The replica must listen on that port on
  all addresses. Its endpoint is the worker's address as the coordinator sees
  it, plus the port.
- **Inputs.** `--input` files are placed in the replica's workspace, as for
  tasks. `--model` uses this to ship the model.
- **Restarts.** A replica that exits for any reason is started again: it
  crashed, was killed, finished, failed its health check, or its worker
  disconnected. A replica that ran for 60 s or more restarts after 1 s. Quick
  exits double the wait each time, up to `--max-backoff` (300 s). Services are
  never abandoned, however often a replica fails. The *RESTARTS* column shows
  the total. A restart is counted when it becomes due: at a replica's exit,
  its lost worker, or a coordinator restart. So while a replica waits out its
  backoff, or waits for a worker, the restart it is waiting for is already
  counted, and it stays counted if the service is stopped first. An attempt
  whose process never started (no free port, workspace or inputs, failed
  spawn) is not counted (1.3.0-rc.7 and later workers). A replica starts
  only once its start is on disk, so a crash never hides a restart. A crash or
  a lost worker just after that write can count a start whose process never
  ran. *RESTARTS* is the sum over the service's replicas. It is therefore at
  least the real restarts, at most one ahead of them per replica (one for each
  replica waiting to start again), plus one per such crash (see
  [failure semantics](failure-semantics.md#service-replica-starts-and-restarts-13-services)).
  `cmesh job <id> -o` shows the last exit of each replica.
- **Stopping.** `cmesh service stop` kills every replica's process tree and
  releases its resources.

## Health checks

`--health` takes one of these forms:

| Form | Passes when |
|---|---|
| `http:/path` | `GET /path` on `127.0.0.1:<port>` answers 2xx or 3xx |
| `tcp` | A TCP connection to `127.0.0.1:<port>` succeeds |
| `exec:<command>` | The command exits with code 0. It runs with the replica's environment |

The worker runs the checks, so a check never crosses the network. A
replica's state goes like this:

1. **starting:** it was just started. It is checked every second.
   - Failures don't count for the first `--start-period` seconds (default 60;
     900 for `--runtime`), because a model can take minutes to load.
   - Downloading the input files counts towards it. If the download takes
     longer, the replica is restarted, so allow more time for large files.
2. **ready:** a check passed. The replica is listed as an endpoint and is
   checked every `--health-interval` seconds (default 5).
3. **unhealthy:** a check failed after it was ready. It is removed from the
   endpoints, and comes back when a check passes.
4. After `--health-threshold` failures in a row (default 3), the replica is
   killed and started again.

A service without `--health` counts as ready as soon as it starts.

## Runtimes

| `--runtime` | Command | Health | Status |
|---|---|---|---|
| `llama.cpp` | `llama-server -m model.gguf --host 0.0.0.0 --port {port}` plus your arguments | `http:/health` (503 while loading) | 1.3 |
| `vllm` | | | planned for a later release |
| `mlx` | | | planned for a later release |

ComputeMesh never installs a runtime. At start-up a 1.3 worker looks for
`llama-server`, `vllm` and `mlx_lm.server` on its `PATH` and tags itself
`llama.cpp`, `vllm` or `mlx` for each one it finds. A `--runtime llama.cpp`
service requires the `llama.cpp` tag, so its replicas only go to workers
that can start the server; until one joins, `cmesh service list` shows the
service waiting with `requires tag llama.cpp`. A worker whose server is
elsewhere (not on the worker's `PATH` when it starts) can be tagged by hand
with `cmesh worker --tag llama.cpp`, as long as the replica command can
still find `llama-server`. `cmesh doctor` shows which runtimes a machine has.

## Compatibility

Services need a 1.3 coordinator and 1.3 workers (the `services` feature):
- `cmesh service run` refuses an older coordinator, which would run the
  command once as a plain job.
- Replicas are never placed on older workers. Until a newer worker joins,
  `cmesh service list` shows why the service is waiting.

## Limits in this version

- **Every coordinator restart, worker restart or dropped connection restarts
  the affected replicas**, the same as for tasks. Keeping replicas running
  through these (reattach) is planned for a later release. Until then, plan
  for a short outage whenever the coordinator is upgraded.
- **A replica on a worker that dies abruptly may keep running.** This
  happens, for example, when the worker is killed with SIGKILL on Unix:
  nothing is left to end the replica's process tree, so it keeps serving on
  its old port. The coordinator drops that endpoint as soon as it notices the
  worker is gone, and starts the replica elsewhere, but the old process
  stays until it is stopped by hand or the machine restarts. On Windows the
  kernel closes the replica's Job Object and ends it.
- **There is no load balancer yet** (planned for a later release). Clients pick an
  endpoint from `cmesh service list`.
- **Ports are open to anyone who can reach the worker.** Run services only on
  networks you trust, or bind them behind your own authentication.
- **A port can be taken by another program** in the moment between the worker
  picking it and the replica binding it. The replica then fails and restarts
  on a new port.
- **Health checks run every few seconds at best.** The coordinator applies
  restart waits about every quarter of its heartbeat timeout, so a restart
  can take a few seconds longer than the backoff.
