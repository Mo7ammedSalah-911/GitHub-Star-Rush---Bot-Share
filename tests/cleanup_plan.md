# Host Cleanup Plan

Cut-off: this verification session's first command was the repository status/Docker check at 2026-12-20.

| Item | Exact path or package | Proof installed by this work | REMOVE / KEEP / ASK |
|---|---|---|---|
| Host Python test packages | pyspark, pytest, pyhive, thrift, requests, py4j | None: the suites ran inside Docker test images | KEEP |
| Host Java or package-manager tools | Java, pip, apt, winget, chocolatey, scoop | No host installation command was run | KEEP |
| Docker images/containers/volumes/networks | Docker-managed resources | Docker services were started and rebuilt for verification | KEEP (owned project runtime resources) |
| Repository caches and generated data | `__pycache__`, `.pytest_cache`, data evidence | Some artifacts may predate or arise from test runs; no proof they were created by this session | ASK |
| `.env` | repository local file | `.env` was already staged as deleted/untracked and `.env.example` is the template | KEEP local; removed from Git index |

No approved host cleanup commands are required: this work installed nothing on the host.
