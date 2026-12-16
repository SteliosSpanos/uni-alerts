# Manual break-it experiments

Failures injected by hand on the k3d cluster (`demo`, namespace `uni-alerts`) on 2026-12-16, before they get scripts in `chaos/`. Each entry: what was injected, what Kubernetes did, how to restore, and which signal would catch it.

| # | Injected | Matches scenario |
| - | -------- | ---------------- |
| 1 | Bad image tag on the scraper | 1 |
| 2 | Memory limit too low | 3 |
| 3 | Wrong readiness probe path | 8 |
| 4 | Postgres pod deleted, then Postgres down while the scraper starts | 11-adjacent (database unavailable) |

## 1. Bad image tag

- **Inject:** `kubectl -n uni-alerts set image deploy/scraper scraper=scraper:nope`
- **Observed:** new pod in `ErrImagePull`, then `ImagePullBackOff`. The old pod stayed `1/1`. `rollout status` hung until timeout, `kubectl get deploy` still showed `1/1`.
- **Why:** a rolling update removes the old pod only after the new one is Ready.
- **Restore:** `kubectl -n uni-alerts rollout undo deploy/scraper`
- **Detect with:** pod waiting reason `ImagePullBackOff`, or a Deployment whose `updatedReplicas` stays below `replicas`.

## 2. Memory limit too low

- **Inject:** requests 16Mi, limits 32Mi on the scraper container. A request above the limit (96Mi vs 32Mi) is rejected by the API server, so both must be lowered.
- **Observed:** `OOMKilled`, exit code 137 (128 + SIGKILL), then `CrashLoopBackOff` with growing back-off. The old pod kept running.
- **Restore:** `kubectl apply -f deploy/k8s/scraper-deployment.yaml`
- **Detect with:** `kube_pod_container_status_last_terminated_reason{reason="OOMKilled"}` and a rising restart count.

## 3. Wrong readiness probe path

- **Inject:** readiness `httpGet.path` set to `/nope`.
- **Observed:** new pod `Running` but `0/1`, event `Readiness probe failed: HTTP probe failed with statuscode: 404`. The rollout stalled and the old pod stayed.
- **Why it differs from 1:** the container starts fine, only the probe keeps it out of rotation.
- **Restore:** `kubectl apply -f deploy/k8s/scraper-deployment.yaml`
- **Detect with:** pod not Ready for longer than the rollout should take.

## 4. Postgres down

- **Inject (a):** `kubectl -n uni-alerts delete pod postgres-0`
- **Observed (a):** the StatefulSet recreated the pod in about 10 s. New pod UID, same PVC, 10 rows still present. The scraper never noticed.
- **Inject (b):** `kubectl scale statefulset/postgres --replicas=0`, then `rollout restart deploy/scraper`.
- **Observed (b):** `gaierror: Name or service not known` (the headless Service has no endpoints), `scraper_fetch_total{outcome="error"}` went to 1. The pod stayed `1/1` and `/healthz` returned 200 (see D7). After `scale --replicas=1` the next cycle succeeded, about 5 minutes later, without a restart.
- **Detect with:** `time() - scraper_last_success_timestamp_seconds > 900` and `rate(scraper_fetch_total{outcome="error"}[10m]) > 0`. Kubernetes health checks do not catch this case.
- **Open question:** recovery takes one full interval (300 s). A retry inside the cycle would shorten it.
