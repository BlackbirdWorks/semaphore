# Deploy on Kubernetes

The relay keeps everything in memory and reads its flags from your bucket and database, so it needs no volume. Run it as a
`Deployment` with any number of replicas. The example below uses Amazon EKS, with the flag files in S3 and the segments in
Valkey (ElastiCache). Nothing in it is specific to EKS except the way the pod gets its AWS identity.

## What runs where

| Port | Listener | Serves |
|---|---|---|
| `1031` | `api` (`main`) | The client APIs (OFREP and the others the SDKs call), the probes `/livez`, `/readyz`, `/startupz` and `/health` |
| `1032` | `ops` | The same probes, plus `/info`, `/metrics` and the admin API. Off unless you define the listener |

- Put only port `1031` in the `Service`. The `ops` listener holds the admin API: keep it inside the cluster, for Prometheus
  and for people who run `kubectl port-forward`.
- The container image runs as user `65532` (non-root), listens on `1031` by default and has no shell and no `curl`. Use HTTP
  probes, not `exec` probes. See [install](install.md).

## The example

Objects: a `ConfigMap` with the bootstrap file, a `ServiceAccount` for the AWS role, a `Deployment` and a `Service`. The two secrets come from a `Secret` that you create.
The bootstrap file first, on its own:

```yaml
version: 2
connections:
  flags-bucket:
    type: s3
    region: us-east-1
    bucket: acme-flags
  audiences:
    type: valkey
    addresses: ["<valkey-endpoint>:6379"]
    username: semaphore
    password: {fromEnv: VALKEY_PASSWORD}
    tls: {enable: true}
flagSets:
  pollInterval: 30s
  sources:
    - {connection: flags-bucket, prefix: flagsets/}
auth:
  adminKeys:
    - {fromEnv: SEMAPHORE_ADMIN_KEY}
server:
  listeners:
    - {name: main, address: ":1031"}
    - {name: ops, address: ":1032", role: ops}
  shutdown:
    drainDelay: 10s
    timeout: 15s
```

- `region` is required: the relay never reads it from the environment.
- The S3 connection has no `credentials`: the default `chain` uses the identity of the pod, see [S3 and IAM](#s3-and-iam).
- The flag set file lives in the bucket, under `flagsets/`, next to your flag files. It holds the API key of the flag set and
  names the flag and segments files (shown below). The segments file names the `audiences` connection, see
  [dynamic segments](../configure-flags/segments-dynamic.md).
- `<valkey-endpoint>` is the endpoint of your cluster. `<your-api-key>`, `<admin-key>` and `<valkey-password>` are placeholders:
  use your own values.
- The API key is in the bucket, not in the ConfigMap: keep the bucket private and encrypted.

The flag set file, `flagsets/shop.yaml` in the bucket:

```yaml
apiKeys: [<your-api-key>]
flags:
  - key: flags/checkout.yaml
segments:
  - key: segments/audiences.yaml
```

The manifests:

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: semaphore-bootstrap
data:
  bootstrap.yaml: |
    version: 2
    connections:
      flags-bucket:
        type: s3
        region: us-east-1
        bucket: acme-flags
      audiences:
        type: valkey
        addresses: ["<valkey-endpoint>:6379"]
        username: semaphore
        password: {fromEnv: VALKEY_PASSWORD}
        tls: {enable: true}
    flagSets:
      pollInterval: 30s
      sources:
        - {connection: flags-bucket, prefix: flagsets/}
    auth:
      adminKeys:
        - {fromEnv: SEMAPHORE_ADMIN_KEY}
    server:
      listeners:
        - {name: main, address: ":1031"}
        - {name: ops, address: ":1032", role: ops}
      shutdown:
        drainDelay: 10s
        timeout: 15s
---
apiVersion: v1
kind: ServiceAccount
metadata:
  name: semaphore
  annotations:
    eks.amazonaws.com/role-arn: arn:aws:iam::<account-id>:role/semaphore-flags-reader
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: semaphore
spec:
  replicas: 2
  selector:
    matchLabels: {app: semaphore}
  template:
    metadata:
      labels: {app: semaphore}
    spec:
      serviceAccountName: semaphore
      terminationGracePeriodSeconds: 60
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        runAsGroup: 65532
        seccompProfile: {type: RuntimeDefault}
      containers:
        - name: semaphore
          image: ghcr.io/blackbirdworks/semaphore:v<version>
          args: ["--config=/etc/semaphore/bootstrap.yaml"]
          ports:
            - {name: api, containerPort: 1031}
            - {name: ops, containerPort: 1032}
          env:
            - name: SEMAPHORE_ADMIN_KEY
              valueFrom:
                secretKeyRef: {name: semaphore-auth, key: admin-key}
            - name: VALKEY_PASSWORD
              valueFrom:
                secretKeyRef: {name: semaphore-auth, key: valkey-password}
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities: {drop: ["ALL"]}
          startupProbe:
            httpGet: {path: /startupz, port: api}
            periodSeconds: 2
            failureThreshold: 60
          readinessProbe:
            httpGet: {path: /readyz, port: api}
            periodSeconds: 5
          livenessProbe:
            httpGet: {path: /livez, port: api}
            periodSeconds: 10
          resources:
            requests: {cpu: 100m, memory: 128Mi}
            limits: {memory: 256Mi}
          volumeMounts:
            - {name: bootstrap, mountPath: /etc/semaphore, readOnly: true}
      volumes:
        - name: bootstrap
          configMap: {name: semaphore-bootstrap}
---
apiVersion: v1
kind: Service
metadata:
  name: semaphore
spec:
  selector: {app: semaphore}
  ports:
    - {name: api, port: 80, targetPort: api}
```

## Memory and GC

The Go runtime reads two environment variables at start. The relay sets neither, so set them in the container.

| Variable | Meaning |
|---|---|
| `GOGC` | Percent of growth over the live data that starts a collection. Default `100`. `off` stops collections |
| `GOMEMLIMIT` | Soft limit for all Go memory, such as `200MiB`. The collector works harder as the process nears it |

Without `GOMEMLIMIT` the runtime does not know the limit of the container. For a pod with `limits: {memory: 256Mi}` a
start is `GOGC=200` and `GOMEMLIMIT=200MiB`: about 80 percent of the limit, and the rest for stacks, buffers and the
runtime. A higher `GOGC` runs fewer collections: in one test at a high request rate it cut them from 173 to 94 for a
million requests and the time of a request by about 7 percent. The gain is small, and it shows for a small heap and a
high rate.

```yaml
          env:
            - {name: GOGC, value: "200"}
            - {name: GOMEMLIMIT, value: "200MiB"}
```

A limit below the live heap of your flags makes the collector run almost all the time and the relay slow. Keep the limit
well above the live heap and below the container limit. Measure the memory metrics before you lower it.

Create the secret with your own values, then apply the manifests:

```shell
kubectl create secret generic semaphore-auth \
  --from-literal=admin-key='<admin-key>' \
  --from-literal=valkey-password='<valkey-password>'
kubectl apply -f semaphore.yaml
```

Clients in the cluster use `http://semaphore` as the base URL, with the key of the flag set as in [OFREP](../openfeature/ofrep.md).
`requests` and `limits` are a starting point, not a measured figure: set them from what you see in your cluster.

## Probes

| Probe | Path | Meaning |
|---|---|---|
| Startup | `/startupz` | 200 once the bootstrap file is applied. It does not wait for a source. 503 `waiting-for-connections` while a `startup: wait` connection is awaited |
| Readiness | `/readyz` | 200 when every flag source has been read once. 503 `waiting-for-flag-sets` while a source has not answered yet, 503 `flag-source-unread` when a source failed its first read, 503 `shutting-down` after `SIGTERM` |
| Liveness | `/livez` | 200 while the process serves. It never depends on a source. The one exception is a `startup: wait` connection that has not answered yet: 503 `waiting-for-connections` |

- Use `/readyz`, not `/startupz`, to hold traffic back until the first load.
- The three probes by state:

  | State | `/startupz` | `/readyz` | `/livez` |
  |---|---|---|---|
  | Starting | 503, then 200 | 503 | 200 |
  | Waiting for a `startup: wait` connection | 503 | 503 | 503 |
  | Ready | 200 | 200 | 200 |
  | Draining | 200 | 503 | 200 |

- A segment store that needs time to become routeable (a Valkey Global Datastore): set `startup: wait` on its
  connection. The pod is ready and live only after the store answered. When it does not answer inside `startTimeout`, the
  relay exits with status 1 and Kubernetes restarts the pod. See [probes](probes-and-metrics.md).
- While a `startup: wait` connection is awaited, `/livez` answers 503.
  - Without a `startupProbe` that covers the wait, Kubernetes restarts the pod before `startTimeout` ends.
  - The manifest above has one, on `/startupz`, which answers 503 during the wait.
  - Make `periodSeconds` times `failureThreshold` more than `startTimeout` plus a margin:

  ```yaml
  startupProbe:
    httpGet: {path: /startupz, port: api}
    periodSeconds: 2
    failureThreshold: 40   # 80 s, for startTimeout: 60s plus a margin
  ```
- During the wait the relay already answers evaluation requests (the listener is up); the load balancer keeps traffic away because `/readyz` is 503.
- The pod does not become ready until every flag source has been read once. A source that fails its first read (a wrong
  bucket name, access denied, the bucket unreachable) keeps `/readyz` at 503 `flag-source-unread`. The usual cause is IAM.
  - The log has one `ERROR` line, `a flag source cannot be read and has never been read`, with the source and the cause.
  - A source counts as read once anything of it was read, or restored from `cacheDir`; the reason is `flag-source-unread` as soon as one source failed, also while others still wait.
  - If the source is still unread after `startTimeout` (default `60s`), the relay exits with status 1 and the same cause
    in the log. A first load that is slower than `startTimeout` exits too: raise `startTimeout` for a very large first load. Kubernetes restarts it, and `kubectl logs --previous` shows the reason.
  - The flag sets of the sources that did load are served meanwhile.
- Once ready, the pod stays ready through a source outage and serves the last good flags.
- A restart does not fix a source outage, so liveness stays on `/livez`.

See [probes and metrics](probes-and-metrics.md) for the states.

## Stop without dropping requests

On `SIGTERM` the relay answers `/readyz` with 503, which takes the pod out of the `Service`, and keeps serving for
`server.shutdown.drainDelay` (default `0s`, up to `10m`; the variable `SEMAPHORE_SHUTDOWN_DRAIN_DELAY` sets it too). Set it to
the time your load balancer needs to stop sending traffic: `10s` in the example. During the delay the relay refuses new
change streams and closes the open ones one by one, so their clients reconnect to other replicas at different moments.
Then the requests in flight finish, and the exporters send what they hold. A second `SIGTERM` stops the relay at once. See [run, reload and stop](run-reload-stop.md).

Set `terminationGracePeriodSeconds` above the longest shutdown:

```text
drainDelay + shutdown.timeout + longest exporter drainTimeout + 3 s (OpenTelemetry flush)
```

| Setting | Default | Example |
|---|---|---|
| `server.shutdown.drainDelay` | `0s` | `10s` |
| `server.shutdown.timeout` | `15s` | `15s` |
| longest exporter or notifier `drainTimeout` | `10s` | `10s` |
| OpenTelemetry flush | `3s`, fixed | `3s` |
| Longest shutdown | 28 s | 38 s |

The example sets `terminationGracePeriodSeconds: 60`, which leaves 22 seconds of margin. If you set a longer `drainTimeout`
on an exporter, add the difference. When Kubernetes sends `SIGKILL` first, the exporter loses what it held.

## Flags without a disk

- Without a `cacheDir` the relay writes nothing to disk, so `readOnlyRootFilesystem: true` works and no volume is needed.
- A `cacheDir` is optional. With one, a restarted pod serves the saved flags at once, before the first read of S3 ends. It
  needs a writable volume (an `emptyDir` is lost when the pod is replaced). Leave it out unless the start must not wait for the bucket.

## Secrets

A secret in the bootstrap file is a reference, never the value: `{fromEnv: NAME}` reads an environment variable and
`{fromFile: /path}` reads a mounted file. Put the value in a Kubernetes `Secret` and give it to the pod either way, as in
the example (both as variables here; for a mounted Secret volume use `fromFile`). A reference to a missing variable or file stops
the start, and the error names the key, not the value. See [the bootstrap file](bootstrap-config.md#secrets).

## S3 and IAM

The relay uses the AWS SDK default credential chain, so IRSA (the `eks.amazonaws.com/role-arn` annotation above) and
EKS Pod Identity work as for any AWS SDK client. No access key is stored anywhere. To name the role and token file
yourself, use `credentials: {type: webIdentity, roleArn: ..., tokenFile: ...}`.

The relay only reads. The role needs two actions, which come from the calls the S3 source makes (`ListObjectsV2` and `GetObject`):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {"Effect": "Allow", "Action": "s3:ListBucket", "Resource": "arn:aws:s3:::acme-flags"},
    {"Effect": "Allow", "Action": "s3:GetObject", "Resource": "arn:aws:s3:::acme-flags/*"}
  ]
}
```

`HeadObject` needs `s3:GetObject` too. The relay lists only the prefix of the source (`flagsets/` in the example) and reads
the flag and segments files by key. For a smaller grant, add `"Condition": {"StringLike": {"s3:prefix": ["flagsets/*"]}}`
to the `s3:ListBucket` statement and limit `s3:GetObject` to `acme-flags/flagsets/*`, `acme-flags/flags/*` and
`acme-flags/segments/*`. See
[AWS S3](../integrations/retrievers/aws-s3.md).

## Valkey on ElastiCache

- Turn on `tls.enable: true` when the cluster has in-transit encryption.
- Give the relay a user with the read commands of the [Valkey page](../integrations/retrievers/valkey.md) and put its password in the
  Secret. The relay only reads.
- The pods must reach the cluster on its port: allow it in the security group of the cluster.

## Replicas

- The relay is stateless: run as many replicas as you need. Each replica holds all the flags it serves in memory.
- Every replica does its own work against your stores: it reads the S3 prefixes at each `flagSets.pollInterval`
  (default `60s`; `30s` in the example), keeps its own Valkey connection and holds its own change streams
  (`server.streams.maxConnections`, default `10000`).
- More replicas mean more S3 reads, not more correctness. Cap them with `maxRequestsPerSecond` on the connection if needed.
- A `PodDisruptionBudget` and a topology spread rule keep one node loss from taking every replica away.

## What was tested

- The bootstrap file loads: `TestDocumentedBootstrapFilesLoad` parses it with the validation of the relay.
- The relay ran with this bootstrap file, the flag set file above, an S3 emulator and a TLS Valkey. The only change was
  `endpoint` on the S3 connection. The probes, the two ports, the read-only container as user `65532` and the shutdown
  (10.05 s with `drainDelay: 10s` and nothing in flight) behaved as this page says.

Next: [probes and metrics](probes-and-metrics.md) and [security](security.md).
