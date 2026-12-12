# Flag sets from a Kubernetes ConfigMap

The relay can read its flag set files and flag files from the data keys of one Kubernetes ConfigMap. Use a connection
of type `kubernetesConfigMap`. How the relay serves the flags is the same as for S3: see
[flag sets from your buckets](flag-sources.md). The connection can also be the source of `flags.sources`. The Go module
retriever and the `evaluate` command are another thing: see
[the Kubernetes ConfigMap retriever](../integrations/retrievers/kubernetes-configmap.md).

- You change a flag set by changing the ConfigMap (`kubectl apply`). No restart.
- The relay asks the API server for the ConfigMap at every poll (`flagSets.pollInterval`), and it also watches the
  ConfigMap: a change reaches the relay at once, not at the next poll. The poll stays the safety net, see
  [The watch](#the-watch).
- A new flag set also needs a `key` line in `flagSets.sources`, then `SIGHUP`: adding the data key does not select it.
- Removing a flag set needs its `key` line removed, then `SIGHUP`: a data key that is gone is a problem of the moment,
  and the flag set keeps its last flags.
- A ConfigMap cannot be listed here, so you name each flag set file: the source has a `key`, never a `prefix`.
- A data key that did not change is never loaded twice, even when another key of the same ConfigMap changed.
- Nothing is kept on disk, unless you set the optional [cache directory](flag-sources.md#cache-directory). A restart
  reads the ConfigMap again.

## Example

A ConfigMap with one flag set file and its flag file. The data keys are flat names: Kubernetes allows letters, digits,
`-`, `_` and `.` in a key, and no `/`.

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: flag-sets
  namespace: flags
data:
  flagset-checkout.yaml: |
    apiKeys: [<your-api-key>]
    flags:
      - key: flags-checkout.yaml                # a data key of the same ConfigMap
  flags-checkout.yaml: |
    new-checkout:
      variations:
        enabled: true
        disabled: false
      defaultRule:
        variation: disabled
```

The relay, running in a pod of the cluster:

```yaml
version: 2
connections:
  cm:
    type: kubernetesConfigMap
    namespace: flags                            # the namespace of the ConfigMap
    configMap: flag-sets                        # the name of the ConfigMap
    maxRequestsPerSecond: 5                     # optional
flagSets:
  pollInterval: 30s
  sources:
    - {connection: cm, key: flagset-checkout.yaml}
```

A `key` cannot contain `..`. The `key` of a flag set source ends in `.yaml`, `.yml` or `.json`: the format is taken from the extension, and a `key`
without one, such as `flags`, is refused. Rename the data key.

## Permissions

The relay sends two kinds of request. Each poll is `GET /api/v1/namespaces/<namespace>/configmaps/<name>`; the watch is
`GET /api/v1/namespaces/<namespace>/configmaps?watch=true&fieldSelector=metadata.name=<name>`. It needs the verbs `get`
and `watch` on that one ConfigMap, and nothing else:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: read-flag-sets
  namespace: flags
rules:
  - apiGroups: [""]
    resources: ["configmaps"]
    resourceNames: ["flag-sets"]                # only this ConfigMap
    verbs: ["get", "watch"]                     # "watch" only when the watch is on
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: read-flag-sets
  namespace: flags
subjects:
  - kind: ServiceAccount
    name: semaphore
    namespace: relay
roleRef:
  kind: Role
  name: read-flag-sets
  apiGroup: rbac.authorization.k8s.io
```

- The relay never lists ConfigMaps: do not grant `list`. With `watch: false` grant `get` alone.
- A role with `get` and no `watch` works: the watch is refused (`403`), the relay says so once and polls, see
  [The watch](#the-watch).
- Verified against a real API server (k3s v1.36.6, in the integration tests): the Role and the binding above are
  accepted as written, `get` and `watch` with `resourceNames` and no `list` are enough for the poll and the watch, and a
  role with `get` only is refused the watch with `403` and still reads. Verified earlier with that token: a `list`,
  another ConfigMap and another namespace are `403`.

## The watch

A watch on the ConfigMap tells the relay of a change at once. It is a hint, never the source of the flags:

- The watch carries no flags. A change makes the relay read the ConfigMap again, at once, as a poll does, so what is
  served is always the newest state of the ConfigMap. An event that arrives late, twice or out of order cannot put an
  older state in place: an event that is not newer than what the last read holds does nothing.
- The poll goes on at `flagSets.pollInterval`. If the watch is down, a change reaches the relay at the next poll.
- One stream for the one ConfigMap (the field selector `metadata.name`). It resumes from the version of the last event
  or bookmark, so a change is not missed across a reconnect. When the API server says the version is too old (`410`),
  the relay starts again from the current state. Streams are closed by the server after five to ten minutes and opened
  again at once.
- Turn it off with `watch: false` on the connection. It is on by default.
- A deleted ConfigMap, or a deleted data key, never takes the flags with it: they stay served from memory, as for every
  flag set file that a `key` names. The event starts a pass at once, and the pass shows the problem; the watch changes
  nothing about what a missing object does (see [What the relay does with an answer](#what-the-relay-does-with-an-answer)).
  A failed watch, a `403` and an API server that is down remove nothing either.
- The watch does not count against `maxRequestsPerSecond`: it is one long request.
- A change asks the change source for a pass of every flag source, not only of this ConfigMap's (the change source has
  no per-connection nudge yet). A ConfigMap that changes often (any key bumps its version) therefore costs extra passes
  on your other sources; set `watch: false` there.
- A source whose last pass failed (it waits before its next try) is woken by a change too, at most once in a second, and
  a flag file that was missing is looked for again at once. A pass that fails again makes the wait longer, as before,
  and the time between two such wake-ups doubles with each failed one in a row (up to the longest wait after a failure)
  and is a second again after a pass that works.
- The watch runs for every `kubernetesConfigMap` connection with `watch` on, also one that no flag set names yet.
- Newest wins on the reads too: a read that answers an older `resourceVersion` of the same ConfigMap (same `uid`) than the
  last one applied is refused (a retryable failure, the last good state is kept, counted as `staleReads` in `/info`).
  Another `uid` (the ConfigMap was deleted and made again) is always new. If three reads in a row say the older version,
  the cluster really went back (a restored etcd): the relay applies it and writes one warning.
- A connection that dies without a close (a half-open connection) is noticed by the TCP keepalive of the relay (15 s probes)
  within a few minutes, and the watch connects again; the poll covers the gap. A kubeconfig client also gets the HTTP/2
  health check of client-go.
- It is traced: each stream is a background span (`flagsource kubernetes watch`) with the request as its client span.
  No query, token or ConfigMap content is in a span or a log line.

| What happens | What the relay does |
|---|---|
| The server closes the stream, or the connection breaks after events | Opens a stream again after about a second, from the last version |
| `410 Gone`, or an error event for an old version | Starts again from the current state, which is told as one change |
| Any other error event (`500`, `504`, `404`), or a stream that cannot be opened | A failure: the pause grows (1 s, 2 s, 4 s, up to a minute), one warning, state `retrying`. After three failed streams in a row the next one starts at the current state, so a version that the server never reaches (a restored etcd, a `504` "too large resource version") is given up |
| `403` or `401` for the watch | One warning in the log, state `polling-only` in `/info`, a new try every five minutes (in case the role is fixed), the polls go on. No error loop |
| The API server is down, a network error, `5xx` | One warning, state `retrying` in `/info`, a new try after 1 s, 2 s, 4 s, up to a minute, with jitter; the polls go on |
| The ConfigMap is deleted | The change is read at once. The ConfigMap is the container of every key, so this is a failure of the source: the flags stay served, `the pass failed` is logged once, `/info` shows the problem, and it ends when the ConfigMap is back |
| A data key is deleted | The change is read at once. The ConfigMap is there, so the flag set file of that key is a problem of its own (`the object does not exist; the last version is kept`): the flags stay served, shown in `/info`, until the `key` line is removed or the key is back |
| The relay stops | The stream is closed with the run; nothing is left running |

`/info` shows each `kubernetesConfigMap` connection under `kubernetesWatches`: the connection, its `state` (`off` for
`watch: false`, `starting`, `watching`, `retrying`, `polling-only`, `stopped`), the `reason` (`forbidden`, `unauthorized`,
`unavailable`), the time of the last change of state (`since`), the counts of `events` (changes that asked for a pass),
`streams` (streams opened) and `staleReads`, and `insecureTls` (true when the kubeconfig file turns the certificate check
off). A watch that
does not work never makes the relay not ready.

The log lines of client-go (it logs through `klog`) go through the logger of the relay, at its level: the default level
shows its warnings and errors, the `debug` level shows more.

## How the relay reaches the cluster

There are three ways. The connection uses the first that its settings name.

- **A kubeconfig file** (`kubeconfig`), for a relay outside the cluster, on a laptop or a server. See below.
- **An endpoint** (`endpoint`, and `tokenFile`), outside the cluster or through a proxy. Set `endpoint` to the address of
  the API server (`https`, or `http` for a loopback host), and `tokenFile` to a file that holds a bearer token.
  `tls.caBundleFile` is the certificate authority that signed the server; it replaces the system roots.
- **In a pod** (the default). With none of them, the relay reads the service address from the environment of the pod
  (`KUBERNETES_SERVICE_HOST` and `KUBERNETES_SERVICE_PORT`) and the token and the certificate authority of the service
  account from `/var/run/secrets/kubernetes.io/serviceaccount`. This is what GO Feature Flag does. The token file is read
  at every request, so a token that the kubelet rotates is used by the next request.

`tokenFile` and `tls.caBundleFile` are for an `endpoint` only. A pod brings its own.

### A kubeconfig file

```yaml
version: 2
connections:
  cm:
    type: kubernetesConfigMap
    namespace: flags
    configMap: flag-sets
    kubeconfig: /etc/semaphore/kubeconfig       # the file that you name, and no other
    context: production                         # optional: default is current-context of the file
flagSets:
  pollInterval: 30s
  sources:
    - {connection: cm, key: flagset-checkout.yaml}
```

- The `server` of the cluster entry of the context must be an `https://` URL (or `http://` on a loopback address). A
  server with no scheme (`host:6443`) stops the start with an error that names the context: client-go reads it as plain
  `http` and then leaves out the TLS settings and the credentials of the file, so the request would go in the clear to
  any host. A `proxy-url` cannot change that: the relay dials loopback addresses only for a plain `http` server.
- Only the file that you name is read. The `KUBECONFIG` variable and `~/.kube/config` are never read, also when the
  file is missing: the relay stops at the start with an error that names the path, and never falls back to them or to the
  service account of a pod. (GO Feature Flag has no file: its Go retriever takes a `rest.Config` from the code.)
- `context` is a context name of the file. Without it the `current-context` of the file is used; a file with neither
  stops the start, as does a context that the file does not define.
- The cluster entry brings the address and the certificate authority, the user entry the credentials (a token, a token
  file, a client certificate, or an exec plugin), and `proxy-url` and `tls-server-name` work as in `kubectl`. A relative
  path in the file is relative to the file. `endpoint`, `tokenFile`, `tls.caBundleFile` and `tls.minVersion: "1.3"` are
  refused with `kubeconfig`: client-go keeps TLS 1.2 as the lowest version.
- An `exec` entry in a kubeconfig runs a command of the host (for example `aws eks get-token`, or `gke-gcloud-auth-plugin`)
  each time that client-go needs a token. It is not run in a sandbox and has the rights of the relay. What it runs is your
  responsibility: use a kubeconfig that you wrote or checked, and make it readable by the relay only.
- The kubeconfig file is read once, at the start. A token file and an exec plugin's token are refreshed by client-go; a
  client certificate (and anything else in the file) is not: restart the relay after you change the file.
- The stderr of an exec plugin goes to the stderr of the relay (client-go does that), not through the logger of the relay.
- `insecure-skip-tls-verify: true` in the file is honoured. The relay writes one warning at the start that names the
  connection, and `/info` shows `insecureTls: true` for it. Prefer `certificate-authority` or `certificate-authority-data`.
- client-go sends the credentials of a kubeconfig to a server with `https` only: a cluster entry with a plain `http`
  server reads without credentials (and the relay allows `http` for a loopback address only).
- The address, the token and the key of the file are never written to a log, an error, `/info`, `/readyz`, `/metrics` or
  a trace. A file that cannot be read or parsed is an error with its path and a reason, and no content of the file.
- Verified against a real API server (k3s v1.36.6): a kubeconfig with a client certificate and the admin of the cluster,
  a change through the watch, a deleted key and a deleted ConfigMap, and the roles above. Verified against fakes
  only: the exec plugin (a script that prints a token), the context selection and the CA of the file. Not verified:
  `proxy-url`, `tls-server-name`, and a plugin that renews its token.

Another way to give the relay an endpoint and a token:

```yaml
version: 2
connections:
  cm:
    type: kubernetesConfigMap
    namespace: flags
    configMap: flag-sets
    endpoint: https://kube.example.com:6443
    tokenFile: /etc/semaphore/kube-token
    tls:
      caBundleFile: /etc/semaphore/kube-ca.pem
flagSets:
  sources:
    - {connection: cm, key: flagset-checkout.yaml}
```

- The relay sends the token to the address of the connection only. A redirect to another host is refused.
- The token is never written to a log, an error, `/info`, `/readyz`, `/metrics` or a trace.
- Not verified: a relay on a laptop through `kubectl proxy` (`endpoint: http://127.0.0.1:8001`, no `tokenFile`), a
  projected token that the kubelet rotates in a real pod, and a real `429` from an API server.

## What is not supported

- An interactive login. An exec plugin that asks a question cannot answer it: the relay runs it with no terminal.
- A `prefix`: a ConfigMap is not listed.
- A secret instead of a ConfigMap.

## Size

- A ConfigMap holds at most 1 MiB in all its keys. That is a limit of Kubernetes, not of the relay.
- A larger set of flags goes into several ConfigMaps, one connection for each. A flag set file can name a flag file of
  another connection (`connection: other`, see [the flag set file](flag-sources.md#the-flag-set-file)).
- The limits of the relay on the size of a flag set file and of a flag file are in [flag sources](flag-sources.md#limits).
- The relay reads the whole ConfigMap for each data key it asks for. Keep the ConfigMap small and `pollInterval` long
  enough, or set `maxRequestsPerSecond`.

## What the relay does with an answer

| Answer | What happens |
|---|---|
| `200` with the data key | The value is read. An unchanged value is not loaded again |
| `200` without the data key | A flag set file that was served keeps its flags; one that was never there is not served yet |
| `404` | The ConfigMap is not there (it was deleted). This is a failure of the source, not a missing key: the flag sets keep what they served, the pass is logged as failed once and `/info` shows `the store could not be read now (error)`; the source recovers by itself when the ConfigMap is back. With the Role of this page a wrong name is a `403` instead |
| `401`, `403` | Refused: the token is wrong, expired or has no access. A flag set file that was served keeps its flags |
| `429`, `5xx`, a timeout, a network error | The flag sets keep what they served and the relay tries again at the next poll. The relay never waits for a `Retry-After` inside a poll |

- Every value of a ConfigMap is text or binary data (`data` and `binaryData`); the relay reads both.
- Kubernetes keeps no time for one key. The relay uses the creation time of the ConfigMap as the time of every file:
  the date shown for a flag set does not move when you edit the ConfigMap. Changes are detected by content, so every
  edit is served.

## Connection settings

| Key | Default | Meaning |
|---|---|---|
| `namespace` | required | The namespace of the ConfigMap |
| `configMap` | required | The name of the ConfigMap |
| `endpoint` | the service account of the pod | The address of the API server |
| `tokenFile` | none | With `endpoint`: the file with the bearer token |
| `kubeconfig` | none | The path of a kubeconfig file. Only this file is read, never `KUBECONFIG` or `~/.kube/config`. Not with `endpoint` |
| `context` | `current-context` of the file | With `kubeconfig`: the context to use |
| `watch` | `true` | A watch on the ConfigMap, so that a change is read at once. `false` polls only |
| `tls.caBundleFile` | none | With `endpoint`: a PEM file with the certificate authority of the server |
| `tls.minVersion` | `1.2` | `1.2` or `1.3` |
| `timeouts.request` | `30s` | The longest one read may take, at most `10m`. A poll waits for one read only as long as the poll interval, at least 5 s and at most 30 s; a read that takes longer goes on, shows as `timeout` meanwhile, and its answer is applied at the next pass |
| `maxRequestsPerSecond` | none | Optional cap on the requests of this connection, see [Request limit](flag-sources.md#request-limit) |

## If it does not work

Read the log of the relay, in this order:

1. The relay stops at the start with `not running in a cluster`: it is not in a pod and has neither `kubeconfig` nor
   `endpoint`.
2. The relay stops at the start with `the service account token or CA file cannot be read`: the pod does not mount
   its service account (for example `automountServiceAccountToken: false`).
3. `the store refuses the object (denied)`: the API server answered `401` or `403`.
   - With the Role of this page a wrong `namespace` or `configMap` is also a `403`: the Role names the ConfigMap, and
     the API server checks the permission before it looks for the object. Check both names first.
   - Then the Role and its binding (the service account of the relay pod), and, with `endpoint`, the token file.
4. `the store could not be read now (error)` at every poll, and nothing else: the relay did not get an answer, or the
   answer was a `429` or a `5xx`. The log does not say which, as for the other kinds of flag source. Check:
   - the `endpoint` and that the API server can be reached from the relay;
   - `tls.caBundleFile`: a wrong or missing certificate authority gives this line (the text of the certificate
     error is not shown);
   - `tokenFile`: a token file that is missing or empty gives this line.
5. The relay stops at the start with `the kubeconfig file does not exist`, `cannot be read`, `is not usable` or
   `the kubeconfig context is not defined`: check the path, the rights on the file and the `context`.
6. `the ConfigMap watch is refused` and `polling-only` in `/info`: the role has no `watch` on the ConfigMap. Add the verb,
   or set `watch: false`. The flags are served and the poll finds the changes meanwhile.
7. `the ConfigMap watch is not available` and `retrying` in `/info`: the API server or the network. Nothing is lost:
   the poll goes on, and the watch opens again by itself.
8. `the object does not exist; the last version is kept`: the ConfigMap is there and the data key of a flag set that
   was served is not. The flags are still served. Put the key back, or remove its `key` line and send `SIGHUP`.
   `the store could not be read now (error)` at every poll with `the pass failed` in the log, and a ConfigMap that
   `kubectl get` does not find: the ConfigMap was deleted (a `404`); the flags are still served until it is back.
9. Nothing is logged and the flag set never appears: its data key is not in the ConfigMap at the start, so the relay
   waits for it. Check the `key` of the source (the name of the data key, with its extension) with
   `kubectl get configmap <name> -n <namespace> -o yaml`.

A refused read is reported: the relay logs `the pass failed` with a reason, keeps the last good flag sets and tries
again at the next poll. A redirect to another host is refused, and client-go may print one unstructured line about it
on the standard error; it holds no address and no token.

See the [runbook](runbook.md) for a store outage.

## If you come from GO Feature Flag

The GO Feature Flag `configmap` retriever reads one data key of one ConfigMap, with the service account of the pod.
Here the ConfigMap is the connection and each data key is a `key`:

| `GO Feature Flag` | Semaphore |
|---|---|
| `namespace` | `connections.<name>.namespace` |
| `configmap` | `connections.<name>.configMap` |
| `key` | `key` of a `flagSets.sources` or `flags` entry |

GO Feature Flag has no watch and no kubeconfig file or context: it polls, with the `rest.Config` that its Go code gives.
Semaphore adds `kubeconfig`, `context` and
`watch`; a relay in a pod with none of them behaves as GO Feature Flag does, plus the watch.

A data key without an extension (`flags`) has no format here: rename it, for example `flags.yaml`. See
[the configuration conversion](../migration/goff-config-conversion.md#table-5-retrievers-the-flag-sources).
