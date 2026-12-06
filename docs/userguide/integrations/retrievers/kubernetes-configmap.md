# Kubernetes ConfigMap

Reads flag files from the data keys of one Kubernetes ConfigMap. Use it when the relay runs in the cluster and you
change flags with `kubectl apply`.

## Example

```yaml
version: 2
connections:
  cm:
    type: kubernetesConfigMap
    namespace: flags
    configMap: flag-sets
flags:
  sources:
    - {connection: cm, key: flags-checkout.yaml}
```

## What the ConfigMap holds

One data key for each flag file. Data keys are flat names (letters, digits, `-`, `_`, `.`; no `/`) and end in
`.yaml`, `.yml`, `.json` or `.toml`. A ConfigMap cannot be listed, so you name every file with `key`.

```yaml
apiVersion: v1
kind: ConfigMap
metadata: {name: flag-sets, namespace: flags}
data:
  flags-checkout.yaml: |
    new-checkout:
      variations: {enabled: true, disabled: false}
      defaultRule: {variation: enabled}
```

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `type` | string | required | `kubernetesConfigMap` |
| `namespace` | string | required | The namespace of the ConfigMap |
| `configMap` | string | required | The name of the ConfigMap |
| `endpoint` | string | the pod's service account | The API server address |
| `tokenFile` | string | none | With `endpoint` only: a file with a bearer token |
| `kubeconfig` | string | none | A kubeconfig file, for a relay outside the cluster; not with `endpoint` or `tokenFile` |
| `context` | string | `current-context` | With `kubeconfig` only: the context to use |
| `watch` | boolean | `true` | Watches the ConfigMap so a change is read at once |
| `tls.caBundleFile` | string | service account CA | With `endpoint` only; replaces the system roots |
| `tls.minVersion` | string | `1.2` | `1.2` or `1.3` |
| `timeouts.request` | duration | `30s` | Time for one read, at most `10m` |
| `maxRequestsPerSecond` | integer | none | Caps the requests of the connection |

## Credentials and permissions

In a pod the relay uses its service account. It needs `get` (and `watch`, when `watch` is on) on that one ConfigMap. Put these rules in a `Role` and bind it to that account:

```yaml
rules:
  - apiGroups: [""]
    resources: ["configmaps"]
    resourceNames: ["flag-sets"]
    verbs: ["get", "watch"]
```

## How changes are picked up

With `watch: true` a change reaches the relay at once. The relay also reads the ConfigMap at every
`flagSets.pollInterval`, so a lost watch only delays a change.

## Limits

- Every file is named with `key`; a `prefix` is refused.
- A data key that disappears keeps its last flags until you remove its `key` line and send `SIGHUP`.
- A ConfigMap is limited by Kubernetes to about 1 MiB in all.

Next: [Flag file format](../../configure-flags/create-flags.md).
