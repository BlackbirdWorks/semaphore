# Getting started with S3

This guide runs a relay on your machine against an S3-compatible bucket. You write a
[bootstrap file](bootstrap-config.md) that names the bucket, put a flag in it, start the relay, evaluate the flag and
change it. Nothing restarts.

Run each block in the same shell and directory. You need Docker, for a local S3 emulator (without Docker use
[getting started](getting-started.md)), and the programs `semaphore` (the relay) and `semaphore-cli` on your `PATH`:
[install](install.md) them first. A flag set is a named group of flags that the relay serves together, optionally with
its own API keys. This guide uses one flag set, `default`.

## 1. Start an S3 emulator and create a bucket

Gopherstack is a local emulator of AWS services, used here as an S3 server. With a real bucket you only change
`connections` in the bootstrap file.

<!-- docs-test: run -->
```shell
docker run -d --rm --name semaphore-guide-s3 -p 9100:8000 ghcr.io/blackbirdworks/gopherstack:1.10.1
until curl -sf http://127.0.0.1:9100/_gopherstack/health > /dev/null; do sleep 1; done
curl -sf -X PUT http://127.0.0.1:9100/getting-started
export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test   # the emulator accepts any credentials
```

## 2. Write the bootstrap file

The file names one connection, `files`, to the bucket, and the `flags` section says that every flag file under `flags/`
is part of the one flag set, `default`. It has no API key, so it is public. The relay looks again every 2 seconds.
Secrets are references to environment variables, never inline values.

<!-- docs-test: run -->
```shell
cat > bootstrap.yaml <<'YAML'
version: 2
connections:
  files:
    type: s3
    endpoint: http://127.0.0.1:9100
    region: us-east-1
    bucket: getting-started
    pathStyle: true
    credentials:
      type: static
      accessKeyId: {fromEnv: AWS_ACCESS_KEY_ID}
      secretAccessKey: {fromEnv: AWS_SECRET_ACCESS_KEY}
flags:
  sources:
    - {connection: files, prefix: flags/}
flagSets:
  pollInterval: 2s
YAML
```

Check it with the loader of the relay; it reports the path and line of every error.

<!-- docs-test: run -->
```shell
semaphore-cli config validate bootstrap.yaml
```

<!-- docs-test: output -->
```text
bootstrap.yaml: valid
```

## 3. Put a flag in the bucket

A flag file holds flags. `curl` puts the file in the emulator; with a real bucket use `aws s3 cp`.

<!-- docs-test: run -->
```shell
cat > checkout.yaml <<'YAML'
new-checkout:
  variations:
    enabled: true
    disabled: false
  defaultRule:
    variation: enabled
YAML
curl -sf -X PUT --data-binary @checkout.yaml http://127.0.0.1:9100/getting-started/flags/checkout.yaml
```

## 4. Start the relay

The relay runs in the background here, and writes its log to `relay.log`. `--listen` sets the address of the client API
(1031 is the default port). `--ops-listen` adds a second listener, the ops port, for probes and admin routes; there is
none unless you set it. `/readyz` answers 200 when the relay is ready.

<!-- docs-test: run -->
```shell
semaphore --config bootstrap.yaml --listen 127.0.0.1:1031 --ops-listen 127.0.0.1:1032 > relay.log 2>&1 &
echo $! > relay.pid
until curl -sf http://127.0.0.1:1032/readyz > /dev/null; do sleep 1; done
```

## 5. Evaluate a flag

The flag set is public, so the call needs no key. The call is an [OFREP](../openfeature/ofrep.md) evaluation. OFREP, the OpenFeature Remote
Evaluation Protocol, is the HTTP API that the standard OpenFeature SDKs use. The reply has the form
`{"key":"new-checkout","value":true,"reason":"STATIC","variant":"enabled",...}`; the command prints only the value.

<!-- docs-test: run -->
```shell
curl -s http://127.0.0.1:1031/ofrep/v1/evaluate/flags/new-checkout -X POST \
  -H 'Content-Type: application/json' \
  -d '{"context": {"targetingKey": "user-123"}}' | grep -o '"value":[a-z]*'
```

<!-- docs-test: output -->
```text
"value":true
```

## 6. Change the flag

Make `disabled` the default and upload the file again. The relay looks again every 2 seconds, so the change is live
within a few seconds. Nothing restarts.

<!-- docs-test: run -->
```shell
sed -i.bak 's/variation: enabled/variation: disabled/' checkout.yaml
curl -sf -X PUT --data-binary @checkout.yaml http://127.0.0.1:9100/getting-started/flags/checkout.yaml
for i in $(seq 30); do
  curl -s http://127.0.0.1:1031/ofrep/v1/evaluate/flags/new-checkout -X POST \
    -H 'Content-Type: application/json' \
    -d '{"context": {"targetingKey": "user-123"}}' | grep -o '"value":[a-z]*' > value.txt
  grep -q false value.txt && break
  sleep 1
done
cat value.txt
```

<!-- docs-test: output -->
```text
"value":false
```

## 7. Clean up
<!-- docs-test: run -->
```shell
kill "$(cat relay.pid)"
docker rm -f semaphore-guide-s3
rm -f bootstrap.yaml checkout.yaml checkout.yaml.bak relay.log relay.pid value.txt
```


## Next steps

- Read the [list of flag sources](flag-sources.md) and the [bootstrap file page](bootstrap-config.md).
- Roll a flag back: put the old file back in the bucket (S3 versioning keeps the old versions).
