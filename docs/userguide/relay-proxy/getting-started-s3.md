# Getting started

This guide runs a relay on your machine against an S3-compatible bucket, and changes flags while it runs. You write a
[bootstrap file](bootstrap-config.md) that names the bucket, put a flag in it, start the relay, evaluate the flag and
change it. Nothing restarts.

Run each block in the same shell and the same directory.

You need:

- Docker, for a local S3 emulator. Without Docker, follow [getting started](getting-started.md), which uses a directory.
- The binaries `semaphore` (the relay) and `semaphore-cli` on your `PATH`. Build them with
  `task build-relayproxy build-cli` (they land in `out/bin/`), or see [installation](install.md).

## 1. Start an S3 emulator and create a bucket

<!-- docs-test: run -->
```shell
docker run -d --rm --name semaphore-guide-s3 -p 9110:8000 ghcr.io/blackbirdworks/gopherstack:1.10.1
until curl -sf http://127.0.0.1:9110/_gopherstack/health > /dev/null; do sleep 1; done
curl -sf -X PUT http://127.0.0.1:9110/getting-started
```

The emulator accepts any credentials. Use `test` for both.
<!-- docs-test: run -->
```shell
export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test
```

## 2. Write the bootstrap file

The file names one connection, `files`, to the bucket, and the `flags` section says that every flag file under `flags/`
is part of the one flag set, `default`. It has no API key, so it is public, as GO Feature Flag is without `flagsets`. The
relay looks again every 2 seconds. Secrets are references to environment variables, never inline values.

<!-- docs-test: run -->
```shell
cat > bootstrap.yaml <<'YAML'
version: 2
connections:
  files:
    type: s3
    endpoint: http://127.0.0.1:9110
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

Check it with the loader of the relay. It reports the path and the line of every error.

<!-- docs-test: run -->
```shell
semaphore-cli config validate bootstrap.yaml
```

<!-- docs-test: output -->
```text
bootstrap.yaml: valid
```

## 3. Put a flag in the bucket

A flag file holds flags. There is no other file to write. `curl` puts the file in the emulator; with a real bucket use `aws s3 cp`.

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
curl -sf -X PUT --data-binary @checkout.yaml http://127.0.0.1:9110/getting-started/flags/checkout.yaml
```

## 4. Start the relay

The relay runs in the background here, and writes its log to `relay.log`. The client APIs are on port 1061 and the ops port is 1062. The relay is ready when `/readyz` answers 200.

<!-- docs-test: run -->
```shell
semaphore --config bootstrap.yaml --listen 127.0.0.1:1061 --ops-listen 127.0.0.1:1062 > relay.log 2>&1 &
echo $! > relay.pid
until curl -sf http://127.0.0.1:1062/readyz > /dev/null; do sleep 1; done
```

## 5. Evaluate a flag

The flag set is public, so the call needs no key. The call is an OFREP evaluation, the protocol of the standard OpenFeature SDKs.

<!-- docs-test: run -->
```shell
curl -s http://127.0.0.1:1061/ofrep/v1/evaluate/flags/new-checkout -X POST \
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
curl -sf -X PUT --data-binary @checkout.yaml http://127.0.0.1:9110/getting-started/flags/checkout.yaml
for i in $(seq 30); do
  curl -s http://127.0.0.1:1061/ofrep/v1/evaluate/flags/new-checkout -X POST \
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
```

## Next steps

- Read the [list of flag sources](flag-sources.md) and the [bootstrap file page](bootstrap-config.md).
- Use a directory instead of S3: [getting started](getting-started.md).
- Roll a flag back: put the old file back in the bucket (turn on S3 versioning to keep the old versions).
