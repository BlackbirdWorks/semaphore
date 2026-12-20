# Semaphore relay proxy

The relay proxy reads your flag sets from flag set files in an S3, Google Cloud Storage or Azure Blob Storage bucket or a directory, polls them for changes, and exposes HTTP APIs to evaluate your flags. It speaks OFREP
(OpenFeature Remote Evaluation Protocol), so applications can use the standard OpenFeature SDKs.

## When should I use the relay proxy?
- You want to access your flags through an API instead of the Go module.
- Your application is not written in Go.
- You want to centralize the access to your flag configuration.

## Quick start

```shell
make build-relayproxy        # from the repository root; binary: out/bin/semaphore
./out/bin/semaphore --config=/path/to/bootstrap.yaml
```

The bootstrap file is version 2 (a version 1 file is refused). Its path is `--config` or `SEMAPHORE_CONFIG`. An
example with a file store is in `testdata/dockerhub-example`. `SIGHUP` reloads the file, `SIGTERM` and `SIGINT`
stop the relay in order.

Documentation:
- [Getting started](../../docs/userguide/relay-proxy/getting-started.md)
- [Installation](../../docs/userguide/relay-proxy/install.md)
- [Bootstrap file reference](../../docs/userguide/relay-proxy/bootstrap-config.md)
- [API endpoints](../../docs/userguide/relay-proxy/endpoints.md)

## Container image
`make build-relayproxy-docker` builds a local image from source. Released images are published as
`ghcr.io/blackbirdworks/semaphore` (after the first release, see [Releasing](../../docs/dev/releasing.md)).
