# MinIO

> [!NOTE]
> The relay proxy does not run retrievers: it reads flag set files from an S3 compatible store (`type: s3` with an
> `endpoint`), see below. The Go module is not affected.

## Overview

Load flag configurations from [MinIO](https://min.io) or any S3-compatible object store (such as Ceph or Garage). There is no dedicated MinIO retriever: use the [AWS S3 retriever](../integrations/retrievers/aws-s3.md) and point it at your server.

The same applies when [exporting evaluation data to MinIO](minio-exporter.md).

## Configure the relay proxy

The relay proxy reads flag set files from an S3 compatible store through a `type: s3` connection of the
[bootstrap file](../relay-proxy/bootstrap-config.md). Set `endpoint` to your server and `pathStyle: true`, which
addresses the bucket as `{endpoint}/{bucket}`, so a hostname endpoint works with no DNS setup on the MinIO side:

<!-- full-example -->
```yaml
version: 2
connections:
  control:
    type: s3
    endpoint: http://minio:9000
    region: us-east-1
    bucket: my-featureflag-bucket
    pathStyle: true
    credentials:
      type: static
      accessKeyId: {fromEnv: MINIO_ACCESS_KEY}
      secretAccessKey: {fromEnv: MINIO_SECRET_KEY}
flagSets:
  sources:
    - {connection: control, prefix: flagsets/}
auth:
  adminKeys: [{fromEnv: SEMAPHORE_ADMIN_KEY}]
```

The relay serves nothing until the bucket exists and holds a flag set file. Before it can serve flags:

1. Create the bucket, for example with the MinIO client: `mc alias set local http://localhost:9000 <access-key> <secret-key>`
   then `mc mb local/my-featureflag-bucket`.
2. Upload the flag files and the flag set files with the MinIO client, for example
   `mc cp checkout.yaml local/my-featureflag-bucket/flags/` and `mc cp web.yaml local/my-featureflag-bucket/flagsets/`.
   - The host name `minio` resolves only inside the Compose network; from the host use `http://localhost:9000`.
   - The format of the files is in [flag sets from your buckets](../relay-proxy/flag-sources.md).

The relay then picks the files up at its next poll.

In Docker Compose, mount the file and pass it with `--config`:

```yaml
services:
  minio:
    image: minio/minio
    command: server /data --console-address ":9001"
    environment:
      MINIO_ROOT_USER: minioadmin
      MINIO_ROOT_PASSWORD: ${MINIO_ROOT_PASSWORD:?set MINIO_ROOT_PASSWORD}
    ports:
      - "9000:9000"
      - "9001:9001"

  relay-proxy:
    image: ghcr.io/blackbirdworks/semaphore:latest
    command: ["--config", "/semaphore/bootstrap.yaml"]
    depends_on:
      - minio
    volumes:
      - ./bootstrap.yaml:/semaphore/bootstrap.yaml
    environment:
      MINIO_ACCESS_KEY: ${MINIO_ACCESS_KEY:?set MINIO_ACCESS_KEY to the MinIO root user}
      MINIO_SECRET_KEY: ${MINIO_SECRET_KEY:?set MINIO_SECRET_KEY to the MinIO root password}
      SEMAPHORE_ADMIN_KEY: "<admin-key>"
    ports:
      - "1031:1031"
```

Export `MINIO_ROOT_PASSWORD`, `MINIO_ACCESS_KEY` and `MINIO_SECRET_KEY` before `docker compose up`. The access key must equal the MinIO root user (`minioadmin` above) and the secret key its root password.

Other settings of the connection (`caBundleFile`, `requestChecksumCalculation`, `responseChecksumValidation`, timeouts)
are in the [bootstrap file reference](../relay-proxy/bootstrap-config.md).

## Configure the Go module

The Go module exposes `S3ClientOptions` to force path-style addressing. This works with any hostname or IP endpoint without MinIO-side DNS setup:

```go
awsConfig, _ := config.LoadDefaultConfig(context.Background(),
    config.WithBaseEndpoint("http://minio:9000"))

client, err := semaphore.New(&semaphore.Config{
    PollingInterval: 3 * time.Second,
    Retriever: &s3retrieverv2.Retriever{
        Bucket:    "my-featureflag-bucket",
        Item:      "flag/flags.yaml",
        AwsConfig: &awsConfig,
        S3ClientOptions: []func(*s3.Options){
            func(o *s3.Options) { o.UsePathStyle = true },
        },
    },
})
defer client.Close()
```

| Field                 | Mandatory | Description |
|-----------------------|:---------:|-------------|
| **`Bucket`**          | Yes       | Name of your bucket. |
| **`Item`**            | No        | Location of your file in the bucket. |
| **`AwsConfig`**       | No        | `aws.Config` instance. Set your MinIO endpoint with `config.WithBaseEndpoint()`. If omitted, `config.LoadDefaultConfig()` reads `AWS_ENDPOINT_URL_S3` and standard AWS environment variables. |
| **`S3ClientOptions`** | No        | Functional options passed to the S3 client. Set `o.UsePathStyle = true` to address buckets as `{endpoint}/{bucket}`. |

> [!NOTE]
> `AwsConfig` is optional. If omitted, Semaphore calls `config.LoadDefaultConfig()` using `AWS_ENDPOINT_URL_S3`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_DEFAULT_REGION`, so you only need `S3ClientOptions` to force path-style addressing:
>
> ```go
> Retriever: &s3retrieverv2.Retriever{
>     Bucket: "my-featureflag-bucket",
>     Item:   "flag/flags.yaml",
>     S3ClientOptions: []func(*s3.Options){
>         func(o *s3.Options) { o.UsePathStyle = true },
>     },
> },
> ```

## Troubleshooting

### `NoSuchBucket: The specified bucket does not exist` — but the bucket exists

Your endpoint is a hostname, so the SDK uses virtual-host addressing and MinIO interprets the first path segment as the bucket name. Set `pathStyle: true` on the connection of the relay proxy, or `UsePathStyle` in the Go module.

### `resolve auth scheme: resolve endpoint: endpoint rule error, Invalid region`

The AWS SDK requires a region even for MinIO. Any value works: set `region` on the connection (the Go module reads `AWS_DEFAULT_REGION`).

### `WARN Response has no supported checksum. Not validating response payload.`

Harmless; set `responseChecksumValidation: whenRequired` on the connection (or `AWS_RESPONSE_CHECKSUM_VALIDATION=when_required` in the Go module) to silence it.
