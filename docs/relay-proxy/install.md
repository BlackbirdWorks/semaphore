# Installation

## Build from source

Requires Go (see `go.mod` for the version) and [Task](https://taskfile.dev).

```shell
git clone https://github.com/BlackbirdWorks/semaphore.git
cd semaphore
task build-relayproxy   # binary: out/bin/semaphore
```

## Release archives

Archives for Linux, macOS and Windows are attached to each
[GitHub Release](https://github.com/BlackbirdWorks/semaphore/releases):
`semaphore_<version>_<Os>_<arch>.tar.gz` (`.zip` on Windows), with `checksums.txt`, an SBOM per
archive and a build provenance attestation. Verify a download:

```shell
V=<version>   # a release without the leading v, see the Releases page
curl -fLO https://github.com/BlackbirdWorks/semaphore/releases/download/v$V/checksums.txt
curl -fLO https://github.com/BlackbirdWorks/semaphore/releases/download/v$V/semaphore_${V}_Linux_x86_64.tar.gz
sha256sum --ignore-missing -c checksums.txt
gh attestation verify semaphore_${V}_Linux_x86_64.tar.gz -R BlackbirdWorks/semaphore \
  --signer-workflow BlackbirdWorks/semaphore/.github/workflows/release.yml
```

- Images and `checksums.txt` are signed with keyless cosign signatures; see
  [Verify a release](../userguide/relay-proxy/install.md#verify-a-release) for the commands.
- There are no 32-bit builds.

## Docker

Images are published to `ghcr.io/blackbirdworks/semaphore` (the tags of the releases):
`:v<version>`, `:latest` (distroless), `-bookworm` / `-trixie` (Debian slim) and `-fips` variants, for
linux/amd64 and linux/arm64 (64-bit only; there are no 32-bit builds). The image runs as the non-root user 65532.

```shell
# the bootstrap file and its file store (./store in the example) are read from the working directory
docker run -p 1031:1031 -w /cfg -v $(pwd)/internal/relay/testdata/dockerhub-example:/cfg:ro \
  ghcr.io/blackbirdworks/semaphore:latest --config=bootstrap.yaml
```

Until then, build a local image from source:

```shell
task build-relayproxy-docker   # image: semaphore:local
```

The image sets `/usr/local/bin/semaphore` as `ENTRYPOINT`. With no arguments, it needs `--config` (or `SEMAPHORE_CONFIG`) with the path of the bootstrap file; any arguments are passed directly to `semaphore`. Use `--entrypoint` to override it. Pass options as flags:

```shell
docker run -p 1031:1031 -w /cfg -v $(pwd)/internal/relay/testdata/dockerhub-example:/cfg:ro \
  semaphore:local --config=bootstrap.yaml
```

## FIPS 140-3

If you need FIPS 140 validated cryptography, use the `semaphore-fips` archive or the `-fips` image tag
of a release, or build the FIPS variant from source:

```shell
task build-relayproxy-fips
```

See [FIPS 140-3 mode](advanced-usage.md#fips-140-3-mode) for details on running and verifying it.

## Check the version

```shell
semaphore --version        # also -v; semaphore-cli --version for the CLI
docker run --rm ghcr.io/blackbirdworks/semaphore:latest --version
```

Prints the version, commit, build date, Go version, and FIPS 140 mode, then exits without loading any configuration.

## Next steps

Once the relay proxy is running, connect your application with a standard
[OpenFeature SDK and the OFREP provider](../openfeature/ofrep.md).
