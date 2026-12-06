# Install

Run the relay from a release archive, a container image, or build it from source. The binary is `semaphore`. The
command line tool is `semaphore-cli`.

## Release archives

Archives for Linux, macOS and Windows are attached to each
[GitHub release](https://github.com/BlackbirdWorks/semaphore/releases):
`semaphore_<version>_<Os>_<arch>.tar.gz` (`.zip` on Windows), with `checksums.txt`. Check a download:

```shell
V=<version>   # a release number without the leading v
curl -fLO https://github.com/BlackbirdWorks/semaphore/releases/download/v$V/checksums.txt
curl -fLO https://github.com/BlackbirdWorks/semaphore/releases/download/v$V/semaphore_${V}_Linux_x86_64.tar.gz
sha256sum --ignore-missing -c checksums.txt
gh attestation verify semaphore_${V}_Linux_x86_64.tar.gz -R BlackbirdWorks/semaphore
```

## Docker

Images are at `ghcr.io/blackbirdworks/semaphore`: `:v<version>`, `:latest` (distroless), `-bookworm` and `-trixie`
(Debian slim) and `-fips` variants, for linux/amd64 and linux/arm64. The image runs as user 65532.

```shell
docker run -p 1031:1031 -v "$(pwd)":/cfg:ro -w /cfg \
  ghcr.io/blackbirdworks/semaphore:latest --config=bootstrap.yaml
```

The image starts `semaphore`. Any arguments you give are passed to it. A directory source (`type: file`) reads its
`path` inside the container, so mount the directory too.

## Build from source

You need Go (the version is in `go.mod`) and [Task](https://taskfile.dev).

```shell
git clone https://github.com/BlackbirdWorks/semaphore.git
cd semaphore
task build-relayproxy build-cli   # binaries land in out/bin/
```

For FIPS 140-3 cryptography use the `semaphore-fips` archive, the `-fips` image, or `task build-relayproxy-fips`.

## Check the version

```shell
semaphore --version        # also -v
semaphore-cli --version
```

## Limits

- There are no 32-bit builds.
- Images are not signed. The release archives are.

Next: [getting started](getting-started.md).
