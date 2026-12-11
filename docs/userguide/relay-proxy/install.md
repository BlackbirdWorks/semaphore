# Install

Run the relay from a release archive or a container image. The relay binary is `semaphore`. The command line tool is
`semaphore-cli`; it checks bootstrap and flag files. You can also build both from source.

## Release archives

Each [GitHub release](https://github.com/BlackbirdWorks/semaphore/releases) has one archive per program and platform,
and `checksums.txt`. The archive is `<program>_<version>_<Os>_<arch>.tar.gz` (`.zip` on Windows). `<program>` is
`semaphore` or `semaphore-cli`, `<version>` is the release number without the leading `v`, `<Os>` is `Linux`, `Darwin`
(macOS) or `Windows`, and `<arch>` is `x86_64` or `arm64`. Each archive holds the binary and the licence files.

Download and unpack both programs into a new directory, and put it on your `PATH`:

```shell
V=<version>
B=https://github.com/BlackbirdWorks/semaphore/releases/download/v$V
mkdir -p semaphore-bin && cd semaphore-bin
curl -fLO $B/checksums.txt
curl -fLO $B/semaphore_${V}_Linux_x86_64.tar.gz
curl -fLO $B/semaphore-cli_${V}_Linux_x86_64.tar.gz
sha256sum --ignore-missing -c checksums.txt
tar xzf semaphore_${V}_Linux_x86_64.tar.gz semaphore
tar xzf semaphore-cli_${V}_Linux_x86_64.tar.gz semaphore-cli
export PATH="$PWD:$PATH"
semaphore --version
```

On macOS use `shasum -a 256 --ignore-missing -c checksums.txt`. To keep the `PATH` change, add the directory to your
shell profile, or move the two binaries to `/usr/local/bin`.

## Docker

Images are at `ghcr.io/blackbirdworks/semaphore` (the relay) and `ghcr.io/blackbirdworks/semaphore-cli` (the tool), for
linux/amd64 and linux/arm64. Tags are `:v<version>` and `:latest`. The relay image also has `-bookworm` and `-trixie`
variants (Debian) and `-fips` variants. The default image is minimal: it has the binary and the licence files, and no
shell, no `curl` and no other tool. It runs as user 65532 and starts `semaphore`; the arguments you give go to it.

```shell
docker run -p 1031:1031 -v "$(pwd)":/cfg:ro -w /cfg \
  ghcr.io/blackbirdworks/semaphore:latest --config=bootstrap.yaml
```

The bootstrap file and everything it reads from disk (a `type: file` directory such as `./store`) must be under the
mounted directory, because the container sees only that. The [full example](full-example.md) has files you can mount. To check files, run the tool image the same way:

```shell
docker run --rm -v "$(pwd)":/cfg:ro -w /cfg ghcr.io/blackbirdworks/semaphore-cli:latest config validate bootstrap.yaml
```

## Build from source

You need Go (the version is in `go.mod`) and [Task](https://taskfile.dev).

```shell
git clone https://github.com/BlackbirdWorks/semaphore.git
cd semaphore
task build-relayproxy build-cli   # binaries land in out/bin/
export PATH="$PWD/out/bin:$PATH"
```

## Check the version

```shell
semaphore --version        # also -v
semaphore-cli --version
```

## Verify a release

Releases are signed without a key: the release workflow signs with its own GitHub identity (Sigstore keyless
signing), and you check that identity. Install [cosign](https://docs.sigstore.dev/cosign/system_config/installation/)
and the [GitHub CLI](https://cli.github.com/). In the commands below, `<version>` is the release without the leading
`v` (for example `1.2.3`) and `<tag>` is the tag (`v1.2.3`).

The identity of the release workflow, used by every command that follows:

```shell
ISSUER=https://token.actions.githubusercontent.com
IDENTITY='^https://github\.com/BlackbirdWorks/semaphore/\.github/workflows/release\.yml@refs/(heads/main|tags/v.+)$'
```

Container image (the signature is stored in the registry next to the image):

```shell
cosign verify ghcr.io/blackbirdworks/semaphore:<tag> \
  --certificate-oidc-issuer "$ISSUER" \
  --certificate-identity-regexp "$IDENTITY"
```

To pin exactly the image you run, verify by digest (`ghcr.io/blackbirdworks/semaphore@sha256:<digest>`). The
`semaphore-cli` image and every variant tag (`-fips`, `-bookworm`, `-trixie`) are signed the same way.

Archives: the signed file is `checksums.txt`, which lists the hash of every archive.

```shell
BASE=https://github.com/BlackbirdWorks/semaphore/releases/download/<tag>
curl -fLO $BASE/checksums.txt
curl -fLO $BASE/checksums.txt.sigstore.json
cosign verify-blob checksums.txt \
  --bundle checksums.txt.sigstore.json \
  --certificate-oidc-issuer "$ISSUER" \
  --certificate-identity-regexp "$IDENTITY"
curl -fLO $BASE/semaphore_<version>_Linux_x86_64.tar.gz
sha256sum --ignore-missing -c checksums.txt
```

Build provenance of an archive (which commit and workflow run built it):

```shell
gh attestation verify semaphore_<version>_Linux_x86_64.tar.gz -R BlackbirdWorks/semaphore
```

SBOM (software bill of materials):

- Each archive has an SPDX SBOM next to it in the release assets (`<archive>.sbom.json`).
- Each image carries an SBOM attestation in the registry:
  `docker buildx imagetools inspect ghcr.io/blackbirdworks/semaphore:<tag> --format '{{ json .SBOM }}'`.

These checks work for releases published after the signing was added to the release workflow; earlier releases
carry the archive attestation only.

## Limits

- There are no 32-bit builds.
- Every release is signed and attested: see [Verify a release](#verify-a-release).
- For FIPS 140-3 cryptography (needed only if your rules require it) use the `semaphore-fips` archive (Linux only) or a
  `-fips` image.

Next: [getting started](getting-started.md).
