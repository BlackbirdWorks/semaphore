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

## Limits

- There are no 32-bit builds.
- The release archives are signed with an attestation (`gh attestation verify <archive> -R BlackbirdWorks/semaphore`);
  the images are not.
- For FIPS 140-3 cryptography (needed only if your rules require it) use the `semaphore-fips` archive (Linux only) or a
  `-fips` image.

Next: [getting started](getting-started.md).
