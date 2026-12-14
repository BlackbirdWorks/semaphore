# Releasing Semaphore

For maintainers who cut a release.

A release is cut from the GitHub UI: run the `Release` workflow (`.github/workflows/release.yml`) on `main` and choose the bump (`minor` or `major`).

- The workflow finds the latest stable tag, computes the next version, creates and pushes the annotated tag, then builds and publishes that tag in the same run.
- Nobody types a version or a tag by hand.
- It uses the repository `GITHUB_TOKEN` only: no other secret, no other registry, nothing is pushed to a branch or to another repository.

Every release is published by the workflow below; the Releases page of the repository lists them.

## What a release publishes

| Artifact | Name | Destination |
|---|---|---|
| Relay proxy archives | `semaphore_<version>_<Os>_<arch>.tar.gz` (`.zip` on Windows) for linux, darwin, windows on `x86_64` and `arm64` (64-bit only: there are no 32-bit builds) | GitHub Release of this repository |
| FIPS 140-3 relay proxy archives | `semaphore-fips_<version>_Linux_<x86_64\|arm64>.tar.gz` (binary `semaphore-fips`, built with `GOFIPS140` from `.fips-version`) | GitHub Release |
| CLI archives | `semaphore-cli_<version>_<Os>_<arch>.tar.gz` | GitHub Release |
| Checksums | `checksums.txt` | GitHub Release |
| SBOMs | one SPDX JSON per archive (`*.sbom.json`, made with syft) | GitHub Release |
| Checksum signature | `checksums.txt.sigstore.json` (keyless cosign bundle) | GitHub Release |
| Build provenance | GitHub attestation for every file listed in `checksums.txt` (the archives; not `checksums.txt` itself, which has its cosign signature), and for every image digest (also pushed to the registry) | GitHub attestation store of this repository |
| Relay proxy images | `ghcr.io/blackbirdworks/semaphore:v<version>` and, for stable releases only, `:v<major>.<minor>`, `:v<major>`, `:latest` (distroless, linux/amd64, arm64); suffix `-bookworm`, `-trixie` (Debian slim) and `-fips` (amd64, arm64) for the variants | GitHub Container Registry |
| CLI image | `ghcr.io/blackbirdworks/semaphore-cli:v<version>` (+ `v<major>.<minor>`, `v<major>`, `latest` for stable releases only) | GitHub Container Registry |
| Documentation site | Built from `docs/userguide/` with VitePress (stable releases only, deployed in parallel with `release`) | GitHub Pages (`https://semaphore.blackbirdworks.dev/`) |

All images run as uid `65532` and use `/usr/local/bin/semaphore` as `ENTRYPOINT` (the CLI image uses `/semaphore-cli`).

- Pass arguments directly (`docker run IMAGE --config /path`), or override with `--entrypoint`.
- Images carry `org.opencontainers.image.*` labels (`source` = this repository, `license`, `version`, `revision`).
- Every image digest is signed with keyless cosign and has a GitHub build provenance attestation and a buildx SBOM attestation; archives are covered through the signed and attested `checksums.txt` (see below).

Not published (no destination owned by the project):

- Package managers and registries: Homebrew tap, Scoop bucket, Docker Hub, AWS public ECR, npm, PyPI, Maven, NuGet, WebAssembly packages.
- Helm chart (not carried over from the original project).
- GPG signatures (the project has no signing key; use GitHub attestations instead).

## Cut a release

1. Make sure `main` is green.
2. In GitHub **Actions** -> **Release** -> **Run workflow** (with **Use workflow from** set to `main`), leave `dry_run` checked and choose `bump`. The run prints the next version in its summary and builds everything without publishing (see [Dry run](#dry-run)).
3. Run it again with `dry_run` unchecked:
   - `plan` computes the version (`.github/ci-scripts/release-plan.sh`, unit tested by `task test-ci-scripts` in CI).
   - `create tag` pushes the annotated tag (authored by `github-actions[bot]`, unsigned) on the commit the run started on.
   - `release` builds and publishes in the same run (a tag pushed with `GITHUB_TOKEN` does not trigger a separate workflow run).
4. Wait for the run to finish before starting another: a second run started while one is active and another is pending replaces the pending run (one pending run per concurrency group). Runs are serialized and each computes its version after the previous one finishes.
5. On the first push to `ghcr.io`, the `semaphore` and `semaphore-cli` packages are created as private. In the organization package settings, link them to this repository and make them public.
6. Verify the artifacts (see [Verify a release](#verify-a-release)).

### Version rules

| Latest stable tag | `minor` | `major` |
|---|---|---|
| none (first release) | `v0.1.0` | `v0.1.0` |
| `v0.1.0` | `v0.2.0` | `v1.0.0` |
| `v1.2.3` | `v1.3.0` | refused (`v2.0.0`) |

- **No `patch` bump**: the selector offers `minor` (default) and `major` only; the plan script rejects `patch` and any other value.
- **Stable tags only**: only `vMAJOR.MINOR.PATCH` tags count as "latest"; pre-release tags are ignored.
- **First release**: always `v0.1.0` regardless of `bump` (see [First version](#first-version)).
- **Major >= 2 refused**: the Go module path has no `/vN` suffix, so a `v2+` tag would be invisible to the Go module proxy. Changing that requires an explicit module path change, not a workflow option.
- **Branch and tag guards**: releases run only from `main` (dry runs may start from any ref), and the workflow refuses to overwrite an existing tag.
- **Version source**: binaries read the tag via `-X main.version`; nothing else stores the version.

**Pre-releases** (`-alpha.N`, `-beta.N`, `-rc.N`, e.g., `v0.2.0-rc.1`) are not offered by the bump selector.

- An owner can push one manually (`git tag -s v0.2.0-rc.1 -m v0.2.0-rc.1 && git push origin v0.2.0-rc.1`).
- Any pushed `v*` tag runs `release` directly, and any other suffix is refused.
- Pre-releases create a GitHub pre-release and push images tagged only with the exact version (e.g., `v0.2.0-rc.1` plus variant suffixes), never `latest` or rolling tags.

The first release has no previous tag, so the workflow writes a short fixed release note instead of a changelog (the git history includes commits from the project this one derives from). Later releases generate a changelog between tags.

## Dry run

In GitHub **Actions** -> **Release** -> **Run workflow**, keep `dry_run` checked (default) and pick a `bump`:

- Computes and prints the next version in the `plan` job summary without creating a tag.
- Builds snapshot archives for every platform, SBOMs, and all image variants for all platforms (QEMU), without publishing.
- Retains archives for 3 days as the `dry-run-release` workflow artifact.
- Every pull request also runs `goreleaser check` and a snapshot build of the FIPS binary for the current platform as part of `ci-ok`.

Locally (needs Docker with buildx, Go, goreleaser v2, syft):

```shell
export GOWORK=off
goreleaser check
goreleaser release --snapshot --clean --skip=publish,sign
```

The snapshot version is `<last tag + 1 patch>-next` (`0.0.1-next` when there is no tag). A
snapshot never pushes; the images stay in the local Docker daemon.

If the Go toolchain of your machine ships a corrupted `lib/fips140/*.zip`, the FIPS build fails
with a SHA-256 mismatch: use the official toolchain from go.dev.

## Verify a release

```shell
V=0.1.0
curl -fLO https://github.com/BlackbirdWorks/semaphore/releases/download/v$V/checksums.txt
curl -fLO https://github.com/BlackbirdWorks/semaphore/releases/download/v$V/semaphore_${V}_Linux_x86_64.tar.gz
sha256sum --ignore-missing -c checksums.txt
gh attestation verify semaphore_${V}_Linux_x86_64.tar.gz -R BlackbirdWorks/semaphore \
  --signer-workflow BlackbirdWorks/semaphore/.github/workflows/release.yml
tar xzf semaphore_${V}_Linux_x86_64.tar.gz && go version -m ./semaphore | grep -E 'main.version|GOFIPS140'
docker run --rm ghcr.io/blackbirdworks/semaphore:v$V --version
```

The signatures of the images and of `checksums.txt` (keyless cosign, signed by this workflow) and the commands to check them are in the user guide: [Verify a release](../userguide/relay-proxy/install.md#verify-a-release). The dry run skips signing (`--skip=publish,sign`), so the signing steps are only proven by a real release.

How the release signs and checks itself:

- GoReleaser signs `checksums.txt` (`signs:` in `.goreleaser.yaml`).
- It does not sign the images: `dockers_v2` makes one artifact per image tag, all with the same digest, and `docker_signs` would sign one digest once per tag, in parallel. The `images` job takes the distinct digests from `release/artifacts.json` (`.github/ci-scripts/release-images.sh`) and runs one matrix job per digest: `cosign sign` by digest, then `actions/attest-build-provenance` with `push-to-registry`.
- The `verify` job then reads back what was published: it downloads `checksums.txt` and `checksums.txt.sigstore.json` from the GitHub Release and runs `cosign verify-blob`, and for every image digest runs `cosign verify` (certificate identity and issuer) and `gh attestation verify oci://...`. `verify` runs whenever `release` succeeded, even if a leg of `images` failed, so the run names every image that lacks a signature. A missing or invalid signature, bundle or attestation fails the job, so the release run is red and a release with a lost signature is seen at once.
- **The release is a draft until verified.** GoReleaser creates the GitHub Release as a draft (`release.draft: true`); the last job, `publish`, runs only when `verify` succeeded and makes it public (`gh release edit <tag> --draft=false`, plus `--latest` for a stable tag; `contents: write` on that job and on `verify`, which needs a token with push access to see a draft). When `images` or `verify` fails, the release stays a draft and the run is red: nobody sees an unsigned release. The container images are different: GoReleaser pushes them (tags `vX.Y.Z`, `latest` and so on) before `images` signs them, so for some minutes an image exists with no signature, before the release is public, and it stays in the registry when the run fails. Delete the draft and the image tags with a bad release (see "Roll back or delete a bad release"). `verify` downloads the files of the draft with `gh release download` and the run token; the files are not public until `publish`. A dry run publishes nothing, as before. To publish a draft after a failed `verify` that you judge harmless: after you checked the signatures and attestations yourself (the commands of "Verify a release" in the install guide), publish the draft by hand with `gh release edit <tag> --draft=false` (add `--latest` for a stable tag).
- **Recovery of a failed `images` or `verify` job:** re-run the failed jobs of the same run (`gh run rerun <run-id> --failed`). The outputs of `release` are kept, so the jobs sign and check the same digests. Signing and attesting a digest again is harmless (one more signature and attestation record). Do not re-publish with `release_tag` for this: that runs GoReleaser again, which rebuilds the images (new digests) and fails to upload the release files again (`replace_existing_artifacts` is not set in `.goreleaser.yaml`).
- A `release_tag` run executes the `release.yml` stored at the TAG. A defect in the `images` job of a tagged release cannot be fixed by a merge to `main`: fix forward with a new release (the next `minor` bump, or a patch tag pushed by an owner; see "Roll back or delete a bad release").

## First signed release checklist

0. Before the first real release, run the workflow once as a dry run from `main` (`dry_run` checked). It must end green with `release`, `images` and `verify` skipped. The GitHub documentation says a job that needs a skipped job is skipped and that a job `if` is evaluated before its matrix (see `jobs.<job_id>.needs` and `jobs.<job_id>.if` in the workflow syntax reference), and the matrix has an empty default, but only a run proves it for this file.

The dry run does not sign or push, so these are proven only by the first real release (the `verify` job checks most of them; check the rest by hand, with `<tag>`, `<digest>` from the release):

1. Image signatures exist on ghcr.io and verify: `cosign verify ghcr.io/blackbirdworks/semaphore@<digest> --certificate-oidc-issuer https://token.actions.githubusercontent.com --certificate-identity-regexp '^https://github\.com/BlackbirdWorks/semaphore/\.github/workflows/release\.yml@refs/(heads/main|tags/v.+)$'`. GitHub Container Registry may not serve the OCI referrers API; cosign then falls back to a `sha256-<digest>` tag. Check that it is listed: `cosign tree ghcr.io/blackbirdworks/semaphore@<digest>`.
2. `checksums.txt.sigstore.json` is among the release assets: `gh release view <tag> --json assets --jq '.assets[].name' | grep sigstore`.
3. The SBOM attestation is in the registry: `docker buildx imagetools inspect ghcr.io/blackbirdworks/semaphore:<tag> --format '{{ json .SBOM }}'` prints an SPDX document (the snapshot build does not pass `--attest`, so only a real push shows it).
4. The provenance attestation of an image digest exists: `gh attestation verify oci://ghcr.io/blackbirdworks/semaphore@<digest> --repo BlackbirdWorks/semaphore`.
5. The certificate identity strings are right: `cosign verify ... | jq '.[0].optional.Subject'` (or the certificate of the bundle) must show `https://github.com/BlackbirdWorks/semaphore/.github/workflows/release.yml@refs/heads/main` (bump run) or `...@refs/tags/<tag>` (pushed tag), matching the regexp in the workflow (`IDENTITY` in `release.yml`) and in the user guide.
6. Parallel writes: the `images` jobs sign distinct digests, so referrer tags should not collide; confirm that every digest of the release has a signature (the `verify` job does this for all of them).
7. On cosign v2.6 the user guide commands were tried only with test-key signatures; run the guide's image and `verify-blob` commands once with cosign v2.6.x against this release and update the guide if a flag is needed.

## Tool pins to bump

Release tools are pinned to exact versions in `.github/workflows/release.yml` (`env:` at the top). Dependabot cannot update them (they are plain values, not action or module versions), so bump them by hand, together with the checks below:

| Tool | Where | When bumping |
|---|---|---|
| GoReleaser | `GORELEASER_VERSION` | run `goreleaser check` and a local snapshot (`goreleaser release --snapshot --clean --skip=publish,sign`) with that version. `ci.yml` keeps `~> v2` for its `goreleaser check`, which warns early about a newer version. |
| cosign | `COSIGN_VERSION` | keep the user guide "cosign version" paragraph true (the signature format depends on it); `sigstore/cosign-installer` in the workflow is updated by Dependabot and its default cosign version is overridden by this pin. |
| govulncheck | `GOVULNCHECK` in `Taskfile.yml` | `task vuln` |

`semaphore --version` (or `-v`) and `semaphore-cli --version` print the name and version, commit, build date, Go version and FIPS 140 mode, and exit without reading any configuration.

- The version is also returned in the `X-SEMAPHORE-VERSION` response header and exposed by the `semaphore_build_info` metric.
- `go version -m <binary>` shows the `-X main.version=` linker flag.

## Roll back or delete a bad release

- Mark the GitHub Release as a draft or delete it (`gh release delete v0.1.0 --yes`) and delete
  the tag (`git push origin :refs/tags/v0.1.0`). Do this only if nobody can have used it: the Go
  module proxy and the container registry cache what they saw.
- A Go module version, once fetched through `proxy.golang.org`, cannot be removed and the tag
  must never be moved. Publish a fixed release with the next `minor` bump (`v0.2.0`; there is no `patch`
  bump) and add a `retract` directive to `go.mod` for the bad one.
- Images: delete the bad version tags in the package settings (or `gh api -X DELETE
  /orgs/BlackbirdWorks/packages/container/semaphore/versions/<id>`), and re-point `latest` by
  re-running the workflow of the previous good tag (`gh workflow run release.yml --ref <tag> -f release_tag=<tag> -f dry_run=false`
  republishes it, tags included).
- A failed run that stopped half-way (images pushed, release not created): fix the cause and
  re-run the failed jobs of that run (`gh run rerun <run-id> --failed`). Re-publishing the tag runs GoReleaser again: it rebuilds the images (new digests, the old ones stay in the registry) and, when the release already exists, cannot upload its files again. Use it only when the GitHub Release was not created (`release_tag` runs must be started on the tag):

  ```shell
  gh workflow run release.yml --ref v0.1.0 -f release_tag=v0.1.0 -f dry_run=false
  ```

  - `gh workflow run --ref` accepts a tag; the workflow rejects `release_tag` runs started on any other ref because attestations record the run's source commit (running on `main` would record the wrong commit).
  - `bump` is ignored and the tag is never created or moved. If the failed run already created the tag, do not run another bump (that would create the next version). Use the CLI, as the web "Use workflow from" picker may not list tags.
  - Because a run on a tag executes `release.yml` as stored at that tag, fixes merged to `main` afterward do not apply. If `release.yml` itself is broken at that tag, fix it on `main` and cut a new release with a new bump instead of moving the tag.

## First version

The first release is `v0.1.0`: when the repository has no stable `vMAJOR.MINOR.PATCH` tag, the workflow produces
`v0.1.0` for any bump. The Go module path stays free of a `/v2` suffix until `v1.0.0` is decided. Supported platforms
are 64-bit only (`amd64` and `arm64`).

The release workflow reads only the tags of this repository (`v0.1.0` gives `0.1.0` and the image tags `v0.1.0`,
`v0.1`, `v0` and `latest`). Do not push or fetch the tags of the original project into this repository.

## Secrets and permissions

The workflow uses `secrets.GITHUB_TOKEN` only:

- `plan` and `dry-run`: `contents: read`
- `create tag`: `contents: write` (pushes the tag; the token is passed to that single `git push` and not stored in the checkout)
- `release`: `contents: write` (creates release), `packages: write` (pushes images), `id-token: write` (keyless OIDC identity for the cosign signatures and the attestations), `attestations: write` (provenance attestations)
- `images` (one job per image digest): `contents: read`, `packages: write` (the signature and the attestation are stored next to the image), `id-token: write`, `attestations: write`
- `verify`: `contents: read`, `packages: read`, `attestations: read`
- `deploy-docs`: runs in parallel with `release`, calling `.github/workflows/docs.yml` with `contents: read`, `pages: write`, and `id-token: write` to publish `docs/` to GitHub Pages for stable releases
- `vuln.yml` (weekly `task vuln`): `contents: read`; the `report` job, which opens, updates or closes the one "govulncheck: reachable vulnerability" issue (only for a finding, exit code 3 of govulncheck; any other failure just fails the run), has `issues: write` and nothing else
- `ci.yml`: no secrets other than optional `CODECOV_TOKEN`
