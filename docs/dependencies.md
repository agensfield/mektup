# Runtime dependencies and notices

This inventory describes the current v1 integration shape: the app-server
transport, journal, CLI, and compatibility packages are built from the Go
module at `go/`. It is an implementation/release record, not a promise that a
future dependency graph will remain unchanged.

## Runtime-linked inventory

The release notice generator uses `GOPROXY=off GOSUMDB=off go list -deps
-json ./...` and follows each linked package's `Module` record. It separately
uses `go list -m -json all` to identify direct module requirements. Standard
library packages and the main module are excluded.

The current integration versions are:

| Module | Version | Edge | License source |
| --- | --- | --- | --- |
| `github.com/gorilla/websocket` | `v1.5.3` | direct | `LICENSE` |
| `golang.org/x/mod` | `v0.40.0` | direct | `LICENSE` |
| `modernc.org/sqlite` | `v1.59.0` | direct | `LICENSE`, `LICENSE-SQLITE`, `LICENSE-SQLITE_VEC` |
| `github.com/dustin/go-humanize` | `v1.0.1` | transitive | `LICENSE` |
| `github.com/google/uuid` | `v1.6.0` | transitive | `LICENSE` |
| `github.com/mattn/go-isatty` | `v0.0.24` | transitive | `LICENSE` |
| `github.com/ncruces/go-strftime` | `v1.0.0` | transitive | `LICENSE` |
| `github.com/remyoudompheng/bigfft` | `20230129092748-24d4a6f8daec` | transitive | `LICENSE` |
| `golang.org/x/sys` | `v0.47.0` | transitive | `LICENSE` |
| `modernc.org/libc` | `v1.75.7` | transitive | `LICENSE`, `LICENSE-3RD-PARTY.md` |
| `modernc.org/mathutil` | `v1.7.1` | transitive | `LICENSE` |
| `modernc.org/memory` | `v1.12.1` | transitive | `LICENSE`, `LICENSE-GO`, `LICENSE-LOGO`, `LICENSE-MMAP-GO` |

The module graph also contains build or optional dependencies that are not
runtime-linked by `go list -deps` for the current packages, such as
`github.com/google/pprof`, `github.com/hashicorp/golang-lru/v2`, modernc
compiler packages, `golang.org/x/tools`, and `golang.org/x/sync`. They remain
subject to dependency review when the linked package set changes, but are not
listed as shipped runtime notices until the binary links them.

## License policy

The generator reads license and notice files from the exact module source
directories selected by Go. It currently allows MIT, BSD-2-Clause, BSD-3-Clause,
Apache-2.0, ISC, public-domain text, and named attribution notices. It fails
closed when a linked module has no recognizable license/notice file or its
license text does not match an allowed class. This is a release gate, not a
substitute for legal review.

Composite files such as `LICENSE-3RD-PARTY.md` are classified as bundled
upstream notices and retained verbatim rather than forced into one SPDX label.

`modernc.org/libc`, `modernc.org/memory`, and `modernc.org/sqlite` ship more
than one notice file. The generator retains every matching `LICENSE*`,
`COPYING*`, and `NOTICE*` file, including SQLite's public-domain notice and
the `LICENSE-3RD-PARTY.md` / logo / mmap attributions. It does not flatten or
rewrite those texts.

## Deterministic generation and archive policy

Run:

```sh
make notices
```

The command writes `THIRD_PARTY_NOTICES.md` at the repository root. It sorts
modules and notice filenames, uses no timestamps, and refuses to access the
network. A clean machine must prefetch the exact `go.sum` inputs first:

```sh
(cd go && go mod download)
make notices
```

The GoReleaser `before` hook runs the same generator, after the release job's
explicit module-prefetch step. Archives include `LICENSE`, the generated
`THIRD_PARTY_NOTICES.md`, and the release/architecture documentation. The
repository's MIT `LICENSE` is therefore present alongside, but not merged into,
the dependency notices.

## Contract validator setup

Contract JSON validation uses the committed `package.json` and
`package-lock.json` closure for `ajv-cli` `5.0.0`. On a clean checkout, install
that exact closure with:

```sh
npm ci --ignore-scripts --no-audit --no-fund
./scripts/validate-contract-json.sh
```

The validator script invokes only `node_modules/.bin/ajv`; it does not run
`npx`, resolve a mutable package tag, or access the network. CI performs the
networked `npm ci` installation as a distinct step before running validation.

The Ajv CLI dependency on `fast-json-patch` is overridden to patched 3.1.1
for [GHSA-8gh8-hqwg-xf34](https://github.com/advisories/GHSA-8gh8-hqwg-xf34).
The lockfile pins `fast-uri` 3.1.9, the patched 3.x release for four URI
parsing/normalization advisories. It is a transitive Ajv build-tool dependency,
not part of the Go executable. See the [upstream security release](https://github.com/fastify/fast-uri/releases/tag/v3.1.9).

Ajv CLI's `glob` dependency is scoped to 14.0.6, with `minimatch`
pinned to 11.0.10 inside that dependency. Both pins are build-tool only. Ajv CLI uses
only the retained CommonJS `hasMagic` and `sync` exports. Full contract fixtures
and quoted-glob positive/negative CLI smoke checks pass with this override.
The locked validator graph requires Node 20 or 22+; some transitive packages
have a stricter engine range than glob itself.
See [GHSA-g3hv-75wg-m249](https://github.com/advisories/GHSA-g3hv-75wg-m249).
This is a build-tool dependency update; no exploit of Mektup was reproduced.

The prior `sprintf-js` exception is retired: [GHSA-hp3w-g68c-fv3c](https://github.com/advisories/GHSA-hp3w-g68c-fv3c)
was withdrawn upstream on October 22, 2026. No incompatible js-yaml override
was introduced. The November 2 lockfile audit reports zero vulnerabilities.
CI audits this locked validator graph at moderate severity or above before
running the offline contract fixtures.

## Vulnerability scanning

Vulnerability scanning is intentionally separate from archive generation. CI
and the local Make target use `golang.org/x/vuln` `v1.7.0`, the latest pinned
scanner release. Mektup requires patched Go 1.26.12 or Go 1.27.5 and later
patched releases. These versions include the October 2026 standard-library
fixes and the compromised-intermediate blocklist for
[GO-2026-6809 / CVE-2026-111943](https://pkg.go.dev/vuln/GO-2026-6809).
Go 1.27.0 through 1.27.4 remain affected despite satisfying the module's
minimum Go version. CI, release packaging, and the isolated qualification
image use Go 1.26.12. The image also requires Debian's corrected
`ca-certificates` package before its HTTPS download, because updating Go
does not update curl's trust store:

```sh
make govulncheck
```

The command may consult the Go vulnerability database and therefore is not a
reproducibility input for `THIRD_PARTY_NOTICES.md` or GoReleaser archives. A
release record should retain the scan version, database observation date, exit
status, and any accepted findings. A green scan does not prove runtime or
physical app-server acceptance.

The November 2026 build floor includes the standard-library patch for
[GO-2026-6859](https://pkg.go.dev/vuln/GO-2026-6859), reported by the required
symbol-level scan on Go 1.26.10. Go 1.26.11 / 1.27.4 are the patched releases;
the December floor also includes the patches for
[GO-2026-7051](https://pkg.go.dev/vuln/GO-2026-7051) and
[GO-2026-7052](https://pkg.go.dev/vuln/GO-2026-7052). Compatibility
qualification must use the patched image before publication.
