# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.2.0] - 2026-12-12

### Security

- Redirects to another host or scheme are now refused. Go drops the
  `Authorization` header on a cross-host redirect but replays the body of a
  `307`/`308`, which would have sent a session token or password digest to the
  redirect target.
- TLS 1.3 is now the minimum protocol version for every connection.
- The key exchange is restricted to an explicit list of groups: the hybrid
  post-quantum groups (`X25519MLKEM768`, `SecP384r1MLKEM1024`,
  `SecP256r1MLKEM768`) are preferred, with classical P-384, P-521 and X25519 as
  fallback. Classical P-256 is no longer offered.
- A hybrid post-quantum key exchange is **required** on the API host, the only
  host that receives credentials. If the server negotiates a classical group
  the handshake is aborted before any request is sent. Download hosts, which
  never receive credentials, may still fall back to a classical group.
- Download links returned by `getfilelink` are validated: the path must be
  absolute and each host must be a bare `host[:port]`.
- The importer skips remote entries whose name is empty, `.`, `..`, or contains
  `/` or a NUL byte, so a hostile listing cannot escape the imported tree.
- The storage connector rejects a read range whose `offset + length` overflows
  instead of converting it to a negative offset.
- Go toolchain raised to 1.26.12 and dependencies upgraded (`golang.org/x/net`,
  `klauspost/compress`, `kloset` and others) to clear every vulnerability
  reported by `govulncheck`.

### Fixed

- Reads now see the connector's own recent writes. Some pCloud API servers
  serve `getfilelink` and `listfolder` from a view that lags about a second
  behind a write, which made a freshly created repository fail with
  `File not found` or a listing miss a file that had just been uploaded. The
  client remembers what it wrote or deleted in the last 15 seconds and retries
  a read that contradicts it.

### Changed

- With `debug=true`, the log shows the negotiated TLS version and key exchange
  group of each request.
- A custom HTTPS `endpoint` must also support a hybrid post-quantum key
  exchange.

### Development

- CI: actions pinned by commit SHA, tool versions pinned, weekly scheduled run,
  `go mod verify` and `go mod tidy -diff`, `gosec`, `govulncheck` and
  `staticcheck` also run with the `live` build tag, 90 % coverage threshold,
  fuzz smoke run, and a live job against pCloud when the secrets are set.
- Dependabot keeps Go modules and GitHub Actions up to date.
- New `make sec` and `make test-live-keychain` targets; the latter reads the
  OAuth token from the macOS Keychain.
- New tests for the redirect policy, the TLS policy, entry-name filtering and
  lagging API servers.

## [1.1.0] - 2026-10-17

### Fixed

- Hardened the importer, exporter and storage connectors.

### Added

- GitHub Actions workflow and quality targets (`make lint`, `make vuln`,
  `make validate`).
- Documentation of authentication, the security model and known limitations.

### Changed

- Test suite rewritten around an in-process fake pCloud server.

## [1.0.0] - 2026-10-17

### Added

- Initial release: importer, exporter and storage connectors for pCloud (US
  and EU regions).
- Local cache of immutable packfiles and states, and TLS session resumption.

[1.2.0]: https://github.com/sosoihd/plakar-pcloud/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/sosoihd/plakar-pcloud/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/sosoihd/plakar-pcloud/releases/tag/v1.0.0
