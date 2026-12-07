![PHOTON — A modular core for connected applications](assets/brand/photon-readme-banner.svg)

<p align="center"><a href="README.md">English</a> · <a href="README.ru.md">Русский</a></p>

---

**Photon** is a high-performance, modular Go core and adaptive resilient transport stack for distributed, end-to-end encrypted communications featuring **MLS (RFC 9420)** group cryptography, **AES-256-GCM** encrypted local state, **Ed25519** device trust, capability-enforced untrusted plugin isolation, and low-latency multipath delivery across **QUIC**, **TCP**, and **P2P (ICE / DTLS / SCTP)**.

## Overview

Distributed communication clients often tangle storage engines, cryptographic state machines, network sockets, and third-party extensibility inside platform-specific application code, making cross-platform consistency, replay protection, and key continuity difficult to verify. Photon addresses this by isolating all protocol-critical persistence, device identity, MLS end-to-end encryption, durable event delivery, and extension governance inside a strictly hexagonal Go core (`photon-core`) exposed to native hosts exclusively through a frozen 12-symbol C ABI (`photon-bindings/c`). Domain services depend solely on abstract port interfaces (`photon-core/ports`), separating cryptographic guarantees, untrusted plugin code, and server infrastructure cleanly.

---

## Architecture & Trust Boundaries

Photon is structured around **Hexagonal Architecture (Ports & Adapters)**, process-isolated extension execution, and a minimal C ABI boundary:

```
Native Client (Android JNI / Desktop / C Host)
   │  (1) Frozen C ABI (photon-bindings/c/photon_core.h — opaque handles, ABI 1.1)
   ▼
Photon Core (photon-core/services/) ──► MLS Engine (photon-core/adapters/mlsgo/: RFC 9420)
   │  (2) Hexagonal Ports (photon-core/ports/)
   ├──► Adapters (photon-core/adapters/): bbolt | aesgcm | ed25519 | mlsgo | quic | tcp | pion | mediafs | googleoidc
   │
   └──► Secure Plugin Runtime (photon-plugin-runtime/)
           │  (3) Capability-checked framed IPC (no core imports downstream)
           ▼
        Untrusted Plugin (photon-plugin-sdk/ — Go stdlib only, zero external deps)
```

### Modules & Directories

| Component | Directory | Responsibility | Reference |
|---|---|---|---|
| **Hexagonal Ports** | [`photon-core/ports/`](photon-core/ports/) | Frozen interface contracts (`Storage`, `Crypto`, `Identity`, `IdentityProvider`, `Transport`, `P2P`, `Media`, `Plugin`, `Notification`) | [`photon-core/README.md`](photon-core/README.md) |
| **Adapters** | [`photon-core/adapters/`](photon-core/adapters/) | Concrete implementations: `bbolt`, `aesgcm` (AES-256-GCM), `ed25519`, `mlsgo` (**MLS RFC 9420**), `quic`, `tcp`, `pion` (ICE/DTLS/SCTP + channel binding), `mediafs`, `googleoidc` | [`ARCHITECTURE.md`](ARCHITECTURE.md) |
| **Core Services** | [`photon-core/services/`](photon-core/services/) | Protocol & E2EE state machines: `e2ee` & `e2eeclient` (MLS/devlog/KT), `eventdelivery` (durable ACK v2), `recoverycatalog`, `transportmanager`, `autodial`, `session`, `dispatcher`, `enrollment`, `media`, `p2phost`, `diag`, `account` | [`photon-core/README.md`](photon-core/README.md) |
| **Plugin Runtime** | [`photon-plugin-runtime/`](photon-plugin-runtime/) | Manifest parser, capability enforcement (`permissions/`), process supervisor, Linux sandbox hooks, and IPC bridge (`coreops/`) | [`photon-plugin-runtime/README.md`](photon-plugin-runtime/README.md) |
| **Plugin SDK** | [`photon-plugin-sdk/`](photon-plugin-sdk/) | Zero-dependency Go client SDK running inside untrusted plugin processes over framed IPC | [`photon-plugin-sdk/README.md`](photon-plugin-sdk/README.md) |
| **C ABI & JNI / JVM** | [`photon-bindings/`](photon-bindings/), [`photon-sdk/`](photon-sdk/) | Frozen C shared library (`photon_core.h`) with epoch-guarded handle registry, JNI wrapper, and Kotlin SDK (`dev.photon.sdk`) | [`photon-bindings/c/README.md`](photon-bindings/c/README.md) |
| **Test Server & Devtools** | [`photon-core/tests/`](photon-core/tests/), [`photon-developer-tools/`](photon-developer-tools/) | Local test QUIC server (`transportlab/bridgesim`), multi-process P2P slice harness (`p2pslice`), and live inspector tools (`photon-devtools-core/`) | [`ARCHITECTURE.md`](ARCHITECTURE.md) |

### Trust Boundaries

1. **Core ↔ Untrusted Plugins (Capability-Enforced IPC):** `photon-plugin-sdk` imports only the Go standard library. Plugins run in separate OS processes and communicate exclusively over framed IPC (`ipc/`); `photon-plugin-runtime` verifies explicit manifest grants (`storage.read`, `storage.write`, `identity.read`, `identity.sign`, `crypto.use`) on every request.
2. **Core ↔ Native Hosts (Frozen C ABI):** Native JVM/Android and desktop callers link only `libphoton_core.so` and its 12 exported `Photon_*` symbols in `photon_core.h`, preventing cross-runtime pointer aliasing and preserving binary stability across releases.
3. **Device ↔ Network Nodes (Zero-Server-Trust Cryptography):** Adaptive resilient transport (`autodial` + `transportmanager` across IPv6/IPv4 QUIC TLS 1.3 and TCP fallback) uses TLS-exporter-bound Ed25519 device authentication, while message confidentiality, group membership (`devlog` + Key Transparency), and P2P sessions (`RFC 5705` channel binding + Ed25519) remain strictly end-to-end.

---

## Quickstart

**Prerequisites:** Go `1.26+` and a C compiler (`gcc`, required for cgo C ABI verification).

### 1. Verify End-to-End Multi-Process P2P (ICE / DTLS / SCTP) & MLS E2EE

```sh
# Spawns two real OS processes exchanging Ed25519 identities, DTLS channel-bound
# SCTP frames, half-close handling, and verifies MLS RFC 9420 group operations:
(cd photon-core && go test -v ./tests/p2pslice -run 'TestAcceptanceEchoAndDisconnect|TestCleanShutdownHalfClose' && go test -v ./adapters/mlsgo/...)
```

### 2. Verify Core, Isolated Plugin Runtime & Frozen C ABI

```sh
(cd photon-plugin-sdk && go test ./...) && \
(cd photon-plugin-runtime && go test ./manifest/... ./permissions/... ./ipc/... ./tests/integration/...) && \
(cd photon-bindings/c && go test .)
```

*(To exercise the local QUIC transport test harness across simulated loss/jitter or manual loopback, see [`photon-core/tests/transportlab/bridgesim/`](photon-core/tests/transportlab/bridgesim/) and [`photon-core/tests/p2pcheck/`](photon-core/tests/p2pcheck/).)*

---

## Go Modules & Versioning

Released Go modules are versioned independently via `<module-dir>/vX.Y.Z` Git tags (checked on every push by [`tools/versioning/check_versions.py`](tools/versioning/check_versions.py)); see [`VERSIONING.md`](VERSIONING.md).

| Module | Release Tag | Depends On |
|---|---|---|
| `github.com/wiloris/photon/photon-core` | `photon-core/vX.Y.Z` (`v0.1.0`) | — |
| `github.com/wiloris/photon/photon-plugin-sdk` | `photon-plugin-sdk/vX.Y.Z` (`v0.1.0`) | — (zero dependencies) |
| `github.com/wiloris/photon/photon-plugin-runtime` | `photon-plugin-runtime/vX.Y.Z` (`v0.1.0`) | `photon-core`, `photon-plugin-sdk` |
| `github.com/wiloris/photon/photon-bindings/c` | `photon-bindings/c/vX.Y.Z` (`v0.1.0`) | `photon-core` |
| `github.com/wiloris/photon/photon-core/tests/transportlab/bridgesim` | unversioned test server | — |

---

## Current Milestones & Roadmap

| Workstream | Status | Capabilities & Next Steps |
|---|---|---|
| **Hexagonal Core & C ABI** | Implemented | Frozen `ports/`, encrypted `bbolt` storage, `aesgcm` & `ed25519` adapters, C ABI 1.1 (`photon_core.h`) & JNI bridge |
| **Adaptive Resilient Transport** | Implemented | QUIC (TLS 1.3) + TCP framing adapters, TLS exporter auth, `autodial` low-latency multipath routing & `transportmanager` |
| **P2P Transport (`adapters/pion`)** | Direct & Relay Verified | ICE + DTLS + SCTP without SDP bloat, mutual Ed25519 + DTLS channel binding; next: symmetric-NAT relay benchmarking |
| **Secure Plugin Runtime & SDK** | Implemented (Linux sandbox) | Manifest validation, capability `Authorizer`, supervisor lifecycle state machine, framed IPC, zero-dep SDK |
| **MLS Group E2EE & Continuity** | Core Implemented | RFC 9420 (`adapters/mlsgo`), device journal (`devlog`), Key Transparency (`kt`), durable event delivery v2; next: staged group recovery hardening |
| **Multi-Region & Replication Benchmarks** | Next Milestone | Cross-region QUIC/TCP multipath stress benchmarks, PostgreSQL primary/replica failover validation, and encrypted media pipeline scaling |

---

## Contributing & Security

Contributions require accepting the [Contributor License Agreement](CLA.md) prior to merge; see [`CONTRIBUTING.md`](CONTRIBUTING.md). Please report security vulnerabilities privately via [`SECURITY.md`](SECURITY.md) rather than opening public issues.

## License

GNU Affero General Public License version 3 only (**`AGPL-3.0-only`**); later versions are not offered. Copyright holder: `wiloris`. Full text in [`LICENSE`](LICENSE), third-party attributions in [`THIRD_PARTY_LICENSES.md`](THIRD_PARTY_LICENSES.md), and notices in [`NOTICE`](NOTICE).
