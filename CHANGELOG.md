# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Changed

- `coqui-acp` at `278941f7` (which names coqui-db `624c8519` and agentic-host `ba30127f`), agentic-peer `0f9f5767`, coqui-peer `02f191f3`, coqui-peer-tls `f49e881e`, coqui-peer-webcrypto `3df628d1`, cabuya `3a14c251`, coqui-transport `294c3784` and coqui-transport-web `d29a684b`, each named by revision, so one copy of each builds with the rest of the family and a workspace needs no `[patch.crates-io]` line for them. `rustls` is 0.23.48 in the lock.
- **Breaking:** the command's home variable is `AGENTIC_PEER_HOME` (was `COQUI_AGENTIC_PEER_HOME`) and its default folder is `agentic-peer`, as agentic-peer names them; the old variable and folder are not read. The binding identifier and the `coqui-agentic-peer:` interface address keep their spelling.
- **Breaking:** the link library is renamed from `coqui-link` to `cabuya` (`cabuya::` in Rust, repository `Boriken-Dev/cabuya`); `cabuya::link::Handler`, `cabuya::mux::Mux` and the like replace the `coqui_link` ones. The wire is unchanged.
- **Breaking:** the library is on [`coqui-link`](https://github.com/Boriken-Dev/coqui-link) (`40123baa`) and no longer depends on `coqui-agentic-peer`, whose link code moved there: `mux`, `link`, `peers`, `auth`, `pairing` and `forward` are `coqui_link`'s, so a host imports `coqui_link::link::Handler`, `coqui_link::mux::Mux` and the like. `coqui-agentic-peer` (`161307f9`, its `home`) is a dependency of feature `cli` only, and the loopback endpoint needs `coqui-link`'s `forward`, the command its `sealed`. The wire is unchanged: the binding identifier and `coqui-agentic-peer:` keep their spelling.

### Added

- The binding `https://boriken.dev/a2a/bindings/coqui-agentic-peer/v1` for A2A 1.0, specified in `docs/binding.md`: one `a2a/1` stream per operation, A2A's JSON in JSON-RPC form, service parameters in the request, errors as JSON-RPC errors with `ErrorInfo`, the link's proof as the authentication, and push notifications declared unsupported.
- `Server` and `Agent`: a `link::Handler` for `a2a/1` and the trait a host implements, with capability checks, version and extension checks, and a panic in an agent answered as `InternalError`.
- `Client`: `SendMessage`, `SendStreamingMessage`, `GetTask`, `ListTasks`, `CancelTask`, `SubscribeToTask`, `GetExtendedAgentCard` and the Agent Card over a link's mux, with a stream cut short reported as incomplete.
- `ErrorKind::ALL`: every A2A error type with its code, `ErrorInfo` reason and domain, walked by a test and compared with the table in the binding page.
- `loopback` and `coqui-a2a loopback`: a standard HTTP JSON-RPC and Server-Sent Events endpoint on a loopback address that translates to a link and serves the card at `/.well-known/agent-card.json`. It refuses a non-loopback bind, any `Origin` not listed, what a browser marks as coming from a page, and any `Host` that is not a loopback name. Every request shows a bearer token unless `--no-token` says otherwise, and `--peer` is required unless `--any-paired-peer` says otherwise. Connections, unfinished requests, stalled clients, answers waiting and the time an agent takes to answer are all bounded.
- `vectors/binding.json` and `scripts/sdk-check.mjs`, which runs `@a2a-js/sdk` 1.3.0 through the command.
- `coqui-a2a loopback` proves by its identity's method, Noise or WebCrypto, which coqui-agentic-peer keeps with the identity; a new identity is Noise's.

- `Caller::local` and `Server::call` / `Server::stream`: a host calls its own agent in process and meets the checks a link meets (method, version, required extensions, push notifications, the card's streaming and extended-card capabilities, a panic as `InternalError`), with the same errors. `Server::serve` runs the same checks, in the same order. `Watch::new` and `Watch::close` are public, and `Reply` is the answer of a call.

- Feature `tasks` and `tasks::TaskStore`: the tasks of an agent in memory, for a host that runs work for callers. It creates a task from a message, keeps its status, a bounded history and artifacts, owns each task to the `Caller::peer` that made it (another caller's id is `TaskNotFoundError`, `ListTasks` lists only the caller's), serves a subscriber the task as it is and then each update in order, refuses a message, an update, a subscription and a cancellation after a terminal state, and cuts off a subscriber that falls behind rather than hold up the work. Every limit (tasks, tasks per owner, history, artifacts, artifact bytes, subscribers, queue, page sizes) is a setting of `TaskStore::builder()`, and a cancel hook stops the work.

- `AgentCard::select_skill` and a section of the binding page, "Several agents behind one card": each agent is a `skills` entry whose `id` is its tenant name, and a request chooses one with `tenant`. No tenant is the card's one skill, and an unlisted tenant, no tenant on a card of several and a card of none are `InvalidParamsError` naming only the ids the caller's card lists.

- `Caller::is_local`, `Watch::child` and `TaskStore::inspect` (with `TaskRecord`), and a documented `local:` namespace for local callers.
- `TaskLimits::max_history_bytes` and `max_metadata_bytes`; every limit error names its setting in `ErrorInfo.metadata.limit`.
- A cancel marks the task cancelling before the hook runs, so a terminal state the stopped work reports lands as `CANCELED` and a second cancel runs no hook. A store never drops another owner's task to make room. An empty `tenant`, `contextId` or `pageToken` and a `pageSize` of 0 are unset, `statusTimestampAfter` is parsed as an RFC 3339 instant, and page tokens are opaque. `Server::stream` gives the agent a watch of the call's own, closed when the stream is dropped.

### Changed

- The channel crate is `coqui-transport` (`coqui_transport::{Channel, Failure}`, pinned at `1283116`), replacing `coqui-web-channel`; the command dials with `coqui-transport-web` (`c8df842`, feature `cli`) and coqui-agentic-peer is at `8dad176`, which pins the same. The library's public API is unchanged: its types are generic over `coqui_transport::Channel`.
- The peer family is on `coqui-builder`: coqui-agentic-peer `2966a25`, coqui-peer `984db3d`, coqui-peer-tls `7cbd7ee`, coqui-peer-webcrypto `9146f55` and coqui-acp (tests only) `c15c0ff`, with one copy of each in the graph. The command builds its TLS client with `ClientBuilder::new().server(trust)`, and the tests build a WebCrypto method with `WebCrypto::builder().identity(..)`, whose `build()` can fail with a missing input. No wire, binding message or error changed.
