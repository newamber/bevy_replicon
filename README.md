> [!NOTE]
> **About this fork**
>
> This fork changes how the server collects and sends replication changes, so that one server can keep
> a steady tick rate with a few thousand connected clients. It is published as a reference for anyone
> who runs into the same problem. **We will not open pull requests from it** (see below).
>
> **Background.** Upstream replicon decides, for every changed entity, whether each connected client
> should receive it. That design is simple and correct, and it is a good fit for the common case of
> tens or a few hundred clients. In our server, where each client only sees the entities around it,
> the per-pass cost still grew with *all* clients times *all* changed entities, and above roughly a
> thousand clients the send pass took longer than the tick. This is tracked upstream in
> [#799](https://github.com/simgine/bevy_replicon/issues/799).
>
> **What the fork changes** (server side only; the client is unchanged):
>
> - Work is driven by what changed: each pass starts from changed, spawned and despawned entities and
>   visits only the clients that hold or can see them, instead of every client.
> - Each replicated entity keeps the list of clients that hold it, which replaces per-client scans
>   for despawns, removals and cleanup.
> - An allow-list visibility scope (`VisibilityWriter`): the application grants
>   and revokes visibility per (entity, client) incrementally, for example from a spatial grid, so
>   visibility no longer has to be evaluated against every client.
> - Planning, serialization and packing are separate stages; component snapshots and diffs are
>   serialized once per entity and shared by every client that needs them.
> - Planning is sharded by client and runs on the compute task pool.
> - Development-only operation counters and per-stage spans (`op_counters`, `pass_spans`) to measure
>   the above; builds without debug assertions reject them.
>
> **API changes.** `ClientVisibility::set` still works, but its writes are queued and applied at the
> start of `ServerSystems::Send`; `ClientVisibility::get` is deprecated and returns an empty mask,
> because visibility is now stored per entity. New public items: the `server::visibility::grants`
> module (`VisibilityGrants`, `VisibilityWriter`, `VisibilityWrite`, `VisibilityWriteQueue`), the
> `apply_visibility_writes` system, the `PlanShards` resource, and the development-only
> `ReplicationOps` counters behind the features above.
>
> **How we measured.** A headless game server with a 20 Hz fixed tick, and simulated clients that
> log in, walk, fight and idle over UDP (lightyear 0.31 transport), all on one machine: a Mac mini
> (Mac16,10, Apple M4, 10 cores, 16 GB) on macOS 27.2 (26B123), rustc 1.100, Bevy 0.20.1, upstream
> replicon 0.45.7 against this fork (the fork is based on 0.45.8, which only adds a client-side fix,
> [#798](https://github.com/simgine/bevy_replicon/pull/798)). Server and simulated clients share the machine, so the clients'
> own CPU use (about 1.5 cores at 1000 clients) is part of the setup. Each run lasts 180 s
> and is read over its steady window. The two sides alternate in the same session on an otherwise idle
> machine. Every side is built from its own commit. Timings come from release builds; per-system
> numbers come from `tracing` spans and Tracy captures. The "before" side is upstream 0.45.7 with the
> server's earlier visibility code; the "after" side is this fork plus the matching visibility code on
> the server, so the gains are for the two together.
>
> | Clients | Measure | Upstream 0.45.7 | This fork |
> |---|---|---|---|
> | 500 | Average frame time | 18.4 ms | 2.9 ms |
> | 500 | Server main thread busy | 92% | 41% |
> | 1000 | Ticks per second (target 20) | 15.5 | 20.0 |
> | 1000 | Average frame time | 321 ms | 14.1 ms |
> | 1000 | `collect_changes` per pass | 248 ms | 20 ms |
> | 1000 | Server memory (RSS) | 373 MiB | 287 MiB |
> | 2000 | Ticks per second (target 20) | not sustained | 20.0 |
>
> **Using this fork.** The fork keeps the crate name and version of the upstream release it is based on,
> so the simplest way to try it is to patch `bevy_replicon` for your whole dependency graph. That also
> covers crates that depend on replicon themselves, such as messaging backends:
>
> ```toml
> [patch.crates-io]
> bevy_replicon = { git = "https://github.com/newamber/bevy_replicon", rev = "<commit>" }
> ```
>
> Pin a `rev` rather than following `master`, because `master` moves when upstream releases are merged
> in. Your own dependency stays `bevy_replicon = "0.45"`. To get the allow-list visibility, register
> an entity scope with `FilterRegistry::register_scope::<Entity>(.., ScopeLifetime::WhileVisible)`,
> then use the `VisibilityWriter` system parameter instead of `ClientVisibility::set`: `attach` the
> scope bit to an entity, and `grant` or `revoke` it per client as they come into or leave range. The development-only
> features are `op_counters` (operation counts per send pass) and `pass_spans` (`tracing` spans per
> stage); enable them only in development builds.
>
> **Maintenance plan.** We will try to follow every upstream release and merge it into this fork.
> When upstream diverges far enough that keeping up would mean redesigning the fork (many conflicts,
> or a different direction for the same problem), we will stop maintaining it, switch our own project
> back to upstream, and archive this repository as a read-only reference. If upstream solves the
> problem in its own way, that is the outcome we hope for.
>
> **Authorship and contributions.** Most of the ideas behind these changes were worked out by the
> maintainer of this fork. Because of limited time, the implementation was written mainly by Claude
> (an AI model by Anthropic) under the maintainer's direction and review. The Bevy community asks that
> AI-generated work not be submitted upstream, so we will not open pull requests from this fork and do
> not want to add review load for the upstream maintainers. If you hit the same problem, you are welcome
> to read and borrow from the changes here, and please follow
> [#799](https://github.com/simgine/bevy_replicon/issues/799) for upstream progress.

# Bevy Replicon

[![crates.io](https://img.shields.io/crates/v/bevy_replicon)](https://crates.io/crates/bevy_replicon)
[![docs.rs](https://docs.rs/bevy_replicon/badge.svg)](https://docs.rs/bevy_replicon)
[![license](https://img.shields.io/crates/l/bevy_replicon)](#license)
[![codecov](https://codecov.io/gh/simgine/bevy_replicon/graph/badge.svg?token=N1G28NQB1L)](https://codecov.io/gh/simgine/bevy_replicon)

A server-authoritative replication crate for [Bevy](https://bevyengine.org).

If you are new to networking, see [glossary](https://gist.github.com/maniwani/f92cc5d827b00163f5846ea7dcb90d44) and
[What kind of networking should X game use?](https://github.com/bevyengine/bevy/discussions/8675).

## Features

- Automatic world replication.
- Remote events and triggers.
- Authorization support.
- Control over client visibility of entities and components.
- Specify which entities should be replicated in sync using ECS relationships.
- State serialization based on replication rules.
- Customizable serialization and deserialization even for types that don't implement `serde` traits (like `Box<dyn Reflect>`).
- Abstracts game logic to support singleplayer, client, dedicated server, and listen server configurations simultaneously.
- No builtin I/O, can be used with any messaging library. See [messaging backends](#messaging-backends) for already available integrations.
- Heavily optimized.
- Robust, with high test coverage.
- Supports `no_std` and environments without atomic CAS, such as thumbv6m.
- Hackable. See [ecosystem](#ecosystem).

## Getting Started

Check out the [quick start guide](https://docs.rs/bevy_replicon).

For examples navigate to the [`example_backend`](example_backend) (because you need I/O in order to run them).
[Messaging backend](#messaging-backends) repositories usually also contains the exact same examples, but with backend initialization adapted to each backend's API.

You can also:

- Watch [my talk at Bevy Meetup #9](https://www.youtube.com/watch?v=aDsVFmXD2cc)
- Read [this great article](https://www.hankruiger.com/posts/adding-networked-multiplayer-to-my-game-with-bevy-replicon) _(not mine)_

Have any questions? Feel free to ask in the dedicated [`bevy_replicon` channel](https://discord.com/channels/691052431525675048/1090432346907492443) in Bevy's Discord server.

## Ecosystem

Depending on your game, you may need additional features. We provide an API that allows external crates to integrate with Replicon or to be built on top of it.

> [!WARNING]
> Ensure that your `bevy_replicon` version is compatible with the used crate according to semantic versioning.

#### Messaging backends

- [`bevy_replicon_renet`](https://github.com/simgine/bevy_replicon_renet) - integration for [`bevy_renet`](https://github.com/lucaspoffo/renet/tree/master/bevy_renet).
- [`bevy_replicon_renet2`](https://github.com/UkoeHB/renet2/tree/main/bevy_replicon_renet2) - integration for [`bevy_renet2`](https://github.com/UkoeHB/renet2/tree/main/bevy_renet2).
- [`bevy_replicon_quinnet`](https://github.com/Henauxg/bevy_replicon_quinnet) - integration for [`bevy_quinnet`](https://github.com/Henauxg/bevy_quinnet).
- [`aeronet_replicon`](https://github.com/aecsocket/aeronet/tree/main/crates/aeronet_replicon) - integration for [`aeronet`](https://github.com/aecsocket/aeronet).
- [`bevy_replicon_matchbox`](https://github.com/Occuros/bevy_replicon_matchbox) - integration for [`matchbox`](https://github.com/johanhelsing/matchbox).

#### Interpolation and/or rollback

- [`bevy_rewind`](https://github.com/NiseVoid/bevy_rewind) - server-authoritative rollback inspired by Rocket League.

#### Unmaintained

- [`bevy_replicon_repair`](https://github.com/UkoeHB/bevy_replicon_repair) - preserves replicated client state across reconnects.
- [`bevy_replicon_attributes`](https://github.com/UkoeHB/bevy_replicon_attributes) - ergonomic visibility control through client attributes and entity/event visibility conditions. An extension of this crate's raw client visibility API.
- [`bevy_replicon_snap`](https://github.com/Bendzae/bevy_replicon_snap) - snapshot interpolation and client-side prediction.
- [`bevy_timewarp`](https://github.com/RJ/bevy_timewarp) - a rollback library that buffers component state. See [this instruction](https://github.com/RJ/bevy_timewarp/blob/main/REPLICON_INTEGRATION.md) about how to integrate.
- [`bevy_bundlication`](https://github.com/NiseVoid/bevy_bundlication) - automates the creation of replication rules for bundles.

## Bevy compatibility

| bevy   | bevy_replicon |
| ------ | ------------- |
| 0.20.0 | 0.45          |
| 0.19.0 | 0.41-0.44     |
| 0.18.0 | 0.38-0.40     |
| 0.17.0 | 0.36-0.37     |
| 0.16.0 | 0.33-0.35     |
| 0.15.0 | 0.29-0.32     |
| 0.14.0 | 0.27-0.28     |
| 0.13.0 | 0.23-0.26     |
| 0.12.1 | 0.18-0.22     |
| 0.11.0 | 0.6-0.17      |
| 0.10.1 | 0.2-0.6       |
| 0.10.0 | 0.1           |

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT License](LICENSE-MIT) at your option.
