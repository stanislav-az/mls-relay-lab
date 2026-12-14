# MLS Relay Lab debugger

This TypeScript client shows the relay and three devices in [MLS Relay Lab](../README.md)
side by side. Use the event timeline to trace a submission from the relay's
decision to each recipient's acknowledgment.

## Build and run

Use Node.js, Yarn 4.19.0 (pinned in [package.json](package.json)), and the
[Rust server toolchain](../server/README.md#run). Start in `visualization/`.

```sh
yarn install --immutable
yarn check
yarn build
cd ../server
cargo run -- --serve
```

Open [the debugger](http://127.0.0.1:3000/). The page and API share the same
origin. Opening the root page creates a run at tick 0. Copy the
resulting URL into another tab to follow the same run, or choose **New run**
to start a separate one.

## Read the device cards

| Field | What it shows |
| --- | --- |
| **Epoch** | The group version the device has applied. Compare it with **Relay epoch**. |
| **Applied** | The highest consecutive inbox position the device has processed. |
| **ACK** | The highest position the relay knows the device has processed. |
| **Queued** | The highest inbox position assigned, including acknowledged deliveries. |

Select **Step** to advance one tick. At tick 4, Bob's **Applied** is ahead of
**ACK**. At tick 5, filter the timeline by **Bob** and **Duplicate** to see
the retry. His **ACK** catches up while **Applied** stays put.

**Pause** blocks a device's link without advancing time. **Resume** restores
the scripted link behavior. Try the [Charlie walkthrough](../docs/architecture.md#run-the-browser-debugger)
to see a message arrive before the Welcome he needs to join the group.

## Development

- For changes under [src/](src/), run `yarn check` to type-check, then `yarn build` to emit ES modules into `dist/`. Refresh the page to load them.
- For [HTML](index.html) or [CSS](styles.css) changes, restart `cargo run -- --serve` and refresh. Rust embeds both files at compile time. The [asset handler](../server/src/api/assets.rs) also lists the JavaScript modules the server will serve.
- The [browser session](src/synchronization.ts) uses WebSocket notifications to fetch new events over HTTP. See [live updates and reconnects](../docs/architecture.md#live-updates-and-reconnects) for the protocol and the [browser smoke test](../docs/implementation-plan.md#browser-smoke-test) for a two-tab check.
