# Local twitch-irc patch

This directory contains twitch-irc 5.0.1 from `robotty/twitch-irc-rs` (MIT license; see `LICENSE`). Rustlog needs Twitch's `twitch.tv/membership` capability to receive other users' JOIN/PART events. The upstream 5.0.1 client only requests `twitch.tv/tags` and `twitch.tv/commands`, so `src/connection/event_loop.rs` has one local change to request `twitch.tv/membership` as well.

Keep this patch minimal and re-check it when updating the vendored version.
