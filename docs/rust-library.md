# Rust library API design

Embedding applications open a Siphon database by passing its path to `Siphon::open(path)`. They can select the same database as the CLI to share follows, upload state, and presets.

The library provides synchronous operations for the existing creator, refresh, upload, download, cookie, and preset workflows. Hosts manage background jobs as described in [ADR 0003](adr/0003-run-background-jobs-as-local-processes.md).

A batch refresh reports each creator’s outcome, including individual failures. An error that prevents the refresh from starting is returned as an operation error.

Foreground downloads discard yt-dlp stdout and stderr by default. Hosts can route each stream independently to a file or pipe. Media written to stdout streams directly to its destination.

Consumers add `siphon` as a Cargo Git dependency pinned to a release tag or as a local path dependency pointing to the repository root.
