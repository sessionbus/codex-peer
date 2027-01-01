# Sessionbus peers development prerelease

This development/beta build publishes all eight peer archives for Linux and macOS, on amd64 and arm64. It adds Pi and OMP to Claude, Codex, Grok, Qwen, OpenCode, and Kilo. DSH is packaged separately.

## Changes

- All eight public peer commands report the peers release and exact source
  revision without starting the native product. `--native-version` is the
  explicit native-version escape outside lane mode. Stable packaging rejects
  drift between the release tag, central release version, Claude manifest and
  Codex plugin base, and each installed product retains its `SOURCE.txt`.
- Claude can publish before its first prompt by observing the exact native parent registry. The existing native hooks take permanent authority at their first usable report; unavailable registries retain hook-based startup. No dummy turn is generated.

- Claude interactive messages restore the structured envelope used by its compact sender display, instead of displaying native peer-origin prose as an ordinary user message. Native model-input guidance remains Claude's own.
- Codex lane results retain every final-answer item from the exact persisted native turn in item order. Multiple items are separated by one blank line; commentary, tool messages, and other turns remain excluded.
- The unified tool exposes parent tracing through `spawn.trace` and the `trace` action. Tracing defaults to `off`, produces at most one ordinary parent copy for a settled Sessionbus send, and adds no durable policy, history, or replay. It requires the forthcoming trace-aware Sessionbus daemon and every involved hub; these peer declarations alone do not enable it.
- Codex, Claude, Grok, Qwen, Pi, and OMP interactive owners reconnect after public daemon loss or initial absence while preserving the native session. Old calls and deliveries are not replayed. Supersession and native exit remain terminal. OMP Task child peers reconnect independently; lane Workers retain their single connection lifetime.
- Shared MCP and Pi/OMP native tool declarations expose the protocol's closed argument fields. In particular, send accepts message and target/targets, not summary. The SDK retains action-specific validation.
- Worker startup and service honor cancellation through the updated Go SDK. A Worker connection remains a single lifetime and does not reconnect.
- OMP graceful shutdown drains its owned native RPC output and report work before the owner finishes. Startup requests wait until the registry owns the native bridge; cancellation releases and joins the wait.
- Installers select latest stable, falling back to the published development prerelease only while no stable release exists. Explicit versions and mirrors remain supported; checksums are verified before installation.
- Pi and OMP include managed native identity, interactive launch, lane Run, staged delivery, and joined process/private bridge ownership.

## Preview status

Pi and OMP remain preview integrations. Installed evidence establishes Pi normal Run, delivery/Forget, interactive replacement, and startup/resume; OMP zero-input Worker/interactive and core normal Run. Some original fixture runs failed on verifier assumptions and were assessed from preserved evidence; those are not reported as full fixture passes. The detailed record is in [the design and acceptance record](https://github.com/sessionbus/pi-omp/blob/710e5d33369cba4fb9468cd24fea0fe844a0219d/docs/designs/pi-omp-0.5.0/DESIGN.md).

The newly integrated reconnect and schema fixes have deterministic and process-fixture coverage, but fresh installed-product validation is still in progress. Pi admitted interrupt/healthy recovery and OMP staged delivery/Forget remain selected work before removing their preview designation; they do not block a stable peers release that explicitly retains that designation. An OMP native extension writing arbitrary stdout can also invalidate the RPC connection.

This prerelease is available now for testing; publication does not mark the remaining stable acceptance work complete. No interrupted action is retried automatically. Native vendor products, credentials, and the Sessionbus daemon must already be installed separately.

The [v0.5.1 notes](v0.5.1.md) describe the coordinated tracing release and its
daemon compatibility requirements.

## Changes since v0.5.12

- **Interactive Codex: a message is acknowledged when it reaches the peer, and a missed steer is kept.** The receipt for a message to an interactive thread is now `written`, sent as soon as the peer's broker holds the message. It used to be `injected`, sent only after native Codex acknowledged it, and any native failure was reported as `rejected` with no receipt.
  - The broker then steers the turn in progress or starts a turn when the thread is idle, in arrival order.
  - A steer that the native refuses as an invalid request (the turn had just ended, a compaction or review was running, or a human interrupt ended the turn) is kept and handed over again on the next message or change of the thread's turn state. Before, it was lost.
  - A steer or turn start that was sent to the native and failed in any other way, or whose outcome is unknown, is not repeated.
  - The queue is in memory only: 64 messages or 1 MiB per thread and 16 MiB per broker, then `rejected` with `Sessionbus unsent input limit reached`. It ends with the thread's bus presence.
  - Lanes are unchanged.
- **Interactive Codex: a message wakes a thread whose last turn ended in an error.** A peer message for an interactive Codex thread whose last turn ended in an error now starts a turn instead of waiting until a person starts one; this rests on the native Codex 0.162.1 source and has not been observed on a host.

## Codex changes after v0.5.16

Codex now delegates transfer-path binding to the already-pinned common MCP helper at both the interactive broker and native-lane callsites. The private duplicate is removed. The helper body and error text are unchanged: relative paths use that session's native cwd without cleaning symlink or `..` spelling, case-folded path aliases are refused, and caller-owned arguments are not modified. Dependencies, version, permissions and transfer lifecycle are unchanged.

The existing eleven path cases and broker/lane regressions pass. In separate copies, omitting each production callsite's binding independently fails its existing boundary assertion; neither failure is a build error or timeout. Normal and race tests, build, vet, lint, packaging, installer fixture and workflow checks passed on source `1883a707f51de46448934c783cf64ddf61da0300`.

A permanent development installation of that source was exercised with native Codex 0.167.2 and effective route `openai`. One interactive sender and one lane each offered relative `u1.bin` once from different native working directories. Their distinct 1 MiB contents arrived at the receiver's separate destinations with matching operator-checked hashes and completed terminal notices. Each exact transfer ID was accepted once. An Enter-only correction submitted text left in the receiver's composer; no prompt, offer or status call was replayed. The lane's explicit Run and automatic completion-notice Run were both collected and acknowledged before close. Both interactive sessions exited with status 0, and the original process/session identities passed postflight. This is scoped relative-source evidence, not a full matrix or macOS native result. The test host remains on the honestly labelled development build; this change has no standalone release.

On Linux with Codex CLI 0.180.0 and installed peer v0.5.16 (`1dc29a9`),
a peer correction received an `injected` receipt while a managed lane ran
a foreground command. Native history recorded the correction about a quarter
second before the interrupt. The Run returned `interrupted`, and a separate
recovery Run recalled the exact correction from history. This case covers a
steer already recorded before cancellation. It leaves the fate of a still
unrecorded steer and the interactive Escape path open.
