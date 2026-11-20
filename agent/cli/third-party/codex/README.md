# Codex source attribution

The Markdown stream collector, stable-prefix rendering algorithm and block-boundary tracking in `src/transcript/markdown/` are adapted from OpenAI Codex, copyright 2025 OpenAI, under Apache-2.0.

The adaptations use Twilight's viewport, theme and Markdown writer.

Tool disclosure follows Codex's stable activity identities. Twilight uses each visible tool block as its click target, with themed tool text and expanded backgrounds.

The approval pane follows Codex's command preview, row-based decision list and modal input routing, adapted to Twilight's per-call approval RPC.

Reference revision `27e16c08c39de52a51af7c6105daa3821961469f`.

- https://github.com/openai/codex/blob/27e16c08c39de52a51af7c6105daa3821961469f/codex-rs/tui/src/markdown_stream.rs
- https://github.com/openai/codex/blob/27e16c08c39de52a51af7c6105daa3821961469f/codex-rs/tui/src/streaming/render.rs
- https://github.com/openai/codex/blob/27e16c08c39de52a51af7c6105daa3821961469f/codex-rs/tui/src/markdown_render/streaming.rs
- https://github.com/openai/codex/blob/27e16c08c39de52a51af7c6105daa3821961469f/codex-rs/tui/src/streaming/code_fence.rs
- https://github.com/openai/codex/blob/27e16c08c39de52a51af7c6105daa3821961469f/codex-rs/tui/src/transcript_view/disclosure.rs
- https://github.com/openai/codex/blob/27e16c08c39de52a51af7c6105daa3821961469f/codex-rs/tui/src/bottom_pane/approval_overlay.rs
- https://github.com/openai/codex/blob/27e16c08c39de52a51af7c6105daa3821961469f/codex-rs/tui/src/bottom_pane/list_selection_view.rs
