# Mektup

Mektup is an agent-first, reliable Codex thread-control library and CLI.
Messaging is its first product-critical workflow; thread control is its reusable
foundation.

Mektup v1.0.23 implements specification revision 1.0.9 and is tested against
Codex app-server 0.154.0, 0.155.1, 0.156.0, 0.156.1, 0.157.0, 0.158.0,
0.159.0, 0.159.1, 0.159.2, 0.160.0, 0.160.1, 0.161.0, 0.162.0, 0.162.1,
0.163.0, 0.164.0, 0.165.0, 0.166.0, 0.167.0, 0.167.1, 0.168.0, 0.169.0, 0.171.0, 0.179.0 and 0.180.0.

Wrapped messages may relay a verified Herdr registered name for recipient
display. The name remains optional observational metadata; stable endpoint,
thread, pane, and custody identities remain authoritative.

## Install

With Homebrew:

```sh
brew install agensfield/tap/mektup
```

Or with patched Go 1.26.12 or Go 1.27.5 and later patched releases:

```sh
go install github.com/agensfield/mektup/go/cmd/mektup@v1.0.23
```

Run `mektup --skill` for agent-facing operating instructions or
`mektup --help` for the command surface.

Interactive terminals receive concise tables, summaries, and automatic color.
Use `--color always|never|auto`, `MEKTUP_COLOR`, or the standard `NO_COLOR`
environment variable to control decoration. Machine JSONL and redirected human
output never contain ANSI escapes unless color is explicitly forced.

Implicit agent mode emits context-budgeted compact JSONL pages. Compact
collections default to 10 rows and never exceed 25; opaque cursors continue a
page without losing exact endpoint, thread, turn, item, receipt, or evidence
locators. Use explicit `--json` or `MEKTUP_OUTPUT=json` for the compatible full
machine page, and `--compact` to request compact output deliberately.

Scoped search accepts a bare thread UUID or a Codex thread URI. A hit's
`turnId`, `itemId`, and `turnCursor` feed `mektup thread item ... --cursor ...
--json` to retrieve only that exact native item instead of paging a whole
conversation.

## Repository layout

```text
contracts/       Language-neutral schemas and golden fixtures
conformance/     Observable cross-implementation scenarios
go/              Go library and CLI
```

Mektup does not start or supervise Codex or Herdr processes. It connects to an
existing Codex app-server and treats Herdr as an optional target resolver.

## License

MIT
