# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project state

The repository is a bare skeleton by choice. `CMakeLists.txt` builds one static library
`async` (alias `async::async`) from the placeholder `src/async.cpp`; `external/` holds the
mimalloc, concurrentqueue and googletest submodules. The previous implementation was deleted
deliberately, and its last state is still reachable at commit `1afe921`. Do not restore deleted
files from history unless asked.

## Build

```powershell
git submodule update --init --recursive
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --config Release
```

`CMakeLists.txt` intentionally has no tests, Doxygen target, or UML/PlantUML target. Keep it
minimal; do not re-add tooling that was removed on purpose.

## The work here is specification, not code

Design happens in `spec/`, as HTML pages. Entry point: `spec/index.html`. **Read
`spec/conventions.html` before writing anything there** — it is the normative format contract.

- **Language:** everything in `spec/` is written in English. Normal communication with the user
  is Russian; the documents are not.
- **Format:** hand-written HTML + one shared stylesheet (`spec/assets/spec.css`) + behaviour in
  `spec/assets/spec.js`. Mermaid diagram source is embedded inline in the page as
  `<pre class="mermaid">`. Never a separate `.mmd` file, never a CDN, never Markdown.
- **Normative element:** in a state model the transition table is normative and the diagram is a
  derived view. A claim that exists only on the diagram is a defect.

## Working agreement — propose, never apply silently

The user reviews every change to the specification before it is written. Draft a change mentally
or in text, describe what it says and which identifiers it adds or supersedes, and wait for a
decision. Nothing is written to `spec/` on the assistant's own authority.

Content authored here enters as `proposed`. Only the user's approval changes a status to
`accepted`; an accepted item is what constrains the design.

Identifiers are permanent and meaningful (`INV-`, `R-`, `TR-`, `PR-`, `PO-`, `QT-`, `ADR-`).
Never renumber or reuse one. A meaning-changing edit allocates a new identifier and marks the old
one `superseded` with a pointer; a cosmetic edit keeps the identifier and bumps `rev`.

## Layout

```
spec/index.html          hub: document register, state of the design, working agreement
spec/conventions.html    format contract (SPEC-CONV) — normative for form
spec/glossary.html       terms, settled vs draft
spec/rules.html          rule register (SPEC-RULES), empty until rules generalise
spec/adr/                decision records, <nnnn>-<slug>.html
spec/templates/          blank entity specification and decision record
spec/entities/           one page per API entity, <kebab-slug>.html — created with the first entity
spec/assets/spec.css     design tokens, layout, dark mode, print
spec/assets/spec.js      Mermaid bootstrap, theme sync, anchors, on-page index
spec/assets/vendor/      pinned mermaid.min.js
```

## Mermaid delivery

The vendored engine must be the **UMD/IIFE** build (`mermaid.min.js`) loaded with a classic
`<script src>` tag. An ESM build cannot be imported from `file://` — the browser treats the page
as an opaque origin and blocks the module fetch — and the pages must render when opened straight
from disk, with no server and no network.

Pinned version: **mermaid 11.17.2**, from
`https://cdn.jsdelivr.net/npm/mermaid@11.17.2/dist/mermaid.min.js`. The version is also recorded
at the top of `spec/assets/spec.js`. Upgrading it changes how diagrams render, so treat an upgrade
as a reviewed change rather than a routine refresh.

If `spec/assets/vendor/mermaid.min.js` is absent, `spec.js` degrades gracefully: each diagram is
replaced by a notice plus its source in a `<details>` block, and the rest of the page is intact.
Treat that state as an install step to fix, not as a working configuration.

## Style in the documents

Two-space indentation, attributes ordered `id`, `class`, then alphabetical, no inline `style`
attributes, no generated markup, LF line endings. Prose is plain and specific: the glossary exists
so that a disagreement about behaviour is never disguised as a disagreement about wording.
