# Presentation

**Authoritative owner:** `raep-types::presentation`.

## Intent, not geometry

A view describes *what* to show, never *how* to draw it: no layout
coordinates, fonts, terminal cells or rendering engine. Client types
(terminal, desktop, web, mobile, another agent, headless automation) each
decide how to render a semantic component.

## Vocabulary (deliberately small)

`text`, `markdown`, `properties`, `list`, `table`, `progress`, `status`,
`metric`, `series`, `group`, `action`, `form`, `artifact`.

## Rules

- A view is data, never executable code. No arbitrary UI scripts.
- Actions and forms reference a discoverable operation by id; invoking one
  goes through the ordinary admission and authorization path. A presentation
  never grants permission.
- A client that does not support a component uses the view's `fallback` (or
  ignores the component) and may still invoke authorized actions.
- Accessible labels accompany visual semantics.
- Views are revisioned; a client discards older revisions.
- Views are filtered by the same authorization as the resource they present.

## Bounds

Depth, node count, string length, items per collection and samples per series
are validated before a view is accepted (`PresentationLimits`,
`View::validate`). An oversized view is rejected, never silently truncated.

## Verification

`raep-types/tests/profiles.rs` (depth, node and fallback validation).
