# SLA status frontend

Run `npm ci`, `npm run check` and `npm run build` in this directory. The build replaces `../internal/web/static/`; commit the regenerated files with the source edits. The Go hub embeds that directory and does not need Node or npm to build or run.

The frontend uses the hub's same-origin `/api/status`. A single-project response needs only the top-level `project`; an aggregate response should set `project: "all"` and include each component's `project` to enable per-project grouping.
