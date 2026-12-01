---
'@core/sync-service': patch
---

A shape whose where clause tests `IS NULL`, `IS NOT NULL`, `IS TRUE` and the other boolean tests, subscripts an array or casts text to an array now keeps its stored clause across a release that changes the parser. The parser stored those operations as local functions, which run only on the build of the parser that made them, so the shape catalog lost every such shape at the next release: since the restore checks stored functions, it dropped them all at boot, nearly the whole catalog for a client whose shapes filter out soft-deleted rows. They are now functions named by module, which a later release runs as long as the module exports them, and the restore checks that export for the text-to-array cast too. This holds for shapes stored from this release on: a shape an earlier release stored still holds the old local functions, so the first boot on this release drops it once and its client takes a fresh snapshot.
