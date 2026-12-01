---
'@core/sync-service': patch
---

A shape restored by a release whose where clause evaluator changed no longer stops taking changes in silence. The shape catalog stores each shape with its where clause as the parser built it, functions included, and a local function only runs on the build of its module that made it: restored by a release whose module differed, it raised on every row, which the evaluation read as a row the clause excludes. The restore now checks every stored shape's functions against the code loaded and drops the shapes holding one it cannot run, as it drops the shapes with subqueries; their clients request them again from scratch.
