# Patched gojq v0.12.19

This is the library of [gojq v0.12.19](https://github.com/itchyny/gojq/tree/v0.12.19)
(MIT, see `LICENSE`), without its command, tests and parser grammar. `go.mod`
replaces `github.com/itchyny/gojq` with this directory.

The patch makes `match`, `scan`, `capture`, `sub`, `gsub`, `splits` and `split/2`
take time proportional to the text. v0.12.19 walked the text from the start for
every match. Outputs and errors are the same as in v0.12.19.

| File | Change |
| :--- | :--- |
| `func.go` | Counts characters from the previous match. |
| `linear.go` | New. The helpers that cut the text and build the outputs. |
| `builtin.jq` | `sub` and `splits` use the helpers. |
| `compiler.go` | Lets only `builtin.jq` call the helpers. |
| `builtin.go` | Generated from `builtin.jq`. |
| `execute.go` | Keeps the paths and path errors of `splits` and `sub`. |

See the patch by comparing this directory with the
[v0.12.19 source](https://github.com/itchyny/gojq/tree/v0.12.19). After a change
to `builtin.jq`, run `go generate` in this directory.

Delete this directory and the `replace` line when `go.mod` requires gojq v0.12.21
or later. That version is fast without a patch, but it changes some outputs, so
check the published definitions first.
