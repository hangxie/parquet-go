# Engineering Skills & Workflow Standards (parquet-go)

This document defines expectations for contributors to the parquet-go library project.

---

## Project Domain Skills

- Comfortable with Apache Parquet file format, including metadata, schemas, encodings, and compression.
- Experienced with Go library design, including clean public APIs and streaming IO.
- Familiarity with Parquet physical types, logical types (including geospatial, FLOAT16, UUID, VARIANT), and encoding schemes.
- Understanding of storage abstractions for multiple backends (local, S3, GCS, Azure, HDFS, HTTP).

---

## Neighbouring Parquet Libraries and Tools

When asked to “check how other libraries deal with it”, use the readers, writers, and APIs below as the comparison set. Pick the operations relevant to the question and use the same values and schemas across implementations. Record the version, entry point, and observed result. A requested read schema, a cast after reading, and a low-level physical read can produce different results even with the same underlying library. See the [parquet-tools compatibility notes](https://github.com/hangxie/parquet-tools/blob/main/compatibility.md).

| Library or tool | Reader, writer, or API to compare |
|---|---|
| Apache Arrow C++ and PyArrow | Compare the physical column reader (or `parquet-reader` CLI) with PyArrow’s `parquet.read_table` and `parquet.write_table`. |
| Apache parquet-java and Spark | Use `parquet cat` for the Java CLI and Spark’s DataFrame reader and writer for typed data. Specify the requested schema and vectorized reader setting when relevant. |
| Apache arrow-rs | Use the Rust Parquet reader and writer, or exercise its Arrow path through DataFusion. Identify SQL casts separately. |
| DuckDB | Use `read_parquet` for scans and `COPY ... TO ... (FORMAT PARQUET)` for writes. |
| hyparquet | Use `parquetReadObjects` for JavaScript reads and the companion `hyparquet-writer` package for writes. |
| Polars | Use native `read_parquet`, `scan_parquet`, and `write_parquet`. Identify runs that select PyArrow. |
| pandas and fastparquet | Record the Parquet engine used by `read_parquet` or `to_parquet`. For casts, record whether the destination dtype is NumPy- or Arrow-backed. Use fastparquet directly when comparing that engine. |
| Python parquet-tools | Use `parquet-tools show` to compare CLI display with PyArrow’s decoded values. |

---

## Go Engineering Standards

- Follow idiomatic Go style; run `gofumpt`/`goimports` on changes.
- Handle errors explicitly and return meaningful error messages.
- Write concise, clear code comments explaining intent or non-obvious reasoning; do not restate what the code already says.
- Keep declaration comments to one line and put longer reasoning in the function body next to the code it explains; question any comment past three lines, as it usually means the code should be clearer.
- Use `context.Context` for cancellable operations.
- Avoid leaking goroutines or unnecessary memory allocations.
- Maintain clean public API surfaces; avoid exposing internal details.
- Prefer non-test source files to stay under 300 LOC; they should never exceed 500 LOC. `make lint` enforces the 500 ceiling through revive's `file-length-limit`; the 300 preference is not checked, and test files are exempt from both.
- Split larger files into cohesive units; test files may exceed these limits for comprehensive coverage.

---

## Testing & TDD Expectations

- Tests must cover both typical and edge-case scenarios.
- Maintain a one-to-one mapping between Go source and test files: `foo.go` should be covered by `foo_test.go`, and standalone scenario tests should be folded into the mapped test file when practical.
- Use **table-driven tests** for core logic (the dominant pattern in this codebase).
- Tests typically use in-memory buffers (`bytes.Buffer`) and inline test data rather than external test files.
- Use **round-trip testing** (write data, read back, compare) for encoding, compression, and reader/writer validation.
- Use `github.com/stretchr/testify/require` for assertions.
- Maintain and improve coverage.
- Contributors are expected to follow **TDD principles**:
  - Design tests before implementation.
  - Ensure tests fail before implementing the feature.

---

## Library & Documentation Quality

- Public APIs must have clear GoDoc comments.
- Examples in `example/` should be buildable (tagged with `//go:build example`) and demonstrate real use cases.
- Documentation (`README.md`, `source/README.md`) must reflect all behavioral changes.
- Markdown prose must not use hard line breaks: keep each paragraph and list item on a single source line and let renderers wrap. Code blocks and tables are exempt. Markdown files must not contain tabs; indent Go code inside code blocks with four spaces.
- Compatibility notes should reflect supported platforms and Parquet format versions.

---

## Contribution Workflow Norms

- **Always commit after completing a task.** Once quality gates pass, create a commit immediately; do not wait to be asked.
- Sign every commit with a valid GPG/SSH signature.
- Commit messages should follow **Conventional Commits**.
- Keep commit messages short: a subject under 72 characters, and a body only when the *why* is not clear from the subject and the diff. Cap the body at roughly five lines.
- A commit body states why the change was made and any consequence a reader cannot see in the diff. It must not enumerate changed files or functions, restate the diff, or carry headings such as `Changes:`, `Testing:`, or `Summary:`.
- **No AI/agent attribution in repo artifacts.** Commit messages, PRs, issues, and documents must not mention AI assistants, agents, or generation/provenance metadata such as `Co-Authored-By`, `Generated by ...`, `Created with ...`, or similar.
- Avoid breaking backward compatibility without clear migration notes.
- Make small, reviewable commits after completing each logical phase; keep tests and documentation in the same commit as the change they cover.
- Keep the number of commits to a minimum; fold corrective fixups into the logical commit they belong to instead of accumulating incremental commits.
- In every PR description, briefly explain how the change affects performance and resource use. Include relevant measurements when available, and say why if you expect no impact.
- Push and file PRs against `origin` unless told otherwise.

---

## Quality Gates

- `make all` (format, lint, test, example, build) MUST pass before any commit; run it on a current Go toolchain.
- Maintain or exceed the test coverage from the `main` branch; obtain approval for any coverage gaps.
- Refactoring and cleanup must preserve behavior and pass validation.

---

## Task Tracking Process

When working on improvements or fixes from a review:

1. **Prepare `TODO.md`** - Create or update `TODO.md` with numbered, categorized items. Use checkboxes (`- [ ]`) to track completion.
2. **Make changes** - Implement the fix or improvement for the selected item(s).
3. **Validate** - Run the quality gates.
4. **Commit** - Commit only the source code changes. Do **not** commit `TODO.md`.
5. **Mark complete** - Update `TODO.md` to check off the completed item(s) (`- [x]`).
