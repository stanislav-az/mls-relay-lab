# Repository Guidelines

## Project Structure

The project root is the Git repository for `server/`, `visualization/`, and `docs/`. Run Git commands from the root; use a path such as `git log -- server/` to inspect one component.

- `server/` is the Rust 2024 binary crate `mls-relay-server`. Its entry point is `server/src/main.rs`, and Cargo dependencies are managed through `Cargo.toml` and `Cargo.lock`.
- `visualization/` is a private TypeScript package using ES modules and strict type checking. Its entry point is `visualization/src/main.ts`. Keep TypeScript source under `src/`, which is the directory included by `tsconfig.json`.

Both components are starter projects. There are currently no dedicated test or asset directories.

## Build, Test, and Development Commands

- From `server/`, run `cargo build` to compile the binary, `cargo run` to execute it, and `cargo test` to run the Rust tests. The current entry point exits immediately.
- From `visualization/`, use Yarn 4.19.0 as pinned in `package.json`. Run `yarn install --immutable` to install dependencies using the committed lockfile, then `yarn check` to type-check the source. This package currently has a single script, `check`.

## Coding Style and Naming

Use standard Rust naming and four-space indentation. Run `cargo fmt --check` from `server/` to verify formatting. Use `snake_case` for Rust functions and modules and `PascalCase` for types. In TypeScript, preserve strict mode and ES module syntax, use `camelCase` for functions and variables, and use `PascalCase` for types. Follow nearby indentation when adding TypeScript code.

## Testing Guidelines

Use Rust’s built-in `#[test]` support for new behavior. Put unit tests near the code and integration tests under `server/tests/`. Name tests for the behavior they check, such as `rejects_empty_message`. For visualization changes, run `yarn check`. The project has no configured TypeScript test runner or coverage threshold.

## Commits and Pull Requests

Use short, imperative commit subjects that identify the change. Changes spanning both components can be reviewed in one pull request. Summarize what changed and why, list the checks you ran, and link related issues when applicable. Include screenshots for visible changes.

## Workflow

- If `node`/`yarn` are missing from `PATH`, the environment has no working JS toolchain; don't work around it by creating `node_modules` or switching package managers.

- Read docs/architecture.md before making architectural changes.

- Inspect relevant code before proposing changes.

- For complex tasks, produce an implementation plan first.

- Keep changes focused on the requested task.

- Add regression tests for bug fixes.

- Run relevant verification commands.

- Summarize changes, test results and remaining risks.

- Report any verification that could not be performed.

- Add code documentation where appropriate.

- Function, parameter, structure, etc. names should be concise yet meaningful -
  e.g. indescriptive "bytes" parameter should be "message_bytes".

## Security and boundaries

- Never read or expose any credentials.

- Do not deploy, push, or perform destructive Git operations without approval.

- Do not apply database migrations to shared environments.

- Do not modify unrelated files.

- Ask before introducing new dependencies or changing public interfaces.

### Sandbox rules

Since by default file system and network access is restricted in a sandbox environment:

- If you encounter access errors during running dependencies installation, build, test, or other commands -
  do not try to workaround or ask elevated permissions, instead give the shell commands
  to human and let him run it, afterwards continue with implementation.

- On the other hand, if you doing research and you need to access online or local file resource,
  then you should ask for elevated permissions to do so.
