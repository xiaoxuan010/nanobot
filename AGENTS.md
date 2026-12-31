Keep execution and policy in the Python gateway. For a fix, reproduce the user-visible failure in the closest existing test; change the owner rather than adding a fallback to a client. If the owning code or tests are unclear, use the [navigation index](.agent/navigation.md).

Keep `docs/` for users and agents helping them use nanobot. Preserve project decisions and non-obvious failure modes, not walkthroughs of the implementation.

Avoid unrelated formatting churn. Do not run `ruff format`.

## Extensions

- If a channel, tool, skill or MCP server can own a feature, keep it out of the agent loop.
- Channels and providers may repeat retry, media or message handling logic. Do not introduce a shared helper or base class solely to remove that duplication.
- Keep each channel's setup, WebUI, translations and channel-specific tests in its package. Declare channel-only dependencies in `ChannelPlugin.dependencies`, not the root `pyproject.toml`. No per-channel branches in shared settings UI.
- Type first-party services and callbacks where they are stored or passed. Do not pass them as `Any` and recover their types with casts in consumers.

## WebUI

- Support same-version hosts. Do not reject a connection or add a legacy fallback solely because package versions differ. Check the protocol and required capabilities.
- Keep shared client contracts independent of UI code. Remote hosts supply data, never replacement HTML, JavaScript or CSS for the local client.
- Use the [shared Toast primitives](webui/src/components/ui/toast.tsx) (`useToast`, `useToastAttempt`, `PersistentToast`) for transient, blocking, disconnection or recoverable errors and action notices. No custom banners or floating bars. Keep single-field validation beside the input and multi-step guidance in `Dialog`.
- Copy-only changes replace existing strings. Do not add keys, reveal hidden help or rewrite model prompts. Unless explicitly scoped to fewer languages, cover all [supported locales](webui/src/i18n/config.ts), including channel-owned translations. English fallback does not count.
- In Chinese, aim for 2–4 characters for feature names and at most 20 for introductory descriptions. Preserve technical names, units and limits. Do not apply these targets to other languages.
- Follow the [product icon rules](ICONS.md). Keep reading-size preferences independent of navigation and control sizes.

## CI and releases

- Keep routine CI on standard GitHub-hosted Linux and Windows runners within the free tier. Flag exceptions in the PR description.
- Stable publication is manual. Scheduled Preview preparation is opt-in and does not authorize publication. Publish only the approved candidate bytes. Never reuse a version for changed files.
- Ship matching Python, WebUI and native TUI versions. Never publish the intermediate universal wheel. TUI bundles must include notices, licenses, application source, a written source offer, relinking instructions and checksums.

## Fork development constraints

- For this fork, keep topic branches local, integrate them into `main` locally with rebase and fast-forward, and push only `main` to `origin`. Keep new history linear; do not create merge commits.
- Use fictional identifiers and reserved example domains in documentation, examples, tests, and commit messages. Never commit real QQ/user/group IDs, private chat content, private hosts/IPs, personal filesystem paths, credentials, or account-specific resource IDs. Keep deployment values outside the repository, and inspect changes for personal information before committing or pushing.
- Analyze the required behavior, state ownership, and root cause before extending existing code. Refactor when the structure causes the problem; a smaller diff does not justify another fallback.
- Do not add defensive tests for hypothetical internal states or unsupported combinations. Each new test needs a reachable path and a meaningful contract to protect.
- Do not add tests merely to prove that nonexistent behavior, removed code, or obsolete symbols are absent. Negative assertions must exercise a concrete, reachable risk and protect an observable behavioral contract; prefer testing supported actions and their results.
- Do not run `ruff format`; mechanical formatting obscures git blame and creates unrelated diffs. This constraint takes precedence over the optional touched-file formatting in `CONTRIBUTING.md`.
- Do not manually wrap prose in Markdown files. Keep each paragraph on one source line; use line breaks only for Markdown structure.
