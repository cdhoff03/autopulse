# Fork image publishing

`Continuous Delivery / Docker` builds the full-feature **linux/amd64** image for
this fork. ARM64 and database-specific image variants are not published by this
workflow. No production host is used for builds.

## Triggers and permissions

- Push to `main`: test, build, smoke-test container, publish to GHCR.
- Manual **Run workflow** on `main`: same pipeline.
- Pull requests or manual runs on other branches: test/build only; no registry
  login or package publication. Do not use `pull_request_target`.
- Build job has `contents: read`. Separate publish job gets `packages: write`.
- GHCR uses GitHub's ephemeral `GITHUB_TOKEN`; no PAT or DockerHub secret is
  needed in repository secrets. Registry namespace is derived from the current
  repository, lowercased, never from upstream's hardcoded names.
- Checkout disables persisted credentials. Third-party actions are commit-pinned.

## Output

For `cdhoff03/autopulse`, image reference is:

```text
ghcr.io/cdhoff03/autopulse:sha-<full-40-character-commit>
```

Publication records digest and commit in the Actions job summary and verifies the
registry manifest by digest. SHA tags identify source commits but can be
republished on rerun; **deploy using the recorded `@sha256:...` digest**, not a
mutable tag. No `latest` or upstream `stable` tag is updated.

Full workspace tests and serial PostgreSQL integration tests must pass before
binary artifact is uploaded. Publication downloads only this workflow run's
artifact. Container entrypoint/`--help` smoke check runs before registry login.
This is not a live media-service or delete/replacement canary test, nor a CVE scan.

## Initial fork setup / failures

1. Owner may need to enable GitHub Actions on the fork (Actions tab). Forked
   workflows are not necessarily enabled automatically.
2. Repository/owner policy must permit referenced actions and package writes.
   Publishing uses job-scoped token permission; no broad default token grant is
   necessary.
3. If an existing GHCR package denies writes, grant this repository Actions
   access in that package's settings. Source label links new packages to repo.
4. New package visibility follows GHCR policy, often private. Owner must set
   package public if anonymous fleet pulls are required; never assume public
   visibility from public source repository. Otherwise configure approved pull
   credentials through existing secret management, not chat.
5. Operator token used to inspect/dispatch runs may separately need Actions
   read/write permission. Editing `.github/workflows` via Git may require
   Workflows write permission. Those are not secrets the workflow itself needs.

Image build/publication does not deploy hosts or approve Jellyfin cutover.
Deployment still requires digest pinning, vulnerability scan, confirmed snapshot
for DB migration, fresh activity/backup gates, and Ruffner-first canary checks.
