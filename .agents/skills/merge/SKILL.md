---
name: merge
description: >-
  Submit or update this thread's pull request for augentic/omnia-backends and
  verify the exact revision for a maintainer to squash-merge. Use only when
  the maintainer invokes /merge or Delta's Merge Changes action for named work.
disable-model-invocation: true
metadata:
  delta-action: land
---

# Submit changes for `augentic/omnia-backends`

This workflow ends at a GitHub pull request. The maintainer performs the squash
merge. Never push to `main`, run `gh pr merge`, enable auto-merge, bypass branch
rules, close a PR, delete a branch, force-push, or trigger a release.

## Confirm scope and destination

1. Read `AGENTS.md`, `CONTRIBUTING.md`, and `GOVERNANCE.md`. Before committing,
   pushing, or opening a PR, confirm that the maintainer explicitly lifted the
   Git restrictions in `AGENTS.md` for this session and named the work being
   submitted. If the invocation supplies that authorization, do not ask again.
   A button click without clear scope and authorization, installing this skill,
   a review verdict, and passing checks are not permission.
2. Set `repo=github.com/augentic/omnia-backends` and `base=main`. Inspect
   `git remote get-url --all origin` and `git remote get-url --push --all origin`.
   All URLs must identify that GitHub repository. Never publish to Delta's
   `local` remote. Check `gh auth status --hostname github.com`,
   `gh repo view "$repo" --json nameWithOwner,defaultBranchRef,squashMergeAllowed`,
   and `gh api repos/augentic/omnia-backends/rules/branches/main`. Stop if the
   destination or active rules do not fit this PR workflow.
3. Prefer the maintainer's explicit PR URL or number. Otherwise use the PR
   previously submitted for this Delta thread, looking at earlier Merge
   subthreads with `delta-threads` if needed. Do not infer a match from a
   similar title or file list. Verify with:

   ```sh
   gh pr view "$pr" --repo "$repo" \
     --json number,url,state,isDraft,isCrossRepository,baseRefName,headRefName,headRefOid
   ```

   An update must target an open, same-repository PR to `main`. Record its
   head branch and SHA. Preserve its draft status. Ask rather than guessing if
   there are conflicting matches or the previous PR is no longer open.

## Prepare and check the exact candidate

1. Inspect the current branch, commits, index, diff, and untracked files.
   Include only the named work, including any new files it requires. Check the
   intended diff for secrets. Preserve unrelated edits and staged work; use a
   clean, separate worktree if needed. Stop if the changes cannot be separated
   safely.
2. For a first submission, capture the authorized uncommitted changes on a
   dedicated topic branch at the current `HEAD` before changing bases. Fetch
   `git fetch origin refs/heads/main:refs/remotes/origin/main` and rebase only
   the unpublished topic branch onto the fetched `origin/main`. For an existing
   PR, fetch its head and confirm it matches the recorded GitHub SHA. Append
   only the changes not already there, preserving collaborator commits. If its
   branch needs updating from `main`, do not rewrite published history; ask
   the maintainer how to proceed. Stop on conflicts without a clear resolution.
3. Use a subsystem-prefixed subject as required by `CONTRIBUTING.md`. Confirm
   the contributor's real-name Git identity and Developer Certificate of
   Origin (DCO) acceptance before using `git commit -s`. Use cryptographic
   signing (`GIT_EDITOR=true git commit -S -s -m "$title"`); verify every
   outgoing commit's signature and sign-off, including after rebasing.
   Do not fabricate attestations or disable signing.
4. Record the fetched `main` SHA and the candidate `HEAD` SHA. Inspect the full
   outgoing commit range and diff against the fetched `main` and confirm the
   tree is clean. Run `make ci` on that exact candidate. It uses the pinned
   toolkit tasks in `mise.toml`: format, native and WASI lint, tests, doc tests,
   docs, vet, and deny. Use prior results only if they cover the same tree and
   the full gate. Report any failure or substitute check; do not call a
   filtered run a passing gate. If the gate cannot pass locally, stop before
   publication unless the maintainer explicitly approves submitting this
   candidate for GitHub CI despite the named local failure. Never treat that
   exception as permission to merge without green GitHub CI.

## Publish and hand off

1. Before pushing, recheck that the PR's head branch and SHA have not changed,
   or that the new topic name is unused on `origin`. Recheck that the candidate
   SHA and clean worktree still match the inspected changes. Push the pinned
   commit, not a moving branch tip:

   ```sh
   git push origin "${candidate:?}:refs/heads/${branch:?}"
   ```

   If a concurrent update rejects the push, stop and compare again. Do not
   force-push or open another PR to get around it.
2. A push updates an existing PR. On first submission, use
   `gh pr create --repo "$repo" --base main --head "$branch"` with an explicit
   title and body. Summarize the scope, link applicable issues, and disclose
   actual check results and anything not run. Verify the open PR's base, head
   branch and `headRefOid` match the submission.
3. CI starts on push (`.github/workflows/ci.yaml`). Use `gh pr checks "$pr"
   --repo "$repo" --watch` and read back the PR's `headRefOid`, review decision,
   and checks. Verify that **Format**, **Clippy**, **Test**, **Docs**, **Vet**,
   **Deny**, and any additional checks required by live branch rules passed
   for the exact candidate SHA. Do not treat pending, missing, or skipped
   required checks as passing. If the head or `main` moved, report the change
   and what must be verified again.
4. Report the PR URL, candidate and tested base SHAs, CI result, and any
   pending maintainer or code-owner review. At least one maintainer must
   approve before merging. Say the PR has not merged; the maintainer completes
   the squash merge on GitHub after review and CI.
