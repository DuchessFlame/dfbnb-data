#!/usr/bin/env bash
# Push the commit a workflow just made, even when another build pushed first.
#
#   git commit -m "..."
#   bash tools/ci_push.sh
#
# Why (28 Dec 2026): a plain "git pull --rebase && git push" fails two ways when several
# builds finish together. Another push lands in between (Build Weapon Guides), or both builds
# changed the same built file and the rebase stops on a conflict (Build Plan Checklists).
#
# This puts the files of our commit, whole, on top of the newest main and tries again if main
# moved. Whole files, never a line merge: a line merge of two builds once left a broken JSON on
# main (31 Oct 2026). Files our commit did not touch stay exactly as main has them.
#
# Only for the throwaway copy on a GitHub runner: it discards uncommitted changes.
set -euo pipefail
[ "${GITHUB_ACTIONS:-}" = "true" ] || { echo "ci_push.sh only runs on GitHub (it discards uncommitted changes)."; exit 1; }

mine=$(git rev-parse HEAD)
base=$(git rev-parse HEAD~1)
for try in 1 2 3 4 5 6; do
  git fetch -q origin main
  git reset -q --hard FETCH_HEAD
  git diff --name-only -z --no-renames --diff-filter=d "$base" "$mine" > /tmp/ci_push_changed
  git diff --name-only -z --no-renames --diff-filter=D "$base" "$mine" > /tmp/ci_push_deleted
  [ ! -s /tmp/ci_push_changed ] || git checkout -q "$mine" --pathspec-from-file=/tmp/ci_push_changed --pathspec-file-nul
  [ ! -s /tmp/ci_push_deleted ] || git rm -q --ignore-unmatch --pathspec-from-file=/tmp/ci_push_deleted --pathspec-file-nul
  if git diff --cached --quiet; then
    echo "main already has these files."
    exit 0
  fi
  git commit -q -C "$mine"
  if git push origin HEAD:main; then exit 0; fi
  echo "Another build pushed first, try $try"
  sleep $((RANDOM % 6 + 3))
done
echo "::error::Could not push after 6 tries."
exit 1
