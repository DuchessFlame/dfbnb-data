#!/usr/bin/env bash
# Pushes the commit a build workflow has just made. If another build pushed
# first, it puts this build's files on top of the newest version and tries
# again. Whole files are used, never a line-by-line merge, because merging
# generated JSON can leave it broken.
set -euo pipefail
branch="${GITHUB_REF_NAME:-main}"
mine="$(git rev-parse HEAD)"
base="$(git rev-parse -q --verify "refs/remotes/origin/$branch" || git rev-parse "$mine~1")"
if [ "$mine" = "$base" ]; then echo "Nothing new to push."; exit 0; fi
msg="$(git log -1 --format=%B "$mine")"
for try in 1 2 3 4 5 6 7 8; do
  if git push origin "HEAD:refs/heads/$branch"; then exit 0; fi
  echo "Push $try didn't go through. Getting the newest $branch and trying again."
  sleep $(( try * 3 + RANDOM % 8 ))
  git fetch --depth=1 origin "refs/heads/$branch" || continue
  git reset -q --hard FETCH_HEAD
  git diff --name-only -z --no-renames --diff-filter=d "$base" "$mine" > /tmp/push_keep
  git diff --name-only -z --no-renames --diff-filter=D "$base" "$mine" > /tmp/push_gone
  if [ -s /tmp/push_keep ]; then git checkout "$mine" --pathspec-from-file=/tmp/push_keep --pathspec-file-nul; fi
  if [ -s /tmp/push_gone ]; then git rm -q --ignore-unmatch --pathspec-from-file=/tmp/push_gone --pathspec-file-nul; fi
  if git diff --cached --quiet; then echo "Already up to date."; exit 0; fi
  git commit -q -m "$msg"
done
echo "Couldn't push after 8 tries."
exit 1
