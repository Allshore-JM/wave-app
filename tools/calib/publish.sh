#!/usr/bin/env bash
# The last step of .github/workflows/gfs-calib.yml, in a checkout of the production branch: what retraining made (RESULT:
# verdict, report.txt, old.json, gfs_calib.json) goes live when the verdict is "pass", else to a branch; an issue tells
# the owner either way. Changes gfs_calib.json and nothing else. DRY=true: the same checks, nothing pushed, no issue.
set -euo pipefail
FILE=gfs_calib.json
BRANCH=Live-Buoy-Update
NAME="$(date -u +%Y%m%d)-$GITHUB_RUN_ID"
RUN_URL="$GITHUB_SERVER_URL/$GITHUB_REPOSITORY/actions/runs/$GITHUB_RUN_ID"
WAIT_TRIES=${WAIT_TRIES:-40}
WAIT_S=${WAIT_S:-30}

tell() {                                   # title, first paragraph
  local body="$2"$'\n\n```\n'"$(cat "$RESULT/report.txt" 2>/dev/null || echo 'no report')"$'\n```\n'"$RUN_URL"$'\n\n'"@$GITHUB_REPOSITORY_OWNER"
  printf '%s\n\n%s\n' "## $1" "$body" >> "$GITHUB_STEP_SUMMARY"
  local note="$2"$'
'"$(cat "$RESULT/report.txt" 2>/dev/null || true)"
  note=${note//'%'/%25}
  echo "::notice title=$1::${note//$'
'/%0A}"       # readable through GitHub's public API, without signing in
  if [ "$DRY" = true ]; then return; fi
  gh issue create --repo "$GITHUB_REPOSITORY" --assignee "$GITHUB_REPOSITORY_OWNER" --title "$1" --body "$body"
}

live() {                                   # does the live site say it holds this file's training?
  "${PYTHON:-python3}" - "$FILE" "${HEALTH:-https://allshoresurf.com/healthz}" 2>/dev/null <<'P'
import json, sys, urllib.request
want = {s: t["last"] for s, t in json.load(open(sys.argv[1]))["trained"].items()}
req = urllib.request.Request(sys.argv[2], headers={"User-Agent": "Mozilla/5.0 (compatible; gfs-calib)"})
sys.exit(json.load(urllib.request.urlopen(req, timeout=20))["gfs"]["version"]["trained_to"] != want)
P
}

if [ ! -s "$RESULT/verdict" ] || [ ! -s "$RESULT/$FILE" ]; then
  tell "GFS calibration: the retraining did not finish" "Nothing was changed: the site keeps its current factors. The next one is due next quarter, or run it again by hand (Actions, gfs-calib)."
  exit 0
fi
verdict=$(cat "$RESULT/verdict")
if ! cmp -s "$RESULT/old.json" "$FILE"; then
  verdict=fail
  echo "NO: production's $FILE changed while this ran" >> "$RESULT/report.txt"
fi
cp "$RESULT/$FILE" "$FILE"
changed=$(git status --porcelain)
if [ -z "$changed" ]; then
  tell "GFS calibration retrained: no change" "The new factors are the same as the current ones."
  exit 0
fi
if [ "$changed" != " M $FILE" ]; then echo "unexpected changes: $changed"; exit 1; fi
git config user.name "github-actions[bot]"
git config user.email "41898282+github-actions[bot]@users.noreply.github.com"
base=$(git rev-parse HEAD)
git commit -q -m "GFS calibration: factors retrained ($NAME)" -- "$FILE"
[ "$(git diff --name-only "$base" HEAD)" = "$FILE" ]

dry=()
if [ "$DRY" = true ]; then dry=(--dry-run); fi
if [ "$verdict" = pass ]; then
  git tag "prod-pre-calib-$NAME" "$base"
  # no force: a production branch that moved meanwhile refuses the push, and the tag with it
  if git push "${dry[@]}" --atomic origin "refs/tags/prod-pre-calib-$NAME" "HEAD:refs/heads/$BRANCH"; then
    title="new factors pushed, but the live site does not show them"
    seen="Check Render's deploy."
    if [ "$DRY" != true ]; then
      for _ in $(seq "$WAIT_TRIES"); do
        sleep "$WAIT_S"
        if live; then title="new factors published"; seen="The live site is using them."; break; fi
      done
    fi
    tell "GFS calibration retrained: $title" "Every check passed. $seen Rollback: tag prod-pre-calib-$NAME."
    exit 0
  fi
  echo "NO: production moved while this published" >> "$RESULT/report.txt"
fi
git push "${dry[@]}" origin "HEAD:refs/heads/calib-refresh-$NAME"
tell "GFS calibration retrained: your decision is needed" "Not published: the site keeps its current factors. The lines starting with NO say why. The new factors wait on the branch calib-refresh-$NAME."
