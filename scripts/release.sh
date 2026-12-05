#!/usr/bin/env bash
# Tags and releases each module that changed since its last tag, then asks the Go module proxy to fetch it.
#
# Usage: scripts/release.sh <module>...        (for example: scripts/release.sh api logger-client)
# Versions follow the commit subjects since the last tag, using Conventional Commits:
#   a "!" after the type, or a "BREAKING CHANGE:" line -> major
#   feat -> minor
#   anything else -> patch
# A module with no earlier tag is skipped: its first release is made by hand.
#
# Set DRY_RUN=1 to print what would happen, without tagging, pushing or releasing.
# Needs git, gh (with GH_TOKEN set) and go on the PATH.
set -euo pipefail

DRY_RUN="${DRY_RUN:-0}"
if [ "$#" -eq 0 ]; then
  echo "usage: scripts/release.sh <module>..." >&2
  exit 2
fi

for m in "$@"; do
  last=$(git describe --tags --abbrev=0 --match "$m/v*" 2>/dev/null || true)
  if [ -z "$last" ]; then
    echo "$m: no earlier tag, so it is not released automatically"
    continue
  fi
  if git diff --quiet "$last" HEAD -- "$m"; then
    echo "$m: unchanged since $last"
    continue
  fi

  version=${last#"$m/v"}
  IFS=. read -r major minor patch <<< "$version"
  subjects=$(git log --format=%s "$last..HEAD" -- "$m")
  bodies=$(git log --format=%B "$last..HEAD" -- "$m")
  if grep -Eq '^[a-z]+(\([^)]*\))?!:' <<< "$subjects" || grep -q '^BREAKING CHANGE:' <<< "$bodies"; then
    # While the major version is 0, a breaking change bumps the minor version, as the 0.x rules allow.
    if [ "$major" -eq 0 ]; then
      minor=$((minor + 1)); patch=0
    else
      major=$((major + 1)); minor=0; patch=0
    fi
  elif grep -Eq '^feat(\([^)]*\))?:' <<< "$subjects"; then
    minor=$((minor + 1)); patch=0
  else
    patch=$((patch + 1))
  fi
  next="$major.$minor.$patch"
  tag="$m/v$next"

  notes=$(mktemp)
  log=$(git log --format='- %s (%h)' "$last..HEAD" -- "$m")
  {
    echo "Changes to \`$m\` since \`$last\`."
    echo
    echo "Import with: \`go get github.com/deployagram/deployagram-go/$m@v$next\`"
    echo
    echo "### Features"
    grep -E '^- feat' <<< "$log" || echo "None."
    echo
    echo "### Fixes"
    grep -E '^- fix' <<< "$log" || echo "None."
    echo
    echo "### Other changes"
    grep -Ev '^- (feat|fix)' <<< "$log" || echo "None."
  } > "$notes"

  if [ "$DRY_RUN" = 1 ]; then
    echo "$m: would release $tag (from $last)"
    cat "$notes"
    echo
    continue
  fi

  echo "$m: releasing $tag (from $last)"
  git tag -a "$tag" -m "$m $next"
  git push origin "$tag"
  gh release create "$tag" --title "$m $next" --notes-file "$notes" --verify-tag

  # Ask the Go module proxy to fetch the new version now, rather than when a user first asks for it.
  warm=$(mktemp -d)
  (
    cd "$warm"
    go mod init example.com/warm >/dev/null 2>&1
    GOWORK=off GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org \
      go list -m "github.com/deployagram/deployagram-go/$m@v$next" >/dev/null
  )
  curl -fsS "https://proxy.golang.org/github.com/deployagram/deployagram-go/$m/@v/v$next.info"
  echo
  echo "$m: $tag is on the Go module proxy"
done
