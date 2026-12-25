#!/usr/bin/env bash
# Deletes from ghcr what a closed pull request published:
# - the image with the tag prN, together with the images of its platforms;
# - the charts X.Y.Z-prN.
# Then it deletes what earlier pushes left without a tag. Every push to a pull request moves the
# tag prN to the new image, so the previous image stays untagged. A chart that is pushed again
# under the same version leaves an untagged version in the same way.
#
# Env: GH_TOKEN, GITHUB_REPOSITORY_OWNER, OWNER_TYPE (User or Organization), PR (number).
set -Eeuo pipefail

owner="$GITHUB_REPOSITORY_OWNER"
if [ "$OWNER_TYPE" = Organization ]; then api="orgs/$owner"; else api="users/$owner"; fi
registry="ghcr.io/${owner,,}"
image=local-path-csi
chart=charts/local-path-csi
tag="pr$PR"
# Untagged versions younger than this many seconds are kept. A release pushes its image by digest
# only, and tags the image only after e2e has passed on it.
grace=$((24 * 3600))
now="$(date +%s)"

# versions <package>: prints one line "id digest updated tags" for each version of the package.
# The tags are comma-separated, or "-" when there are none. "updated" is in seconds since the
# epoch. Prints nothing when the package does not exist.
versions() {
  local out
  if ! out="$(gh api --paginate "$api/packages/container/${1//\//%2F}/versions" \
    --jq '.[] | [.id, .name, .updated_at, (.metadata.container.tags | if length == 0 then "-" else join(",") end)] | @tsv' 2>&1)"; then
    if grep -q 'HTTP 404' <<<"$out"; then return 0; fi
    echo "$out" >&2
    return 1
  fi
  while IFS=$'\t' read -r id digest updated tags; do
    [ -n "$id" ] || continue
    echo "$id $digest $(date -d "$updated" +%s) $tags"
  done <<<"$out"
}

# delete <package> <id> <what>: deletes a version of the package. A failure is reported as a
# warning and does not stop the script.
delete() {
  if gh api --method DELETE "$api/packages/container/${1//\//%2F}/versions/$2" >/dev/null; then
    echo "deleted $1 $3"
  else
    echo "::warning::could not delete $1 $3"
  fi
}

# children <digest>: prints the digests of the manifests that an image index lists. The index is
# read from the package of the image.
children() {
  docker buildx imagetools inspect --raw "$registry/$image@$1" | jq -r '.manifests[]?.digest'
}

# The image.
# Kept: every tagged version except prN, and the images that its index lists.
# Deleted: prN with the images that its index lists, and untagged versions older than the grace
# period that no kept index lists.
declare -A keep=() doomed=()
listing="$(versions "$image")"
mapfile -t rows < <(sed "/^$/d" <<<"$listing")
for row in "${rows[@]}"; do
  read -r _ digest _ tags <<<"$row"
  [ "$tags" != - ] || continue
  # If an index cannot be read, the script stops here. Otherwise the images of that index would
  # be treated as leftovers and deleted.
  listed="$(children "$digest")"
  if [ "$tags" = "$tag" ]; then
    for d in "$digest" $listed; do doomed[$d]=1; done
  else
    for d in "$digest" $listed; do keep[$d]=1; done
  fi
done
for row in "${rows[@]}"; do
  read -r id digest updated tags <<<"$row"
  [ -z "${keep[$digest]:-}" ] || continue
  if [ -n "${doomed[$digest]:-}" ]; then
    delete "$image" "$id" "$digest ($tags)"
  elif [ "$tags" = - ] && [ $((now - updated)) -gt "$grace" ]; then
    delete "$image" "$id" "$digest (untagged)"
  fi
done

# The chart. Deleted: the versions X.Y.Z-prN, and untagged versions older than the grace period.
listing="$(versions "$chart")"
mapfile -t rows < <(sed "/^$/d" <<<"$listing")
for row in "${rows[@]}"; do
  read -r id digest updated tags <<<"$row"
  if [[ "$tags" != - && "$tags" =~ ^[^,]+-$tag(,[^,]+-$tag)*$ ]]; then
    delete "$chart" "$id" "$tags"
  elif [ "$tags" = - ] && [ $((now - updated)) -gt "$grace" ]; then
    delete "$chart" "$id" "$digest (untagged)"
  fi
done
