#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
source deploy/config.sh

bucket="gs://$project-build-source"
build=$(gcloud builds submit . --region="$region" \
  --service-account="$build_sa" \
  --gcs-source-staging-dir="$bucket/source" --suppress-logs \
  --format='value(results.images[0].digest,source.storageSource.object,source.storageSource.generation)')
read -r digest object generation <<<"$build"
if [[ ! $digest =~ ^sha256:[0-9a-f]{64}$ || $object != source/*.tgz || ! $generation =~ ^[0-9]+$ ]]; then
  echo "Cloud Build returned an invalid image digest or source archive" >&2
  exit 1
fi
image="$region-docker.pkg.dev/$project/$name/$name@$digest"

lock_deployment
# Preserve the exact source that passed the build before staging expires.
gcloud storage cp --if-generation-match=0 "$bucket/$object#$generation" "$bucket/releases/${digest#sha256:}.tgz"
input=infra/image.auto.tfvars
staged=$(mktemp "$input.XXXXXX")
trap 'rm -f "$staged"' EXIT
printf 'image = "%s"\n' "$image" > "$staged"
chmod --reference="$input" "$staged"
mv -f "$staged" "$input"
apply_deployment
deploy/schedule.sh
printf 'Deployed %s\n' "$image"
