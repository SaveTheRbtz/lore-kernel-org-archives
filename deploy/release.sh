#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
source deploy/config.sh

tag=${1:?usage: deploy/release.sh vX.Y.Z}
[[ $tag =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo "Expected a vX.Y.Z tag" >&2; exit 1; }

lock_deployment
gcloud builds submit --no-source --region="$region" --service-account="$build_sa" \
  --config=cloudbuild.yaml --substitutions="_RELEASE=$tag" --suppress-logs
gcloud builds triggers update pubsub "$name-refresh" --region="$region" \
  --topic="projects/$project/topics/$name-refresh" --service-account="$build_sa" \
  --inline-config=cloudbuild.yaml --update-substitutions="_RELEASE=$tag"
gcloud compute instance-groups managed rolling-action replace "$name" --zone="$region-a" \
  --max-surge=0 --max-unavailable=1 --replacement-method=recreate
