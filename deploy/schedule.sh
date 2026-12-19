#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
source deploy/config.sh

job="$name-refresh"
release=$(sed -nE 's/.*@sha256:([0-9a-f]{64})"$/\1/p' infra/image.auto.tfvars)
[[ $release =~ ^[0-9a-f]{64}$ ]] || { echo "Invalid release digest" >&2; exit 1; }
generation=$(gcloud storage objects describe "gs://$project-build-source/releases/$release.tgz" --format='value(generation)')
[[ $generation =~ ^[0-9]+$ ]] || { echo "Missing release archive generation" >&2; exit 1; }
source_vars="_RELEASE=$release,_GENERATION=$generation"
trigger=(--region="$region" --topic="projects/$project/topics/$job"
         --service-account="$build_sa" --inline-config=deploy/refresh.yaml)

if [[ ${1:-} == --create ]]; then
  gcloud pubsub topics create "$job"
  gcloud builds triggers create pubsub --name="$job" "${trigger[@]}" --substitutions="$source_vars"
  gcloud scheduler jobs create pubsub "$job" --location="$region" \
    --schedule='17 6 * * 0' --time-zone=Etc/UTC --topic="$job" --message-body=refresh
else
  gcloud builds triggers update pubsub "$job" "${trigger[@]}" --update-substitutions="$source_vars"
fi
