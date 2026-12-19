#!/bin/bash

# SPDX-FileCopyrightText: 2025-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

# Sourced by the Buildah CI jobs from the repository root.
# Oracle packages are not allowed in public images.
check_oracle_packages_for_public_image() {
  local image_ref="$1"
  local private_prefix="${DOCKER_IMAGE_REGISTRY}/${DOCKER_PIPELINE_REGISTRY_PREFIX}/"
  local allowed_prefix
  for allowed_prefix in "$private_prefix" $ORACLE_PACKAGE_REGISTRY_WHITELIST; do
    if [[ "$image_ref" == "$allowed_prefix"* ]]; then
      echo "Skipping Oracle package check for whitelisted image destination: ${image_ref}"
      return
    fi
  done

  local check_container installed_packages oracle_packages check_status=0
  check_container="$(buildah from "$image_ref")"
  installed_packages="$(buildah run "$check_container" -- sh -c \
    'if command -v rpm >/dev/null 2>&1; then rpm -qa;
     elif command -v dpkg-query >/dev/null 2>&1; then dpkg-query -W;
     else echo "Cannot inspect installed packages" >&2; exit 1; fi')" || check_status=$?
  buildah rm "$check_container"
  if (( check_status != 0 )); then return "$check_status"; fi
  if oracle_packages="$(grep -Ei '(oracle|occi)' <<< "$installed_packages")"; then
    echo "Refusing to publish an image containing Oracle-related packages:"
    echo "$oracle_packages"
    return 1
  fi
}

# The local and publishing jobs pass their mode explicitly. Only the latter logs in.
build_pipeline_image() {
  local mode="$1" name="cta-ci-${IMAGE_KIND}"
  local dockerfile suffix ref size
  case "$IMAGE_SCOPE" in
    shared)
      dockerfile="docker/pipeline/$IMAGE_KIND.Dockerfile"
      suffix=""
      ;;
    platform)
      dockerfile="docker/cta/$PLATFORM/$IMAGE_KIND.Dockerfile"
      suffix=".$PLATFORM"
      ;;
    *)
      echo "Unsupported pipeline image scope: $IMAGE_SCOPE" >&2
      return 1
      ;;
  esac

  case "$mode" in
    local)
      ref="localhost/$name:check$suffix"
      ;;
    publish)
      local tag="${NEW_PIPELINE_IMAGE_VERSION:?Missing pipeline image version}$suffix"
      ref="$DOCKER_IMAGE_REGISTRY/$DOCKER_PUBLIC_REGISTRY_PREFIX/container_registry/$name:$tag"
      if [[ "$ref" != gitlab-registry.cern.ch/cta/public_registry/container_registry/cta-ci-*:* ]]; then
        echo "Refusing to push pipeline image to non-whitelisted registry: $ref" >&2
        return 1
      fi
      ;;
    *)
      echo "Unsupported pipeline image mode: $mode" >&2
      return 1
      ;;
  esac

  buildah bud --file "$dockerfile" --tag "$ref" "$CI_PROJECT_DIR"
  if [[ "$mode" == publish ]]; then
    if [[ "$IMAGE_SCOPE" == platform ]]; then
      check_oracle_packages_for_public_image "$ref"
    fi
    buildah push "$ref"
  fi

  mkdir -p pipeline-images
  size="$(buildah images --format '{{.Size}}' "$ref")"
  echo "$name$suffix $size"
  printf '{"name":"%s","local":"%s"}\n' "$name$suffix" "$size" > "pipeline-images/$CI_JOB_ID.json"
}
