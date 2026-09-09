#!/usr/bin/env bash
set -euo pipefail
integration_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
suite_dir="$(cd -- "$integration_dir/../../.." && pwd)"
cd -- "$integration_dir"
for dependency in temporal-sdk-lean otel-lean; do
  git -C "$suite_dir/$dependency" rev-parse --show-toplevel HEAD
done
bazel mod graph --lockfile_mode=error >/dev/null
bazel test //... --jobs=4 --lockfile_mode=error \
  --override_module="temporal-sdk-lean=$suite_dir/temporal-sdk-lean" \
  --override_module="otel-lean=$suite_dir/otel-lean" --test_output=errors
