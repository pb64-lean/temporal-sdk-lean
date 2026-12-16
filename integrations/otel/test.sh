#!/usr/bin/env bash
set -euo pipefail
integration_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
cd -- "$integration_dir"
git -C ../.. rev-parse --show-toplevel HEAD
bazel mod graph --lockfile_mode=error >/dev/null
bazel test //... --nocache_test_results --jobs=4 --lockfile_mode=error --test_output=errors
