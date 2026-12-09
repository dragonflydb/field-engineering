#!/usr/bin/env bash
# Single source of truth for this project's version string. Sourced by every top-level script
# (not the *-lib.sh helper libraries, which are never run directly) so `--version`/startup output
# stays in sync without hunting down the string in more than one place.
R2DFLY_VERSION="r2dfly-A-015"

# The NiFi version the NAR is built against. Every script that names a NiFi image or a standard
# NiFi component bundle uses this, so a NiFi upgrade is one edit to <nifi.version> in the pom.
NIFI_VERSION="$(sed -nE 's/.*<nifi.version>(.*)<\/nifi.version>.*/\1/p' "$PROJECT_ROOT/artifacts/pom.xml" | head -1)"
if [[ -z "$NIFI_VERSION" ]]; then
  echo "error: could not read <nifi.version> from $PROJECT_ROOT/artifacts/pom.xml" >&2
  exit 1
fi
