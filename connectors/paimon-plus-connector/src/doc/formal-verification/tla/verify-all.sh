#!/usr/bin/env bash
set -euo pipefail

# Reproducible TLC Model Checker runner for all 28 Paimon-Plus Connector TLA+ configurations.
# Usage:
#   TLA2TOOLS_JAR=/path/to/tla2tools.jar ./verify-all.sh
#
# Expected outcomes:
#   - *_Current_*.cfg : MUST detect an invariant violation (shortest counterexample proving the real bug)
#   - *_Fixed.cfg     : MUST complete with 0 errors across 100% of reachable states (safety + liveness)

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TLA2TOOLS_JAR="${TLA2TOOLS_JAR:-tla2tools.jar}"

if [[ ! -f "$TLA2TOOLS_JAR" ]]; then
  echo "ERROR: tla2tools.jar not found at '$TLA2TOOLS_JAR'." >&2
  echo "Download official tla2tools.jar (v1.7.4+) from https://github.com/tlaplus/tlaplus/releases and pass TLA2TOOLS_JAR=/path/to/tla2tools.jar" >&2
  exit 2
fi

TMP_META="$(mktemp -d)"
trap 'rm -rf "$TMP_META"' EXIT

PASS=0
FAIL=0

run_check() {
  local module="$1"
  local cfg="$2"
  local expect="$3" # VIOLATION or CLEAN
  local out_file="$TMP_META/${cfg}.out"

  set +e
  java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC \
    -deadlock -workers auto -cleanup -metadir "$TMP_META/meta_${cfg}" \
    -config "$SCRIPT_DIR/$cfg" "$SCRIPT_DIR/${module}.tla" >"$out_file" 2>&1
  local rc=$?
  set -e

  local states distinct depth
  states=$(grep -Eo '[0-9]+ states generated' "$out_file" | tail -n 1 || echo "? states")
  distinct=$(grep -Eo '[0-9]+ distinct states found' "$out_file" | tail -n 1 || echo "? distinct")
  depth=$(grep -Eo 'The depth of the complete state graph search is [0-9]+' "$out_file" | tail -n 1 || echo "")

  if [[ "$expect" == "VIOLATION" ]]; then
    if grep -q "Error: Invariant .* is violated." "$out_file"; then
      local inv
      inv=$(grep -Eo 'Invariant [A-Za-z0-9_]+ is violated' "$out_file" | head -n 1)
      echo "[BUG PROVED]   $cfg -> $inv ($states, $distinct)"
      PASS=$((PASS + 1))
    else
      echo "[UNEXPECTED]   $cfg -> expected invariant violation, got rc=$rc"
      cat "$out_file"
      FAIL=$((FAIL + 1))
    fi
  else
    if [[ $rc -eq 0 ]] && grep -q "Model checking completed. No error has been found." "$out_file"; then
      echo "[FIX VERIFIED] $cfg -> 0 errors ($states, $distinct${depth:+, $depth})"
      PASS=$((PASS + 1))
    else
      echo "[FIX FAILED]   $cfg -> rc=$rc"
      cat "$out_file"
      FAIL=$((FAIL + 1))
    fi
  fi
}

echo "=== Running SANY syntax & semantic verification ==="
for mod in PaimonSpillLeaseProtocol PaimonCompactionStopProtocol PaimonConnectorLifecycle PaimonEndToEndComposition; do
  java -cp "$TLA2TOOLS_JAR" tla2sany.SANY "$SCRIPT_DIR/${mod}.tla" >/dev/null
  echo "[SANY OK]      ${mod}.tla"
done

echo ""
echo "=== Running TLC exhaustive model checking ==="
for cfg_path in "$SCRIPT_DIR"/*.cfg; do
  cfg="$(basename "$cfg_path")"
  module="${cfg%%_*}"
  if [[ "$cfg" == *"_Fixed.cfg" ]]; then
    run_check "$module" "$cfg" "CLEAN"
  else
    run_check "$module" "$cfg" "VIOLATION"
  fi
done

echo ""
echo "Summary: $PASS passed expectations, $FAIL unexpected."
[[ $FAIL -eq 0 ]]
