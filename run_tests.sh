#!/bin/sh
# VivaMem: tutte le suite, una per riga, exit code aggregato.
# Le suite sono script (nessun pytest), usano DB usa e getta in cartelle
# temporanee e runner finti: la produzione non viene mai toccata.
#
#   ./run_tests.sh                 # usa .venv/bin/python se c'e', altrimenti python3
#   PYTHON=/path/python ./run_tests.sh
#   VIVAMEM_CI=1 ./run_tests.sh    # niente asserzioni di latenza assoluta
set -u
HERE="$(cd "$(dirname "$0")" && pwd)"
cd "$HERE"
if [ -z "${PYTHON:-}" ]; then
  if [ -x "$HERE/.venv/bin/python" ]; then PYTHON="$HERE/.venv/bin/python"; else PYTHON="python3"; fi
fi
export PYTHONDONTWRITEBYTECODE=1
export VIVAMEM_NAMESPACE="${VIVAMEM_NAMESPACE:-claude-code}"
# HF offline: i test non devono mai scaricare modelli.
export HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1

SUITES="test_v3 test_v4 test_vivamem test_compiler test_graph test_state test_sleep test_namespace test_audit_20260906 test_runner_contract test_skills_contract test_adversarial_review_20260906 test_hardening_20261228"
rc=0
for t in $SUITES; do
  printf "%-34s " "$t"
  out="$("$PYTHON" "$t.py" 2>&1)"
  st=$?
  echo "$out" | tail -1
  if [ $st -ne 0 ]; then
    rc=1
    echo "$out" | grep -E "FAIL|Traceback|Error" | head -20
  fi
done
echo "----"
if [ $rc -eq 0 ]; then echo "ALL SUITES PASSED"; else echo "SOME SUITES FAILED"; fi
exit $rc
