#!/usr/bin/env bash
# Run the meshdelta end-to-end suite.
#
#   bash tests/run.sh            # everything
#   bash tests/run.sh -k bridge  # extra args go to pytest
#
# Dependencies are expected in $MESHDELTA_PYLIBS (default: <repo>/.pylibs),
# install with:
#   python3 -m pip install --target .pylibs -r tests/requirements-test.txt
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
root="$(dirname "$here")"
pylibs="${MESHDELTA_PYLIBS:-$root/.pylibs}"

export MESHDELTA_PYLIBS="$pylibs"
export PYTHONPATH="$pylibs${PYTHONPATH:+:$PYTHONPATH}"

exec python3 -m pytest -c "$here/pytest.ini" "$here" "$@"
