#!/bin/sh
# usage: capture_all.sh <label> <celery requirement> <fixtures dir>
# Builds a throwaway (gitignored) venv so the dev .venv's Celery is untouched.
set -eu
label=$1; req=$2; dir=$3
env=.fixtures-venv-$label
[ -d "$env" ] || uv venv --python 3.12 "$env"
uv pip install --python "$env/bin/python" $req 'django>=5.0' redis packaging
mkdir -p "$dir/celery-$label"
"$env/bin/python" tests/capture_fixtures.py --out "$dir/celery-$label"
uv pip freeze --python "$env/bin/python" | grep -iE 'celery|kombu|billiard|^vine|^redis|^django' > "$dir/celery-$label/VERSIONS.txt"
