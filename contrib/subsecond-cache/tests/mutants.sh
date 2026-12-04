#!/bin/sh
#
#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
#
# Show that the tests catch each mistake in mutants/.
#
# The suites must pass on the tree as it is. Then each patch puts one mistake
# back into a scratch copy, and at least one test row has to fail. The working
# tree is never patched.
#
# Run from the source root, in a shell that has the build dependencies:
#
#   sh contrib/subsecond-cache/tests/mutants.sh
#
# MUTANTS_WORK      directory for the scratch copy and logs (default: mktemp -d)
# MUTANTS_JOBS      parallel compile jobs (default: all processors)
# MUTANTS_BASELINE  install prefix of an unmodified build, for the upgrade rows
# MUTANTS_CMAKE     extra arguments for the cmake configure step
# MUTANTS_ONLY      run only the patches whose name contains this text
set -eu

tests=contrib/subsecond-cache/tests
if [ ! -f "$tests/mutants.sh" ]; then
    echo "Run from the source root" >&2
    exit 2
fi

root=$(pwd)
jobs=${MUTANTS_JOBS:-$(nproc)}
base=${MUTANTS_WORK:-$(mktemp -d)}
work=$base/run.$$
src=$work/src
build=$work/build
install=$work/install
mkdir -p "$work"
echo "Scratch copy and logs: $work"

compile() {    # log
    cmake --build "$build" -j "$jobs" > "$1" 2>&1 && cmake --install "$build" >> "$1" 2>&1
}

# The unit tables first. The integration rows take a few minutes, so they run
# only when no unit row has failed.
suites() {    # log
    : > "$1.unit"
    for binary in \
        src/proxy/http/unit_tests/test_http \
        src/iocore/cache/CacheUnmarshalCompat \
        src/records/test_records \
        plugins/experimental/stale_response/unit_tests/test_stale_response
    do
        ( cd "$build/$(dirname "$binary")" && "./$(basename "$binary")" '[fine]' ) >> "$1.unit" 2>&1 \
            || echo "FAILED-SUITE $binary" >> "$1.unit"
    done
    : > "$1.integration"
    if ! grep -q '^FAILED-SUITE' "$1.unit"; then
        python3 "$src/$tests/integration.py" --ats "$install" --workdir "$work/it" \
            ${MUTANTS_BASELINE:+--baseline "$MUTANTS_BASELINE"} > "$1.integration" 2>&1 || true
    fi
}

# Descriptions of the rows that failed.
failed_rows() {    # log
    {
        grep -h -E '^  row\.description := ' "$1.unit" | sed -E 's/^  row\.description := //' | sort -u
        grep -h -E '^FAIL ' "$1.integration" | sed -E 's/^FAIL +[a-z]+ +[a-z]+ +//'
        # A suite that died without naming a row still counts.
        if ! grep -q -E '^  row\.description := ' "$1.unit"; then
            grep -h '^FAILED-SUITE' "$1.unit"
        fi
    } || true
}

# 1. The tree as it is.

echo
echo "== Fixed tree =="
mkdir "$src"
tar -C "$root" --exclude=.git -cf - . | tar -C "$src" -xf -
# shellcheck disable=SC2086
cmake -S "$src" -B "$build" -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo -DBUILD_EXPERIMENTAL_PLUGINS=ON \
    -DBUILD_TESTING=ON -DCMAKE_INSTALL_PREFIX="$install" ${MUTANTS_CMAKE:-} > "$work/fixed.configure" 2>&1
if ! compile "$work/fixed.build"; then
    echo "The fixed tree does not build; see $work/fixed.build" >&2
    exit 1
fi
suites "$work/fixed"
rows=$(failed_rows "$work/fixed")
if [ -n "$rows" ] || ! grep -q -E '^[0-9]+ of [0-9]+ rows passed' "$work/fixed.integration"; then
    echo "FAILED on the fixed tree; see $work/fixed.unit and $work/fixed.integration" >&2
    echo "$rows" >&2
    exit 1
fi
grep -h -E '^All tests passed|rows passed' "$work/fixed.unit" "$work/fixed.integration"

# 2. One mistake at a time.

status=0
table=$work/table
: > "$table"

for patch in "$root/$tests"/mutants/*.patch; do
    name=$(basename "$patch" .patch)
    case "$name" in
        *"${MUTANTS_ONLY:-}"*) ;;
        *) continue ;;
    esac
    log=$work/$name
    echo
    echo "== Mutant $name: $(head -1 "$patch") =="

    patch -s -p1 -d "$src" < "$patch"
    if compile "$log.build"; then
        suites "$log"
        rows=$(failed_rows "$log")
        if [ -n "$rows" ]; then
            result="caught by $(echo "$rows" | wc -l) rows"
            echo "$rows" | sed 's/^/    /' | head -12
        else
            result="SURVIVED"
            status=1
        fi
    else
        result="BUILD FAILED"
        status=1
    fi
    patch -s -R -p1 -d "$src" < "$patch"
    echo "$name: $result"
    printf '%-34s %s\n' "$name" "$result" >> "$table"
done

echo
echo "== Summary =="
cat "$table"
if [ "$status" != 0 ]; then
    echo "A mutant survived or did not build; logs in $work" >&2
fi
exit "$status"
