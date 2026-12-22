#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Run at the OpenSearch checkout root with OS_HOME pointing to stock 3.9.0.
set -eu
export PATH="${OS_HOME:?}/jdk/bin:$PATH"
lib="$OS_HOME/lib/*"
out=$(mktemp -d)
echo "Results in $out" >&2
src=server/src/main/java/org/opensearch/index/mapper/SourceToParse.java
for mode in prior volatile release; do
    mkdir "$out/$mode"
    if [ "$mode" = release ]; then
        cp "$src" "$out/$mode/"
    else
        git show 15b5bd85d04991bf1f6db5c1d57bb1cb5dabb5be:"$src" > "$out/$mode/SourceToParse.java"
    fi
    if [ "$mode" = prior ]; then
        # The original plugin constructed a separate engine term on successful native ingest.
        sed 's/patched && source.id().equals(id) ? source.uid() : new Term/new Term/' spike/IngestProfile.java > "$out/$mode/IngestProfile.java"
    else
        cp spike/IngestProfile.java "$out/$mode/"
    fi
    javac -proc:none -cp "$lib" -d "$out/$mode" "$out/$mode/"*.java libs/core/src/main/java/org/opensearch/core/common/bytes/CompositeBytesReference.java
done
for mode in prior volatile release release prior volatile volatile release prior prior release volatile volatile prior release release volatile prior; do
    java -Xms512m -Xmx512m -XX:ActiveProcessorCount=4 -cp "$out/$mode:$lib" IngestProfile spike > "$out/round"
    sed "s/^spike/$mode/" "$out/round"
done > "$out/results.txt"
python3 - "$out/results.txt" <<'PY'
import statistics
import sys
rows = {}
with open(sys.argv[1]) as results:
    for line in results:
        mode, size, split, cpu, allocated = line.split()
        rows.setdefault((mode, size, split), []).append((int(cpu), int(allocated)))
for key, values in rows.items():
    assert len(values) == 42
    print(*key, *(statistics.median(column) for column in zip(*values)))
PY
