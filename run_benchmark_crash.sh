#!/bin/bash
# 只跑 Crash 测试，用 time 命令计时
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RAFT_DIR="$SCRIPT_DIR/raft"
CANDIDATE_DIR="$SCRIPT_DIR/6"
RESULTS_DIR="$SCRIPT_DIR/stress_test_results"
TIMESTAMP=$(date +%Y%m%d_%H%M%S)
RESULT_FILE="$RESULTS_DIR/benchmark_crash_${TIMESTAMP}.txt"
export STRESS_PROPOSALS=10000
export STRESS_TIMEOUT=5m
RUNS=10

mkdir -p "$RESULTS_DIR"

if [ ! -f "$RAFT_DIR/raft.go.bak" ]; then
    cp "$RAFT_DIR/raft.go" "$RAFT_DIR/raft.go.bak"
fi

echo "Crash Test Benchmark - $(date)" | tee "$RESULT_FILE"
echo "Proposals: 10000, Runs: $RUNS" | tee -a "$RESULT_FILE"
echo "========================================" | tee -a "$RESULT_FILE"

run_crash_test() {
    local version_label=$1
    local run_num=$2
    local start=$(date +%s%N)
    cd "$RAFT_DIR"
    output=$(go test -count=1 -timeout 10m -run TestRealisticStress3NodesWithCrash ./rafttest -v 2>&1)
    local exit_code=$?
    local end=$(date +%s%N)
    local elapsed_ms=$(( (end - start) / 1000000 ))
    local elapsed_sec=$(echo "scale=3; $elapsed_ms / 1000" | bc)

    if echo "$output" | grep -q "timeout waiting for commit"; then
        echo "$elapsed_sec | $version_label | Run $run_num | TIMEOUT | $elapsed_sec" >> "$RESULT_FILE"
        return 1
    fi

    if [ $exit_code -eq 0 ]; then
        echo "$elapsed_sec | $version_label | Run $run_num | PASS | $elapsed_sec" >> "$RESULT_FILE"
        echo "$elapsed_sec"
        return 0
    else
        echo "$elapsed_sec | $version_label | Run $run_num | FAIL | $elapsed_sec" >> "$RESULT_FILE"
        return 1
    fi
}

echo "" | tee -a "$RESULT_FILE"

# Official
echo "--- Official raft.go Crash ---" | tee -a "$RESULT_FILE"
cp "$RAFT_DIR/raft.go.bak" "$RAFT_DIR/raft.go"
for i in $(seq 1 $RUNS); do
    printf "  Run %2d/%d ... " $i $RUNS | tee -a "$RESULT_FILE"
    t=$(run_crash_test "Official" "$i")
    if [ $? -eq 0 ]; then
        printf "%ss OK\n" "$t" | tee -a "$RESULT_FILE"
    else
        printf "TIMEOUT\n" | tee -a "$RESULT_FILE"
    fi
done

# Candidate 6/raft.go
echo "" | tee -a "$RESULT_FILE"
echo "--- 6/raft.go Crash ---" | tee -a "$RESULT_FILE"
cp "$CANDIDATE_DIR/raft.go" "$RAFT_DIR/raft.go"
for i in $(seq 1 $RUNS); do
    printf "  Run %2d/%d ... " $i $RUNS | tee -a "$RESULT_FILE"
    t=$(run_crash_test "6/raft.go" "$i")
    if [ $? -eq 0 ]; then
        printf "%ss OK\n" "$t" | tee -a "$RESULT_FILE"
    else
        printf "TIMEOUT\n" | tee -a "$RESULT_FILE"
    fi
done

# Restore
cp "$RAFT_DIR/raft.go.bak" "$RAFT_DIR/raft.go"

# Summary
echo "" | tee -a "$RESULT_FILE"
echo "========================================" | tee -a "$RESULT_FILE"
echo "Summary" | tee -a "$RESULT_FILE"
echo "========================================" | tee -a "$RESULT_FILE"

for ver in Official "6/raft.go"; do
    vals=$(grep "PASS.*$ver" "$RESULT_FILE" | cut -d'|' -f1 | tr -d ' ')
    count=$(echo "$vals" | grep -c . || echo 0)
    if [ "$count" -ge 1 ]; then
        avg=$(echo "$vals" | awk '{sum+=$1; n++} END {printf "%.3f", sum/n}')
        min=$(echo "$vals" | awk 'BEGIN{m=9999} {if($1<m) m=$1} END {printf "%.3f", m}')
        max=$(echo "$vals" | awk 'BEGIN{M=0} {if($1>M) M=$1} END {printf "%.3f", M}')
        echo "$ver | Crash | avg=${avg}s min=${min}s max=${max}s (${count}/${RUNS} passed)" | tee -a "$RESULT_FILE"
    else
        echo "$ver | Crash | No passes" | tee -a "$RESULT_FILE"
    fi
done

echo "" | tee -a "$RESULT_FILE"
echo "Complete: $(date)" | tee -a "$RESULT_FILE"
