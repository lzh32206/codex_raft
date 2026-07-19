#!/bin/bash
# Raft 压力测试基准：官方 vs 6/raft.go | 丢包 vs 崩溃
# 每种组合跑 N 次（默认 10），提取测试用时

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RAFT_DIR="$SCRIPT_DIR/raft"
CANDIDATE_DIR="$SCRIPT_DIR/6"
RESULTS_DIR="$SCRIPT_DIR/stress_test_results"
TIMESTAMP=$(date +%Y%m%d_%H%M%S)
RESULT_FILE="$RESULTS_DIR/benchmark_${TIMESTAMP}.txt"
export STRESS_PROPOSALS=${STRESS_PROPOSALS:-10000}
export STRESS_TIMEOUT=${STRESS_TIMEOUT:-5m}
RUNS=${BENCH_RUNS:-10}

mkdir -p "$RESULTS_DIR"

# 确保备份存在
if [ ! -f "$RAFT_DIR/raft.go.bak" ]; then
    cp "$RAFT_DIR/raft.go" "$RAFT_DIR/raft.go.bak"
fi

echo "Raft Benchmark - $(date)" | tee "$RESULT_FILE"
echo "Proposals: $STRESS_PROPOSALS, Runs per combo: $RUNS" | tee -a "$RESULT_FILE"
echo "========================================" | tee -a "$RESULT_FILE"

run_single_test() {
    local version_label=$1
    local test_name=$2
    local run_num=$3

    cd "$RAFT_DIR"

    # 用 go test -v 捕获完整输出，解析第一行 "All commits converged in X" 出现的时间
    output=$(go test -count=1 -timeout 10m -run "$test_name" ./rafttest -v 2>&1)
    exit_code=$?

    # 从 "All commits converged in X (Y proposals/sec)" 行提取用时
    time_str=$(echo "$output" | grep "All commits converged in" | sed -n 's/.*All commits converged in \([^ ]*\) .*/\1/p')

    # 检查是否超时失败
    if echo "$output" | grep -q "timeout waiting for commit"; then
        # 提取卡住的 commit 值
        stuck_commit=$(echo "$output" | grep "timeout waiting for commit" | sed -n 's/.*commit >= \([0-9]*\) .*/\1/p')
        echo "$version_label | $test_name | Run $run_num | TIMEOUT | stuck at commit $stuck_commit | 0" >> "$RESULT_FILE"
        return 1
    fi

    if [ -z "$time_str" ]; then
        if [ $exit_code -eq 0 ]; then
            echo "$version_label | $test_name | Run $run_num | PASS | unknown_duration | 0" >> "$RESULT_FILE"
        else
            echo "$version_label | $test_name | Run $run_num | FAIL | exit_code=$exit_code | 0" >> "$RESULT_FILE"
        fi
        return $exit_code
    fi

    # 将时间转换为秒（支持 4.684311s 格式）
    time_sec=$(echo "$time_str" | sed 's/s$//')
    echo "$version_label | $test_name | Run $run_num | PASS | $time_str | $time_sec" >> "$RESULT_FILE"
    return 0
}

# ============ 测试官方版本 ============
echo "" | tee -a "$RESULT_FILE"
echo "--- Official raft.go ---" | tee -a "$RESULT_FILE"
cp "$RAFT_DIR/raft.go.bak" "$RAFT_DIR/raft.go"

for test in TestRealisticStress3NodesLossy TestRealisticStress3NodesWithCrash; do
    echo "  Test: $test" | tee -a "$RESULT_FILE"
    PASS_COUNT=0
    for i in $(seq 1 $RUNS); do
        printf "    Run %2d/%d ... " $i $RUNS | tee -a "$RESULT_FILE"
        if run_single_test "Official" "$test" "$i"; then
            PASS_COUNT=$((PASS_COUNT + 1))
            printf "OK\n" | tee -a "$RESULT_FILE"
        else
            printf "FAIL\n" | tee -a "$RESULT_FILE"
        fi
    done
    echo "  Result: $PASS_COUNT/$RUNS passed" | tee -a "$RESULT_FILE"
    echo "" | tee -a "$RESULT_FILE"
done

# ============ 测试 6/raft.go 版本 ============
echo "--- Candidate 6/raft.go ---" | tee -a "$RESULT_FILE"
cp "$CANDIDATE_DIR/raft.go" "$RAFT_DIR/raft.go"

for test in TestRealisticStress3NodesLossy TestRealisticStress3NodesWithCrash; do
    echo "  Test: $test" | tee -a "$RESULT_FILE"
    PASS_COUNT=0
    for i in $(seq 1 $RUNS); do
        printf "    Run %2d/%d ... " $i $RUNS | tee -a "$RESULT_FILE"
        if run_single_test "6/raft.go" "$test" "$i"; then
            PASS_COUNT=$((PASS_COUNT + 1))
            printf "OK\n" | tee -a "$RESULT_FILE"
        else
            printf "FAIL\n" | tee -a "$RESULT_FILE"
        fi
    done
    echo "  Result: $PASS_COUNT/$RUNS passed" | tee -a "$RESULT_FILE"
    echo "" | tee -a "$RESULT_FILE"
done

# ============ 恢复官方版本 ============
cp "$RAFT_DIR/raft.go.bak" "$RAFT_DIR/raft.go"

# ============ 统计汇总 ============
echo "========================================" | tee -a "$RESULT_FILE"
echo "Summary" | tee -a "$RESULT_FILE"
echo "========================================" | tee -a "$RESULT_FILE"

for version in Official "6/raft.go"; do
    for test in TestRealisticStress3NodesLossy TestRealisticStress3NodesWithCrash; do
        times=$(grep "^$version | $test" "$RESULT_FILE" | grep "PASS" | cut -d'|' -f5 | sed 's/^ //; s/s$//')
        count=$(echo "$times" | grep -c . || echo 0)
        if [ "$count" -ge 1 ]; then
            avg=$(echo "$times" | awk '{sum+=$1; n++} END {if(n>0) printf "%.3f", sum/n}')
            total_time=$(echo "$times" | awk '{sum+=$1; n++} END {printf "%.3f", sum}')
            echo "$version | $test | Avg: ${avg}s across ${count} passes" | tee -a "$RESULT_FILE"
        else
            echo "$version | $test | No passes" | tee -a "$RESULT_FILE"
        fi
    done
done

echo "" | tee -a "$RESULT_FILE"
echo "Benchmark complete: $(date)" | tee -a "$RESULT_FILE"
echo "Results saved to: $RESULT_FILE"
