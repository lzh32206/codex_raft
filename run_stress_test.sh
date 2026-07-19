#!/bin/bash
# 自动化压力测试脚本：对比 6/raft.go 和官方原版 raft.go

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RAFT_DIR="$SCRIPT_DIR/raft"
CANDIDATE_DIR="$SCRIPT_DIR/6"
RESULTS_DIR="$SCRIPT_DIR/stress_test_results"

# 颜色输出
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo "========================================"
echo "Raft Stress Test Comparison"
echo "========================================"
echo ""

# 创建结果目录
mkdir -p "$RESULTS_DIR"
TIMESTAMP=$(date +%Y%m%d_%H%M%S)
RESULT_FILE="$RESULTS_DIR/comparison_${TIMESTAMP}.txt"

echo "Results will be saved to: $RESULT_FILE"
echo ""

# 备份官方 raft.go
if [ ! -f "$RAFT_DIR/raft.go.bak" ]; then
    echo "Backing up official raft.go..."
    cp "$RAFT_DIR/raft.go" "$RAFT_DIR/raft.go.bak"
fi

# 测试配置
export STRESS_PROPOSALS=${STRESS_PROPOSALS:-15000}
export STRESS_TIMEOUT=${STRESS_TIMEOUT:-15m}
TEST_TIMEOUT="30m"

echo "Test Configuration:"
echo "  Proposals: $STRESS_PROPOSALS"
echo "  Stress Timeout: $STRESS_TIMEOUT"
echo "  Test Timeout: $TEST_TIMEOUT"
echo ""

# 函数：运行测试
run_test() {
    local version=$1
    local raft_file=$2

    echo "========================================" | tee -a "$RESULT_FILE"
    echo "Testing: $version" | tee -a "$RESULT_FILE"
    echo "========================================" | tee -a "$RESULT_FILE"
    echo "" | tee -a "$RESULT_FILE"

    # 复制 raft.go
    cp "$raft_file" "$RAFT_DIR/raft.go"

    # 运行压力测试
    echo "Running realistic stress tests..." | tee -a "$RESULT_FILE"
    START_TIME=$(date +%s)

    cd "$RAFT_DIR"

    # 运行测试，捕获输出
    go test -count=1 -timeout "$TEST_TIMEOUT" -run TestRealisticStress ./rafttest -v 2>&1 | tee -a "$RESULT_FILE"
    TEST_EXIT_CODE=${PIPESTATUS[0]}

    if [ $TEST_EXIT_CODE -eq 0 ]; then
        TEST_RESULT="PASSED"
        RESULT_COLOR=$GREEN
    else
        TEST_RESULT="FAILED"
        RESULT_COLOR=$RED
    fi

    END_TIME=$(date +%s)
    ELAPSED=$((END_TIME - START_TIME))

    echo "" | tee -a "$RESULT_FILE"
    echo -e "${RESULT_COLOR}Result: $TEST_RESULT${NC}" | tee -a "$RESULT_FILE"
    echo "Elapsed time: ${ELAPSED}s" | tee -a "$RESULT_FILE"
    echo "" | tee -a "$RESULT_FILE"

    cd "$SCRIPT_DIR"

    return $([ "$TEST_RESULT" = "PASSED" ] && echo 0 || echo 1)
}

# 初始化结果文件
{
    echo "Raft Stress Test Comparison"
    echo "=============================="
    echo "Timestamp: $(date)"
    echo "Proposals: $STRESS_PROPOSALS"
    echo "Stress Timeout: $STRESS_TIMEOUT"
    echo "Test Timeout: $TEST_TIMEOUT"
    echo ""
} > "$RESULT_FILE"

# 测试官方版本
OFFICIAL_RESULT=0
run_test "Official raft.go" "$RAFT_DIR/raft.go.bak" || OFFICIAL_RESULT=$?

# 测试候选版本 6
CANDIDATE_RESULT=0
if [ -f "$CANDIDATE_DIR/raft.go" ]; then
    run_test "Candidate 6/raft.go" "$CANDIDATE_DIR/raft.go" || CANDIDATE_RESULT=$?
else
    echo -e "${RED}Error: $CANDIDATE_DIR/raft.go not found${NC}" | tee -a "$RESULT_FILE"
    CANDIDATE_RESULT=1
fi

# 恢复官方版本
echo "Restoring official raft.go..."
cp "$RAFT_DIR/raft.go.bak" "$RAFT_DIR/raft.go"

# 汇总结果
echo "" | tee -a "$RESULT_FILE"
echo "========================================" | tee -a "$RESULT_FILE"
echo "Summary" | tee -a "$RESULT_FILE"
echo "========================================" | tee -a "$RESULT_FILE"

if [ $OFFICIAL_RESULT -eq 0 ]; then
    echo -e "${GREEN}✓ Official raft.go: PASSED${NC}" | tee -a "$RESULT_FILE"
else
    echo -e "${RED}✗ Official raft.go: FAILED${NC}" | tee -a "$RESULT_FILE"
fi

if [ $CANDIDATE_RESULT -eq 0 ]; then
    echo -e "${GREEN}✓ Candidate 6/raft.go: PASSED${NC}" | tee -a "$RESULT_FILE"
else
    echo -e "${RED}✗ Candidate 6/raft.go: FAILED${NC}" | tee -a "$RESULT_FILE"
fi

echo "" | tee -a "$RESULT_FILE"

# 判断总体结果
if [ $OFFICIAL_RESULT -eq 0 ] && [ $CANDIDATE_RESULT -eq 0 ]; then
    echo -e "${GREEN}All tests passed!${NC}" | tee -a "$RESULT_FILE"
    exit 0
elif [ $OFFICIAL_RESULT -ne 0 ]; then
    echo -e "${YELLOW}Warning: Official version failed. Environment or test may have issues.${NC}" | tee -a "$RESULT_FILE"
    exit 2
else
    echo -e "${RED}Candidate version failed while official passed.${NC}" | tee -a "$RESULT_FILE"
    exit 1
fi
