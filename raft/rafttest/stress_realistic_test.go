// Copyright 2024 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package rafttest

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

// TestRealisticStress3NodesLossy 使用真实网络模型和真实 WAL 的 3 节点压力测试
// 这个测试更贴近真实系统：
// - 无缓冲 channel + 异步发送（而非 1024 固定队列）
// - 真实磁盘 WAL 持久化（而非 MemoryStorage）
// - 更高的提案量（可配置到 50k+）
func TestRealisticStress3NodesLossy(t *testing.T) {
	if testing.Short() {
		t.Skip("skip realistic stress test in -short mode")
	}

	proposals := stressProposals()
	if proposals < 10000 {
		proposals = 10000 // 最低 1 万条提案
	}

	walRootDir := filepath.Join(os.TempDir(), fmt.Sprintf("raft-realistic-stress-%d", time.Now().Unix()))
	defer os.RemoveAll(walRootDir)

	peers := []raft.Peer{{ID: 1}, {ID: 2}, {ID: 3}}
	nt := newRealisticRaftNetwork(1, 2, 3)
	defer nt.stop()

	nodes := make([]*nodeWithWAL, 3)
	for i := uint64(1); i <= 3; i++ {
		nodes[i-1] = startNodeWithWAL(i, peers, nt.nodeNetwork(i), walRootDir)
	}
	defer func() {
		for _, n := range nodes {
			if n.Node != nil {
				n.stop()
			}
			n.cleanup()
		}
	}()

	// 应用 lossy network（延迟 + 丢包）
	applyLossyNetworkRealistic(nt, []uint64{1, 2, 3})

	t.Logf("Starting realistic stress test: %d proposals, 3 nodes with lossy network", proposals)
	startTime := time.Now()

	// 等待 leader
	leaderIdx := waitLeaderWithTimeoutWAL(t, nodes, 20*time.Second)
	t.Logf("Leader elected: node %d", nodes[leaderIdx].id)

	// 发送提案
	for i := 1; i <= proposals; i++ {
		err := nodes[leaderIdx].Propose(t.Context(), proposalData(uint64(i)))
		require.NoError(t, err)
		if i%1000 == 0 {
			t.Logf("Proposed %d/%d", i, proposals)
		}
	}

	// 等待收敛（更长的超时时间，因为提案量大）
	timeout := stressTimeout(15 * time.Minute)
	t.Logf("Waiting for commit convergence (timeout: %s)", timeout)
	waitCommitConvergeWithTimeoutWAL(t, nodes, uint64(proposals), timeout)

	elapsed := time.Since(startTime)
	t.Logf("All commits converged in %s (%.1f proposals/sec)", elapsed, float64(proposals)/elapsed.Seconds())

	// 验证日志一致性
	verifyCommittedLogsWAL(t, nodes)
	verifyProposalPayloadsWAL(t, nodes, proposals)

	t.Logf("✓ Realistic stress test passed: %d proposals, %d nodes, lossy network", proposals, len(nodes))
}

// TestRealisticStress3NodesWithCrash 带节点崩溃重启的压力测试
func TestRealisticStress3NodesWithCrash(t *testing.T) {
	if testing.Short() {
		t.Skip("skip realistic stress test in -short mode")
	}

	proposals := stressProposals()
	if proposals < 10000 {
		proposals = 10000
	}

	walRootDir := filepath.Join(os.TempDir(), fmt.Sprintf("raft-realistic-crash-%d", time.Now().Unix()))
	defer os.RemoveAll(walRootDir)

	peers := []raft.Peer{{ID: 1}, {ID: 2}, {ID: 3}}
	nt := newRealisticRaftNetwork(1, 2, 3)
	defer nt.stop()

	nodes := make([]*nodeWithWAL, 3)
	for i := uint64(1); i <= 3; i++ {
		nodes[i-1] = startNodeWithWAL(i, peers, nt.nodeNetwork(i), walRootDir)
	}
	defer func() {
		for _, n := range nodes {
			if n.Node != nil {
				n.stop()
			}
			n.cleanup()
		}
	}()

	applyLossyNetworkRealistic(nt, []uint64{1, 2, 3})

	t.Logf("Starting crash recovery test: %d proposals, 3 nodes", proposals)

	leaderIdx := waitLeaderWithTimeoutWAL(t, nodes, 20*time.Second)
	t.Logf("Initial leader: node %d", nodes[leaderIdx].id)

	// 发送前半部分提案
	halfProposals := proposals / 2
	for i := 1; i <= halfProposals; i++ {
		err := nodes[leaderIdx].Propose(t.Context(), proposalData(uint64(i)))
		require.NoError(t, err)
		if i%1000 == 0 {
			t.Logf("Proposed %d/%d (phase 1)", i, halfProposals)
		}
	}

	// 崩溃并重启一个非 leader 节点
	crashNodeIdx := (leaderIdx + 1) % 3
	t.Logf("Crashing node %d", nodes[crashNodeIdx].id)
	nodes[crashNodeIdx].stop()
	time.Sleep(2 * time.Second)

	t.Logf("Restarting node %d from WAL", nodes[crashNodeIdx].id)
	nodes[crashNodeIdx].restart()
	time.Sleep(2 * time.Second)

	// 发送后半部分提案
	leaderIdx = waitLeaderWithTimeoutWAL(t, nodes, 20*time.Second)
	t.Logf("Leader after crash: node %d", nodes[leaderIdx].id)

	for i := halfProposals + 1; i <= proposals; i++ {
		err := nodes[leaderIdx].Propose(t.Context(), proposalData(uint64(i)))
		require.NoError(t, err)
		if i%1000 == 0 {
			t.Logf("Proposed %d/%d (phase 2)", i, proposals)
		}
	}

	// 等待收敛
	timeout := stressTimeout(15 * time.Minute)
	t.Logf("Waiting for final convergence")
	waitCommitConvergeWithTimeoutWAL(t, nodes, uint64(proposals), timeout)

	// 验证
	verifyCommittedLogsWAL(t, nodes)
	verifyProposalPayloadsWAL(t, nodes, proposals)

	t.Logf("✓ Crash recovery test passed")
}

func applyLossyNetworkRealistic(nt *realisticRaftNetwork, ids []uint64) {
	// delay() 按 conn{from, to} 查表，from 必须是真实发送方节点 ID
	// 才会生效；此前用不存在的节点 0 作为 from，delay 从未真正命中。
	for _, from := range ids {
		for _, to := range ids {
			if from != to {
				nt.delay(from, to, 20*time.Millisecond, 0.3)
			}
		}
	}
	for i := 0; i < len(ids); i++ {
		from := ids[i]
		to := ids[(i+1)%len(ids)]
		nt.drop(from, to, 0.05)
	}
}

func waitLeaderWithTimeoutWAL(t *testing.T, nodes []*nodeWithWAL, timeout time.Duration) int {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		// leaders 记录每个节点各自认为的 leader ID -> 有多少节点认可这个 ID。
		// 之前的写法用 leader ID 做 key、遍历下标 i 做 value，返回的是
		// "最后一个被遍历到的节点下标"而不是"leader 节点自身的下标"，
		// 两者恰好不同时，Propose() 就会被发给一个 Follower。
		leaders := make(map[uint64]int)
		for _, n := range nodes {
			if n.Node == nil {
				continue
			}
			lead := n.Status().SoftState.Lead
			if lead != raft.None {
				leaders[lead]++
			}
		}
		if len(leaders) == 1 {
			for leadID := range leaders {
				for i, n := range nodes {
					if n.id == leadID {
						return i
					}
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("timeout waiting for a single leader")
	return -1
}

func waitCommitConvergeWithTimeoutWAL(t *testing.T, nodes []*nodeWithWAL, target uint64, timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	lastLog := time.Now()
	for time.Now().Before(deadline) {
		online := 0
		commits := make(map[uint64]int)
		for _, n := range nodes {
			if n.Node != nil {
				online++
				commit := n.Status().HardState.GetCommit()
				commits[commit]++
			}
		}
		require.NotZero(t, online, "no active raft nodes")

		if len(commits) == 1 {
			for c := range commits {
				if c >= target {
					return
				}
			}
		}

		// 每 10 秒打印一次进度
		if time.Since(lastLog) > 10*time.Second {
			var commitVals []uint64
			for c := range commits {
				commitVals = append(commitVals, c)
			}
			t.Logf("Progress: commits=%v, target=%d", commitVals, target)
			lastLog = time.Now()
		}

		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for commit >= %d to converge (limit %s)", target, timeout)
}

func verifyCommittedLogsWAL(t *testing.T, nodes []*nodeWithWAL) {
	t.Helper()

	var refCommit uint64
	var refEntries []*raftpb.Entry
	for i, n := range nodes {
		commit := n.Status().HardState.GetCommit()
		require.Greater(t, commit, uint64(0), "node %d has zero commit", n.id)

		entries, err := n.storage.Entries(1, commit+1, noLimit)
		require.NoError(t, err)

		if i == 0 {
			refCommit = commit
			refEntries = entries
			continue
		}
		require.Equal(t, refCommit, commit, "node %d commit diverged", n.id)
		require.Equal(t, len(refEntries), len(entries), "node %d entry count diverged", n.id)
		for j := range refEntries {
			require.Equal(t, refEntries[j].Index, entries[j].Index)
			require.Equal(t, refEntries[j].Term, entries[j].Term)
			require.Equal(t, refEntries[j].Type, entries[j].Type)
			require.Equal(t, refEntries[j].Data, entries[j].Data)
		}
	}
}

func verifyProposalPayloadsWAL(t *testing.T, nodes []*nodeWithWAL, proposals int) {
	t.Helper()

	seen := make(map[string]struct{}, proposals)
	for _, n := range nodes {
		commit := n.Status().HardState.GetCommit()
		entries, err := n.storage.Entries(1, commit+1, noLimit)
		require.NoError(t, err)

		for _, e := range entries {
			if e.GetType() != raftpb.EntryNormal || len(e.Data) == 0 {
				continue
			}
			seen[string(e.Data)] = struct{}{}
		}
		break
	}

	for i := 1; i <= proposals; i++ {
		key := string(proposalData(uint64(i)))
		_, ok := seen[key]
		require.True(t, ok, "missing committed proposal %d", i)
	}
}
