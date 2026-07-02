// Copyright 2015 The etcd Authors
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
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

// 环境变量：
//   - STRESS_PROPOSALS：提案条数，默认 3000
//   - STRESS_TIMEOUT：commit 收敛等待时间，如 5m、10m；未设置则用各用例默认值

func stressProposals() int {
	if v := os.Getenv("STRESS_PROPOSALS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return 3000
}

func stressTimeout(fallback time.Duration) time.Duration {
	if v := os.Getenv("STRESS_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			return d
		}
	}
	return fallback
}

func proposalData(seq uint64) []byte {
	return []byte(fmt.Sprintf("stress-proposal-%d", seq))
}

func activeNodes(ns []*node) []*node {
	out := make([]*node, 0, len(ns))
	for _, n := range ns {
		if n.Node != nil {
			out = append(out, n)
		}
	}
	return out
}

func waitLeaderWithTimeout(t *testing.T, ns []*node, timeout time.Duration) int {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		leaders := make(map[uint64]int)
		for i, n := range ns {
			if n.Node == nil {
				continue
			}
			lead := n.Status().SoftState.Lead
			if lead != raft.None {
				leaders[lead] = i
			}
		}
		if len(leaders) == 1 {
			for _, idx := range leaders {
				return idx
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("timeout waiting for a single leader")
	return -1
}

func waitCommitConvergeWithTimeout(t *testing.T, ns []*node, target uint64, timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		online := activeNodes(ns)
		require.NotEmpty(t, online, "no active raft nodes")

		commits := make(map[uint64]int)
		for _, n := range online {
			commit := n.Status().HardState.GetCommit()
			commits[commit]++
		}
		if len(commits) == 1 {
			for c := range commits {
				if c >= target {
					return
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for commit >= %d to converge on active nodes (limit %s)", target, timeout)
}

func nodeCommit(n *node) uint64 {
	return n.Status().HardState.GetCommit()
}

func verifyCommittedLogs(t *testing.T, ns []*node) {
	t.Helper()

	var refCommit uint64
	var refEntries []*raftpb.Entry
	for i, n := range ns {
		commit := nodeCommit(n)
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

func verifyProposalPayloads(t *testing.T, ns []*node, proposals int) {
	t.Helper()

	seen := make(map[string]struct{}, proposals)
	for _, n := range ns {
		commit := nodeCommit(n)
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

func startCluster(t *testing.T, ids ...uint64) ([]*node, *raftNetwork) {
	t.Helper()

	peers := make([]raft.Peer, len(ids))
	for i, id := range ids {
		peers[i] = raft.Peer{ID: id}
	}
	nt := newRaftNetwork(ids...)
	nodes := make([]*node, len(ids))
	for i, id := range ids {
		nodes[i] = startNode(id, peers, nt.nodeNetwork(id))
	}
	time.Sleep(50 * time.Millisecond)
	return nodes, nt
}

func stopCluster(nodes []*node) {
	for _, n := range nodes {
		if n.Node != nil {
			n.stop()
		}
	}
}

// applyLossyNetwork 为集群注入广播延迟与环状 5% 丢包。
func applyLossyNetwork(nt *raftNetwork, ids []uint64) {
	for _, id := range ids {
		nt.delay(0, id, 20*time.Millisecond, 0.3)
	}
	for i := 0; i < len(ids); i++ {
		from := ids[i]
		to := ids[(i+1)%len(ids)]
		nt.drop(from, to, 0.05)
	}
}

func runBasicStress(
	t *testing.T,
	nodes []*node,
	proposals int,
	leaderWait time.Duration,
	convergeWait time.Duration,
) {
	t.Helper()

	leaderIdx := waitLeaderWithTimeout(t, nodes, leaderWait)
	for i := 1; i <= proposals; i++ {
		err := nodes[leaderIdx].Propose(t.Context(), proposalData(uint64(i)))
		require.NoError(t, err)
	}

	waitCommitConvergeWithTimeout(t, nodes, uint64(proposals), convergeWait)
	verifyCommittedLogs(t, nodes)
	verifyProposalPayloads(t, nodes, proposals)
}

const noLimit uint64 = 1 << 30

// TestStressSingleNode 单节点，网络正常。
func TestStressSingleNode(t *testing.T) {
	if testing.Short() {
		t.Skip("skip stress test in -short mode")
	}

	proposals := stressProposals()
	nodes, _ := startCluster(t, 1)
	defer stopCluster(nodes)

	runBasicStress(t, nodes, proposals, 10*time.Second, stressTimeout(2*time.Minute))
}

// TestStressMultiNode3Clean 三节点，网络正常。
func TestStressMultiNode3Clean(t *testing.T) {
	if testing.Short() {
		t.Skip("skip stress test in -short mode")
	}

	proposals := stressProposals()
	nodes, _ := startCluster(t, 1, 2, 3)
	defer stopCluster(nodes)

	runBasicStress(t, nodes, proposals, 15*time.Second, stressTimeout(3*time.Minute))
}

// TestStressMultiNode3Lossy 三节点，网络延迟 + 丢包。
func TestStressMultiNode3Lossy(t *testing.T) {
	if testing.Short() {
		t.Skip("skip stress test in -short mode")
	}

	proposals := stressProposals()
	nodes, nt := startCluster(t, 1, 2, 3)
	defer stopCluster(nodes)

	applyLossyNetwork(nt, []uint64{1, 2, 3})
	runBasicStress(t, nodes, proposals, 15*time.Second, stressTimeout(5*time.Minute))
}

// TestStressMultiNode5Clean 五节点，网络正常。
func TestStressMultiNode5Clean(t *testing.T) {
	if testing.Short() {
		t.Skip("skip stress test in -short mode")
	}

	proposals := stressProposals()
	nodes, _ := startCluster(t, 1, 2, 3, 4, 5)
	defer stopCluster(nodes)

	runBasicStress(t, nodes, proposals, 20*time.Second, stressTimeout(3*time.Minute))
}

// TestStressMultiNode5Lossy 五节点，网络延迟 + 丢包。
func TestStressMultiNode5Lossy(t *testing.T) {
	if testing.Short() {
		t.Skip("skip stress test in -short mode")
	}

	proposals := stressProposals()
	nodes, nt := startCluster(t, 1, 2, 3, 4, 5)
	defer stopCluster(nodes)

	applyLossyNetwork(nt, []uint64{1, 2, 3, 4, 5})
	runBasicStress(t, nodes, proposals, 20*time.Second, stressTimeout(5*time.Minute))
}

// TestStressMultiNode5Chaos 五节点混沌：分阶段暂停/停服/重启，并叠加延迟丢包。
func TestStressMultiNode5Chaos(t *testing.T) {
	if testing.Short() {
		t.Skip("skip stress test in -short mode")
	}

	proposals := stressProposals()
	nodes, nt := startCluster(t, 1, 2, 3, 4, 5)
	defer stopCluster(nodes)

	applyLossyNetwork(nt, []uint64{1, 2, 3, 4, 5})

	leaderIdx := waitLeaderWithTimeout(t, nodes, 20*time.Second)

	phase := proposals / 5
	for phaseIdx := 0; phaseIdx < 5; phaseIdx++ {
		start := phaseIdx*phase + 1
		end := (phaseIdx + 1) * phase
		if phaseIdx == 4 {
			end = proposals
		}

		switch phaseIdx {
		case 1:
			nodes[(leaderIdx+1)%5].pause()
		case 2:
			nodes[(leaderIdx+1)%5].resume()
			nodes[(leaderIdx+2)%5].stop()
		case 3:
			nodes[(leaderIdx+2)%5].restart()
			time.Sleep(100 * time.Millisecond)
			nt.drop(nodes[(leaderIdx+1)%5].id, nodes[(leaderIdx+2)%5].id, 0.1)
		case 4:
			nt.drop(nodes[(leaderIdx+1)%5].id, nodes[(leaderIdx+2)%5].id, 0)
		}

		leaderIdx = waitLeaderWithTimeout(t, nodes, 30*time.Second)
		for i := start; i <= end; i++ {
			err := nodes[leaderIdx].Propose(t.Context(), proposalData(uint64(i)))
			require.NoError(t, err)
		}
	}

	require.Len(t, activeNodes(nodes), 5, "all nodes should be online before final verification")
	waitCommitConvergeWithTimeout(t, nodes, uint64(proposals), stressTimeout(5*time.Minute))
	verifyCommittedLogs(t, nodes)
	verifyProposalPayloads(t, nodes, proposals)
}
