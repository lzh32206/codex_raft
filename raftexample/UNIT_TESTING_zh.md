# raft 官方单元测试命令清单

```bash
cd /mnt/d/ETCD/raft
export GOPROXY=https://proxy.golang.org,direct
```

```bash
go test -count=1 -short -timeout 5m .
```
**能直接测 `raft.go`。** 在内存里构造 1～5 个节点，对状态机发 `Step()` 或走 `Node`/`RawNode` API，不启动 etcd、不涉及 KV 读写。覆盖：单节点选举与提案提交；多节点选 Leader、日志复制与多数派提交；PreVote / CheckQuorum；Learner；Leader 转移；快照安装与恢复；增删节点等配置变更；ReadIndex 线性一致性读；网络分区、乱序/滞后消息、慢 Follower；以及 `testdata/` 文本驱动的多步交互场景（单节点上线、选举、ForgetLeader、异步落盘等）。约 230 项。

```bash
go test -count=1 -short -timeout 5m -v . 2>&1 | grep -E '^(--- FAIL|FAIL\t)'
```
与上条相同，只打印失败项；无输出表示全过。

```bash
go test -count=1 -short -timeout 5m -skip 'TestStateTransition|TestInteraction' .
```
**能直接测 `raft.go`**，但跳过两项：非法状态转换是否 panic、datadriven 交互日志场景。其余算法用例仍全跑。

```bash
go test -count=1 -short -timeout 5m -skip 'TestStateTransition|TestInteraction' ./...
```
上条主包测试 + 子包。子包四件套（`quorum` `confchange` `tracker` `raftpb`）**不测 `raft.go`**，只测各自目录里的配套库；`rafttest` **间接测 `raft.go`**（5 节点真实 `Node` 循环：选 Leader、连续 Propose、节点重启/暂停）。

```bash
go test -count=1 -timeout 15m -skip 'TestStateTransition|TestInteraction' ./...
```
同上全模块，超时 15m、无 `-short`，作完整验收。

```bash
go test -count=1 -bench=. -benchmem -run=^$ .
```
**能测 `raft.go` 性能，不测正确性。** 单节点 Propose→Ready→落盘吞吐；`Status()` / `RawNode` 提案路径耗时与内存分配。

```bash
go test -count=1 -bench=. -benchmem -run=^$ ./quorum ./rafttest
```
**不测 `raft.go` 逻辑。** `quorum` 测投票索引计算性能；`rafttest` 测 3 节点提案吞吐（间接走 `raft.go`）。

```bash
go test -count=1 -short -timeout 3m ./quorum ./confchange ./tracker ./raftpb
```
**不测 `raft.go`。** 分别测：多数派/联合配置怎么算票和提交位点、配置变更算法、Follower 复制进度跟踪、protobuf 消息类型。`raft.go` 会调用它们，但这些测试不进入你的状态机代码。

```bash
go test -count=1 -short -timeout 5m ./rafttest
```
**间接测 `raft.go`。** 5 节点集群：等 Leader、连续提交、运行中重启节点、暂停/恢复网络，看 commit 能否收敛。

```bash
go test -count=1 -timeout 10m -run TestInteraction -v .
```
**能直接测 `raft.go`。** 只跑 datadriven 交互：按 `testdata/*.txt` 脚本逐步驱动多节点（选举、配置变更、快照、CheckQuorum、ForgetLeader 等），逐行比对日志与消息输出。

```bash
go test -count=1 -run '^TestRawNodeStart$' -v .
```
**能直接测 `raft.go`。** 只跑某一个具体用例；改 `-run` 后面的名字即可定位单点失败。

```bash
go test -count=1 -timeout 30m -run TestStress ./rafttest -v
```
**间接测 `raft.go`（压力 + 正确性）。** 跑 `rafttest/stress_test.go` 全部六项：单节点正常网络；三节点正常/丢包；五节点正常/丢包/混沌。每项发数千条提案，等 commit 收敛后校验日志一致、载荷无缺失。默认 `-short` 会跳过；本命令不含 `-short`。

```bash
STRESS_PROPOSALS=5000 go test -count=1 -timeout 15m -run TestStressSingleNode ./rafttest -v
```
**间接测 `raft.go`。** 单节点，网络正常。

```bash
STRESS_PROPOSALS=5000 go test -count=1 -timeout 15m -run TestStressMultiNode3Clean ./rafttest -v
```
**间接测 `raft.go`。** 三节点，网络正常。

```bash
STRESS_PROPOSALS=5000 STRESS_TIMEOUT=10m go test -count=1 -timeout 20m -run TestStressMultiNode3Lossy ./rafttest -v
```
**间接测 `raft.go`。** 三节点，网络延迟 + 5% 丢包。丢包场景建议加大 `STRESS_TIMEOUT`（默认 5m）。

```bash
STRESS_PROPOSALS=5000 go test -count=1 -timeout 15m -run TestStressMultiNode5Clean ./rafttest -v
```
**间接测 `raft.go`。** 五节点，网络正常。

```bash
STRESS_PROPOSALS=5000 STRESS_TIMEOUT=10m go test -count=1 -timeout 20m -run TestStressMultiNode5Lossy ./rafttest -v
```
**间接测 `raft.go`。** 五节点，网络延迟 + 5% 丢包。

```bash
STRESS_PROPOSALS=3000 STRESS_TIMEOUT=10m go test -count=1 -timeout 25m -run TestStressMultiNode5Chaos ./rafttest -v
```
**间接测 `raft.go`。** 五节点混沌：暂停/停服/重启 + 延迟丢包，验证容错后仍能收敛。

压力测试源码：`raft/rafttest/stress_test.go`。
- `STRESS_PROPOSALS`：提案条数（默认 3000）
- `STRESS_TIMEOUT`：commit 收敛等待时间，如 `5m`、`10m`（各用例有默认值，丢包/混沌建议 10m 以上）
- `go test -timeout`：整个测试进程上限，应大于 `STRESS_TIMEOUT`

---

## 官方测试清单（按测试文件）

路径均相对于 `raft/` 模块根目录。表驱动用例在 `go test -v` 下会展开为 `#N` 子项，此处列出顶层 `Test*` / `Benchmark*` / `Example*` 及 datadriven 脚本文件。

### raft_test.go（核心 Raft 状态机，直接测 `raft.go`）

- `TestProgressLeader`：Leader 侧 Follower 复制进度更新
- `TestProgressResumeByHeartbeatResp`：心跳响应恢复已暂停的复制
- `TestProgressPaused`：复制暂停状态
- `TestProgressFlowControl`：复制流控（inflight 限制）
- `TestUncommittedEntryLimit`：未提交条目数量上限
- `TestLeaderElection`：多节点 Leader 选举
- `TestLeaderElectionPreVote`：开启 PreVote 的选举
- `TestLearnerElectionTimeout`：Learner 选举超时行为
- `TestLearnerPromotion`：Learner 晋升为 Voter
- `TestLearnerCanVote`：Learner 是否可投票
- `TestLeaderCycle`：Leader 任期循环
- `TestLeaderCyclePreVote`：PreVote 下的 Leader 任期循环
- `TestLeaderElectionOverwriteNewerLogs`：选举时以较新日志覆盖
- `TestLeaderElectionOverwriteNewerLogsPreVote`：PreVote 下以较新日志覆盖
- `TestVoteFromAnyState`：各状态下处理 Vote 请求
- `TestPreVoteFromAnyState`：各状态下处理 PreVote 请求
- `TestLogReplication`：日志复制与多数派提交
- `TestLearnerLogReplication`：向 Learner 复制日志
- `TestSingleNodeCommit`：单节点提交
- `TestCannotCommitWithoutNewTermEntry`：无当前任期 dummy entry 时不能提交旧任期日志
- `TestCommitWithoutNewTermEntry`：特殊条件下可提交
- `TestDuelingCandidates`：双 Candidate 竞争
- `TestDuelingPreCandidates`：双 PreCandidate 竞争
- `TestCandidateConcede`：Candidate 认输
- `TestSingleNodeCandidate`：单节点自举为 Candidate
- `TestSingleNodePreCandidate`：单节点 PreCandidate
- `TestOldMessages`：过期消息被忽略
- `TestProposal`：Leader 提案与复制
- `TestProposalByProxy`：Follower 转发提案
- `TestCommit`：提交索引推进
- `TestPastElectionTimeout`：选举超时触发
- `TestStepIgnoreOldTermMsg`：忽略旧任期消息
- `TestHandleMsgApp`：处理 AppendEntries（MsgApp）
- `TestHandleHeartbeat`：处理心跳
- `TestHandleHeartbeatResp`：处理心跳响应
- `TestRaftFreesReadOnlyMem`：ReadIndex 完成后释放只读状态内存
- `TestMsgAppRespWaitReset`：MsgApp 响应等待重置
- `TestRecvMsgVote`：接收 Vote 消息
- `TestRecvMsgPreVote`：接收 PreVote 消息
- `TestStateTransition`：合法/非法角色状态转换（非法应 panic）
- `TestAllServerStepdown`：各角色收到高任期消息后退位
- `TestCandidateResetTermMsgHeartbeat`：Candidate 收到心跳后重置任期
- `TestCandidateResetTermMsgApp`：Candidate 收到 MsgApp 后重置任期
- `TestCandidateSelfVoteAfterLostElection`：落选后自投一票
- `TestCandidateSelfVoteAfterLostElectionPreVote`：PreVote 下落选后自投
- `TestCandidateDeliversPreCandidateSelfVoteAfterBecomingCandidate`：PreCandidate 自投延迟送达
- `TestLeaderMsgAppSelfAckAfterTermChange`：Leader 任期变更后自 Ack
- `TestLeaderStepdownWhenQuorumActive`：CheckQuorum 下活跃多数派时 Leader 退位
- `TestLeaderStepdownWhenQuorumLost`：失去多数派时 Leader 退位
- `TestLeaderSupersedingWithCheckQuorum`：CheckQuorum 下新 Leader 取代旧 Leader
- `TestLeaderElectionWithCheckQuorum`：CheckQuorum 下的选举
- `TestFreeStuckCandidateWithCheckQuorum`：CheckQuorum 释放卡住的 Candidate
- `TestNonPromotableVoterWithCheckQuorum`：不可晋升 Voter 与 CheckQuorum
- `TestDisruptiveFollower`：破坏性 Follower（扰乱 quorum）
- `TestDisruptiveFollowerPreVote`：PreVote 下破坏性 Follower
- `TestReadOnlyOptionSafe`：ReadIndex 安全模式（需 quorum 确认）
- `TestReadOnlyWithLearner`：含 Learner 的 ReadIndex
- `TestReadOnlyOptionLease`：ReadIndex 租约模式
- `TestReadOnlyForNewLeader`：新 Leader 的 ReadIndex
- `TestReadOnlyDuplicateRequest`：重复 ReadIndex 请求去重
- `TestLeaderAppResp`：Leader 处理 AppResp
- `TestBcastBeat`：Leader 广播心跳
- `TestRecvMsgBeat`：Follower 接收心跳
- `TestLeaderIncreaseNext`：Leader 推进 next 索引
- `TestSendAppendForProgressProbe`：Probe 状态下发送 Append
- `TestSendAppendForProgressReplicate`：Replicate 状态下发送 Append
- `TestSendAppendForProgressSnapshot`：Snapshot 状态下发送 Append
- `TestRecvMsgUnreachable`：处理 Unreachable 消息
- `TestRestore`：从 ConfState 恢复
- `TestRestoreWithLearner`：含 Learner 的恢复
- `TestRestoreWithVotersOutgoing`：含 outgoing voters 的恢复
- `TestRestoreVoterToLearner`：Voter 降级为 Learner 的恢复
- `TestRestoreLearnerPromotion`：Learner 晋升的恢复
- `TestLearnerReceiveSnapshot`：Learner 接收快照
- `TestRestoreIgnoreSnapshot`：恢复时忽略快照
- `TestProvideSnap`：Leader 提供快照
- `TestIgnoreProvidingSnap`：忽略重复提供快照
- `TestRestoreFromSnapMsg`：从快照消息恢复
- `TestSlowNodeRestore`：慢节点恢复快照
- `TestStepConfig`：处理配置变更条目
- `TestStepIgnoreConfig`：忽略非法配置变更
- `TestNewLeaderPendingConfig`：新 Leader 待处理配置
- `TestAddNode`：添加节点
- `TestAddLearner`：添加 Learner
- `TestAddNodeCheckQuorum`：CheckQuorum 下添加节点
- `TestRemoveNode`：移除节点
- `TestRemoveLearner`：移除 Learner
- `TestPromotable`：节点是否可晋升
- `TestRaftNodes`：节点集合查询
- `TestCampaignWhileLeader`：Leader 主动 Campaign
- `TestPreCampaignWhileLeader`：Leader 主动 PreCampaign
- `TestCommitAfterRemoveNode`：移除节点后提交
- `TestLeaderTransferToUpToDateNode`：Leader 转移给已同步节点
- `TestLeaderTransferToUpToDateNodeFromFollower`：Follower 发起转移给已同步节点
- `TestLeaderTransferWithCheckQuorum`：CheckQuorum 下 Leader 转移
- `TestLeaderTransferToSlowFollower`：转移给慢 Follower
- `TestLeaderTransferAfterSnapshot`：快照后 Leader 转移
- `TestLeaderTransferToSelf`：转移给自己
- `TestLeaderTransferToNonExistingNode`：转移给不存在节点
- `TestLeaderTransferTimeout`：Leader 转移超时
- `TestLeaderTransferIgnoreProposal`：转移期间忽略提案
- `TestLeaderTransferReceiveHigherTermVote`：转移中收到更高任期投票
- `TestLeaderTransferRemoveNode`：转移中移除节点
- `TestLeaderTransferDemoteNode`：转移中降级节点
- `TestLeaderTransferBack`：转移回退
- `TestLeaderTransferSecondTransferToAnotherNode`：连续转移给另一节点
- `TestLeaderTransferSecondTransferToSameNode`：连续转移给同一节点
- `TestTransferNonMember`：非成员发起转移
- `TestNodeWithSmallerTermCanCompleteElection`：较小任期节点完成选举
- `TestPreVoteWithSplitVote`：PreVote 分裂投票
- `TestPreVoteWithCheckQuorum`：PreVote + CheckQuorum
- `TestLearnerCampaign`：Learner 发起竞选
- `TestPreVoteMigrationCanCompleteElection`：PreVote 迁移后完成选举
- `TestPreVoteMigrationWithFreeStuckPreCandidate`：迁移后释放卡住的 PreCandidate
- `TestConfChangeCheckBeforeCampaign`：竞选前检查 v1 配置变更
- `TestConfChangeV2CheckBeforeCampaign`：竞选前检查 v2 配置变更
- `TestFastLogRejection`：快速日志拒绝（term/index 优化）
- `TestLogReplicationWithReorderedMessage`：乱序消息下的日志复制

### raft_paper_test.go（对照 Raft 论文，直接测 `raft.go`）

- `TestFollowerUpdateTermFromMessage`：Follower 从消息更新任期
- `TestCandidateUpdateTermFromMessage`：Candidate 从消息更新任期
- `TestLeaderUpdateTermFromMessage`：Leader 从消息更新任期
- `TestRejectStaleTermMessage`：拒绝过期任期消息
- `TestStartAsFollower`：启动时为 Follower
- `TestLeaderBcastBeat`：Leader 广播心跳（论文语义）
- `TestFollowerStartElection`：Follower 发起选举
- `TestCandidateStartNewElection`：Candidate 发起新选举
- `TestLeaderElectionInOneRoundRPC`：一轮 RPC 完成选举
- `TestFollowerVote`：Follower 投票逻辑
- `TestCandidateFallback`：Candidate 回退为 Follower
- `TestFollowerElectionTimeoutRandomized`：Follower 选举超时随机化
- `TestCandidateElectionTimeoutRandomized`：Candidate 选举超时随机化
- `TestFollowersElectionTimeoutNonconflict`：多 Follower 超时不冲突
- `TestCandidatesElectionTimeoutNonconflict`：多 Candidate 超时不冲突
- `TestLeaderStartReplication`：Leader 开始复制
- `TestLeaderCommitEntry`：Leader 提交条目
- `TestLeaderAcknowledgeCommit`：Leader 确认提交
- `TestLeaderCommitPrecedingEntries`：Leader 提交前序条目
- `TestFollowerCommitEntry`：Follower 提交条目
- `TestFollowerCheckMsgApp`：Follower 校验 MsgApp
- `TestFollowerAppendEntries`：Follower 追加条目
- `TestLeaderSyncFollowerLog`：Leader 同步 Follower 日志
- `TestVoteRequest`：投票请求处理
- `TestVoter`：投票者资格
- `TestLeaderOnlyCommitsLogFromCurrentTerm`：Leader 只提交当前任期日志

### raft_snap_test.go（快照，直接测 `raft.go`）

- `TestSendingSnapshotSetPendingSnapshot`：发送快照时设置 pending snapshot
- `TestPendingSnapshotPauseReplication`：pending snapshot 暂停复制
- `TestSnapshotFailure`：快照发送失败
- `TestSnapshotSucceed`：快照发送成功
- `TestSnapshotAbort`：快照发送中止

### raft_flow_control_test.go（MsgApp 流控，直接测 `raft.go`）

- `TestMsgAppFlowControlFull`：inflight 满时停止发送
- `TestMsgAppFlowControlMoveForward`：inflight 释放后推进
- `TestMsgAppFlowControlRecvHeartbeat`：收到心跳后恢复流控

### node_test.go（`Node` API，直接测 `raft.go`）

- `TestNodeStep`：Step 投递消息
- `TestNodeStepUnblock`：Step 不阻塞
- `TestNodePropose`：Propose 提案
- `TestDisableProposalForwarding`：禁用提案转发
- `TestNodeReadIndexToOldLeader`：向旧 Leader 发 ReadIndex
- `TestNodeProposeConfig`：Propose 配置变更
- `TestNodeProposeAddDuplicateNode`：重复添加节点
- `TestBlockProposal`：阻塞提案
- `TestNodeProposeWaitDropped`：提案等待与丢弃
- `TestNodeTick`：Tick 驱动
- `TestNodeStop`：Stop 停止
- `TestNodeStart`：Start 启动与 Ready 循环
- `TestNodeRestart`：Restart 重启
- `TestNodeRestartFromSnapshot`：从快照重启
- `TestNodeAdvance`：Advance 推进 Ready
- `TestSoftStateEqual`：SoftState 相等比较
- `TestIsHardStateEqual`：HardState 相等比较
- `TestNodeProposeAddLearnerNode`：添加 Learner 节点
- `TestAppendPagination`：Append 分页
- `TestCommitPagination`：Commit 分页
- `TestCommitPaginationWithAsyncStorageWrites`：异步落盘下的 Commit 分页
- `TestNodeCommitPaginationAfterRestart`：重启后 Commit 分页

### node_bench_test.go（`Node` 性能）

- `BenchmarkOneNode`：单节点 Propose→Ready→落盘吞吐

### rawnode_test.go（`RawNode` API，直接测 `raft.go`）

- `TestRawNodeStep`：RawNode Step
- `TestRawNodeProposeAndConfChange`：Propose 与普通/配置变更
- `TestRawNodeJointAutoLeave`：Joint 配置自动离开
- `TestRawNodeProposeAddDuplicateNode`：重复添加节点
- `TestRawNodeReadIndex`：ReadIndex
- `TestRawNodeStart`：启动与 bootstrap
- `TestRawNodeRestart`：重启
- `TestRawNodeRestartFromSnapshot`：从快照重启
- `TestRawNodeStatus`：Status 查询
- `TestRawNodeCommitPaginationAfterRestart`：重启后 Commit 分页
- `TestRawNodeBoundedLogGrowthWithPartition`：分区下日志增长有界
- `TestRawNodeConsumeReady`：消费 Ready
- `BenchmarkStatus`：`Status()` 耗时与分配
- `BenchmarkRawNode`：RawNode 提案路径耗时与分配

### log_test.go（已提交日志数据结构）

- `TestFindConflict`：查找日志冲突索引
- `TestFindConflictByTerm`：按任期查找冲突
- `TestIsUpToDate`：日志是否足够新
- `TestAppend`：追加日志
- `TestLogMaybeAppend`：条件追加
- `TestCompactionSideEffects`：压缩副作用
- `TestHasNextCommittedEnts`：是否有待应用已提交条目
- `TestNextCommittedEnts`：取下批已提交条目
- `TestAcceptApplying`：接受应用进度
- `TestAppliedTo`：应用到指定索引
- `TestNextUnstableEnts`：取未稳定条目
- `TestCommitTo`：提交到指定索引
- `TestStableTo`：稳定到指定索引
- `TestStableToWithSnap`：含快照的 stableTo
- `TestCompaction`：日志压缩
- `TestLogRestore`：日志恢复
- `TestIsOutOfBounds`：索引越界检查
- `TestTerm`：查询任期
- `TestTermWithUnstableSnapshot`：含 unstable 快照的任期
- `TestSlice`：日志切片
- `TestScan`：日志扫描

### log_unstable_test.go（未稳定日志）

- `TestUnstableMaybeFirstIndex`：maybe first index
- `TestMaybeLastIndex`：maybe last index
- `TestUnstableMaybeTerm`：maybe term
- `TestUnstableRestore`：恢复
- `TestUnstableNextEntries`：取下批未稳定条目
- `TestUnstableNextSnapshot`：取待发送快照
- `TestUnstableAcceptInProgress`：接受 in-progress 条目
- `TestUnstableStableTo`：稳定到指定位置
- `TestUnstableTruncateAndAppend`：截断并追加

### storage_test.go（`MemoryStorage`）

- `TestStorageTerm`：查询任期
- `TestStorageEntries`：查询条目范围
- `TestStorageLastIndex`：最后索引
- `TestStorageFirstIndex`：首索引
- `TestStorageCompact`：压缩
- `TestStorageCreateSnapshot`：创建快照
- `TestStorageAppend`：追加
- `TestStorageApplySnapshot`：应用快照

### util_test.go（工具函数）

- `TestDescribeEntry`：条目描述字符串
- `TestLimitSize`：按大小截断条目列表
- `TestIsLocalMsg`：是否本地消息
- `TestIsResponseMsg`：是否响应消息
- `TestPayloadSizeOfEmptyEntry`：空条目载荷大小

### types_test.go（类型辅助）

- `TestEntryID`：EntryID 比较
- `TestLogSlice`：LogSlice 操作

### interaction_test.go（datadriven 多节点交互，直接测 `raft.go`）

- `TestInteraction`：遍历 `testdata/`，逐步驱动多节点并比对输出
  - `async_storage_writes.txt`：异步落盘
  - `async_storage_writes_append_aba_race.txt`：异步落盘 ABA 竞态
  - `campaign.txt`：竞选
  - `campaign_learner_must_vote.txt`：Learner 必须投票的竞选
  - `checkquorum.txt`：CheckQuorum
  - `confchange_disable_validation.txt`：关闭配置校验
  - `confchange_v1_add_single.txt`：v1 添加单节点
  - `confchange_v1_remove_leader.txt`：v1 移除 Leader
  - `confchange_v1_remove_leader_stepdown.txt`：v1 移除 Leader 后退位
  - `confchange_v2_add_double_auto.txt`：v2 连续添加（auto leave）
  - `confchange_v2_add_double_implicit.txt`：v2 连续添加（implicit）
  - `confchange_v2_add_single_auto.txt`：v2 添加单节点（auto）
  - `confchange_v2_add_single_explicit.txt`：v2 添加单节点（explicit）
  - `confchange_v2_replace_leader.txt`：v2 替换 Leader
  - `confchange_v2_replace_leader_stepdown.txt`：v2 替换 Leader 后退位
  - `forget_leader.txt`：ForgetLeader
  - `forget_leader_prevote_checkquorum.txt`：ForgetLeader + PreVote + CheckQuorum
  - `forget_leader_read_only_lease_based.txt`：ForgetLeader + 租约 ReadIndex
  - `heartbeat_resp_recovers_from_probing.txt`：心跳响应从 Probe 恢复
  - `lagging_commit.txt`：滞后提交
  - `prevote.txt`：PreVote
  - `prevote_checkquorum.txt`：PreVote + CheckQuorum
  - `probe_and_replicate.txt`：Probe 转 Replicate
  - `replicate_pause.txt`：复制暂停
  - `single_node.txt`：单节点上线
  - `slow_follower_after_compaction.txt`：压缩后慢 Follower
  - `snapshot_succeed_via_app_resp.txt`：通过 AppResp 触发快照成功
  - `snapshot_succeed_via_app_resp_behind.txt`：落后节点通过 AppResp 快照成功

### example_test.go（示例，文档用）

- `ExampleNode`：`Node` 使用示例

### quorum/datadriven_test.go（多数派/联合 quorum 计算）

- `TestDataDriven`：遍历 `quorum/testdata/`
  - `majority_vote.txt`：多数派投票结果
  - `majority_commit.txt`：多数派提交索引
  - `joint_vote.txt`：联合配置投票
  - `joint_commit.txt`：联合配置提交索引

### quorum/quick_test.go（quorum quickcheck）

- `TestQuick`
  - `majority_commit`：CommittedIndex 实现与朴素算法一致

### quorum/majority_test.go

- `TestDescribe`：配置描述字符串

### quorum/bench_test.go（quorum 性能）

- `BenchmarkMajorityConfig_CommittedIndex`：提交索引计算性能

### confchange/datadriven_test.go（配置变更算法）

- `TestConfChangeDataDriven`：遍历 `confchange/testdata/`
  - `zero.txt`：零配置
  - `update.txt`：更新节点
  - `simple_safety.txt`：简单变更安全性
  - `simple_promote_demote.txt`：简单晋升/降级
  - `simple_idempotency.txt`：简单变更幂等
  - `joint_safety.txt`：joint 变更安全性
  - `joint_learners_next.txt`：joint 下 Learner 处理
  - `joint_idempotency.txt`：joint 变更幂等
  - `joint_autoleave.txt`：joint 自动离开

### confchange/quick_test.go（配置变更 quickcheck）

- `TestConfChangeQuick`：简单变更与 joint 变更结果一致（property-based）

### confchange/restore_test.go

- `TestRestore`：从 Tracker 状态恢复配置

### tracker/progress_test.go（Follower 复制进度）

- `TestProgressString`：进度字符串
- `TestProgressIsPaused`：是否暂停
- `TestProgressResume`：恢复复制
- `TestProgressBecomeProbe`：进入 Probe 状态
- `TestProgressBecomeReplicate`：进入 Replicate 状态
- `TestProgressBecomeSnapshot`：进入 Snapshot 状态
- `TestProgressUpdate`：更新 match/next
- `TestProgressMaybeDecr`：可能递减 next

### tracker/inflights_test.go（inflight 窗口）

- `TestInflightsAdd`：添加 inflight
- `TestInflightFreeTo`：释放到指定索引
- `TestInflightsFull`：窗口已满
- `TestInflightsReset`：重置

### raftpb/raft_test.go（protobuf 消息）

- `TestProtoMemorySizes`：各消息类型内存占用

### raftpb/confstate_test.go

- `TestConfState_Equivalent`：ConfState 等价（顺序无关）

### raftpb/confchange_test.go

- `TestLeaveJoint`：离开 joint 配置的 protobuf 辅助

### rafttest/node_test.go（多节点集成，间接测 `raft.go`）

- `TestBasicProgress`：5 节点选 Leader、连续 Propose、commit 收敛
- `TestRestart`：运行中 stop/restart 节点后 commit 收敛
- `TestPause`：暂停/恢复网络后 commit 收敛

### rafttest/network_test.go（模拟网络）

- `TestNetworkDrop`：丢包率统计
- `TestNetworkDelay`：延迟统计

### rafttest/node_bench_test.go（集成性能）

- `BenchmarkProposal3Nodes`：3 节点提案吞吐

### rafttest/stress_test.go（压力测试，间接测 `raft.go`；`-short` 跳过）

- `TestStressSingleNode`：单节点、网络正常
- `TestStressMultiNode3Clean`：3 节点、网络正常
- `TestStressMultiNode3Lossy`：3 节点、延迟 + 5% 丢包
- `TestStressMultiNode5Clean`：5 节点、网络正常
- `TestStressMultiNode5Lossy`：5 节点、延迟 + 5% 丢包
- `TestStressMultiNode5Chaos`：5 节点混沌（pause/stop/restart + 丢包）

### 无测试函数的文件

- `diff_test.go`：diff 工具（供 `TestInteraction` rewrite 使用）
- `node_util_test.go`：`Node` 测试辅助 harness
