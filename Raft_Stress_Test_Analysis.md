# Raft 压力测试分析文档

## 1. 测试框架概述

### 1.1 整体架构

这是一个**真实场景的 Raft 压力测试框架**，用于验证 Raft 算法实现在高负载、网络故障、节点崩溃等极端条件下的正确性。

**测试目标：** 对比官方 raft.go 和候选版本 6/raft.go 在压力测试下的表现。

### 1.2 核心组件

#### 1.2.1 nodeWithWAL (带 WAL 持久化的节点)

**文件：** `raft/rafttest/node_with_wal.go`

**功能：** 模拟真实 etcd 节点，使用磁盘 WAL 持久化日志。

**关键特性：**
- **真实磁盘持久化**：使用 etcd 的 WAL 库将日志写入磁盘
- **内存索引**：维护 MemoryStorage 用于快速查询
- **崩溃恢复**：可以从 WAL 完全恢复节点状态

**工作流程：**
```
1. 启动节点
   └─ 创建 WAL 目录 (/tmp/node-X-wal)
   └─ 初始化 raft.Node 和 MemoryStorage
   └─ 启动后台 goroutine

2. 处理 Ready 事件
   ├─ 先写 WAL（磁盘持久化）
   ├─ 模拟 1ms 磁盘同步延迟
   ├─ 更新内存索引
   ├─ 按消息类型分流到三条独立队列后顺序投递（修复后，见第 4、7 节）
   └─ 调用 Advance()

3. 崩溃重启
   ├─ 从 WAL 读取历史记录
   ├─ 重建 MemoryStorage
   └─ 调用 raft.RestartNode
```

#### 1.2.2 realisticRaftNetwork (真实网络模拟)

**文件：** `raft/rafttest/network_realistic.go`

**功能：** 模拟真实 TCP/IP 网络的行为。

**设计特点：**
- **大容量队列**：使用 10000 容量的 channel，模拟 TCP 接收缓冲区
- **原有测试**：使用 1024 固定队列，容易因队列满而丢包

**支持的故障模拟：**
1. **丢包** - 按概率随机丢弃消息
2. **延迟** - 随机延迟消息传递
3. **断线** - 完全隔离节点

#### 1.2.3 压力测试用例

**文件：** `raft/rafttest/stress_realistic_test.go`

##### 测试 1: TestRealisticStress3NodesLossy

**目标：** 在有损网络下测试大量提案的正确性

**流程：**
```
1. 启动 3 个节点（带 WAL）
2. 应用有损网络：延迟 + 5% 丢包率
3. 等待选举出 Leader
4. 发送 15000 条提案
5. 等待所有节点提交收敛（最多 15 分钟）
6. 验证：所有节点日志一致、所有提案已提交
```

##### 测试 2: TestRealisticStress3NodesWithCrash

**目标：** 测试节点崩溃重启后的恢复能力

**流程：**
```
1. 启动 3 节点，应用有损网络
2. 发送前 50% 的提案（7500 条）
3. 停止一个非 Leader 节点（模拟崩溃）
4. 从 WAL 重启该节点
5. 发送后 50% 的提案（7500 条）
6. 等待收敛并验证
```

---

## 2. 真实 etcd vs 测试框架对比

### 2.1 真实 etcd 系统（gRPC）

**架构：**
- 独立进程，可能跨机器
- gRPC/HTTP2 + Protobuf 序列化
- 完整的 TCP/IP 栈（保证同一连接上的字节流严格有序）
- 真实的网络延迟和故障

### 2.2 测试框架（Go Channel）

**架构：**
- 所有节点在同一进程
- Go channel 传递消息指针
- 人工模拟丢包和延迟
- 没有真实网络栈

### 2.3 差异对比表

| 维度 | 真实 etcd (gRPC) | 测试框架 (Channel) |
|------|------------------|-------------------|
| 进程隔离 | 独立进程，跨机器 | 单进程内的 goroutine |
| 序列化 | Protobuf 序列化 | 直接传递 Go 指针 |
| 网络栈 | 完整 TCP/IP 栈 | 无网络栈 |
| 消息顺序 | TCP 保证同连接严格有序 | 需要测试代码自己保证 |
| 延迟来源 | 物理传输 + 系统调用 | time.Sleep() |
| 重传机制 | TCP 自动重传 | Raft 应用层重试 |

### 2.4 为什么当前测试思路足够

1. **测试目标明确** - 关注的是 Raft 算法层，不是 gRPC 传输层
2. **核心逻辑覆盖** - Raft 正确性不依赖 gRPC 实现细节
3. **成本效益** - channel 测试快速（秒级 ~ 分钟级）
4. **前提条件** - 测试基础设施必须先如实还原真实网络的关键性质（尤其是"同一连接保序"），否则会把测试代码自己的缺陷误判成 Raft 的 bug，第 4 节就是一次完整的踩坑记录

**能够发现的问题：**
- ✅ Raft 算法逻辑错误
- ✅ 状态机转换错误
- ✅ 日志复制错误
- ✅ 并发竞态条件
- ✅ 消息丢失处理

**无法发现的问题：**
- ❌ Protobuf 序列化 bug
- ❌ gRPC 连接池管理错误
- ❌ TCP 慢启动、拥塞避免等

---

## 3. 问题现象与排查过程

### 3.1 最初的现象

在有损网络下跑 `TestRealisticStress3NodesLossy`（15000 条提案），多次运行反复出现同一种故障：

- 15000 条提案全部发送成功
- 三个节点的 commit index 最终**完全一致**，但停在一个远小于 15000 的数字（先后观测到 12027、12520、10074、14248 等，每次都不一样）
- 之后 15 分钟内**没有任何进展**，直到测试超时判定失败
- 正常情况下这个测试只需要几秒到十几秒就能跑完

**最初的错误判断：** 一开始怀疑是候选版本 `6/raft.go` 的 bug（怀疑 `maybeSendAppend` 里 `new(to)` 之类的指针用法有问题）。但后续发现**官方 `raft.go` 在完全相同的测试条件下也会卡死**，且卡住的位置、卡住的测试用例（Lossy 还是 WithCrash）每次都不固定。这说明问题不在 `raft.go` 本身（否则应该是确定性复现），而在测试基础设施里。这个错误判断本身也是一次教训：**没有先去读完整日志确认卡死瞬间到底发生了什么，就急着去猜测代码层面的 bug**，直到后面按你的要求"卡住就必须找到真正原因"，才逐一查清楚。

### 3.2 排查方法

把 `go test -v` 的输出完整保存到文件（而不是只看 `tail`），逐条比对卡死前后的日志变化，重点看：
- commit index 的变化轨迹（是持续推进后停住，还是从一开始就很挣扎）
- 有没有发生选举、term 有没有异常增长
- 测试代码打印的"当前 Leader 是谁"和 raft 库日志里"谁真的成为了 Leader"是否一致

这个方法揪出了三个独立的问题，缺一个都无法解释卡死现象的全貌。

---

## 4. 根因与修复：三个测试代码的 Bug

**结论先行：这三个问题全部在压力测试代码里（`raft/rafttest/node_with_wal.go` 和 `raft/rafttest/stress_realistic_test.go`），跟官方 `raft.go`、候选 `6/raft.go` 都没有关系。** 官方版本此前跑不通，是因为它被这套有缺陷的测试框架"冤枉"了；把测试代码修好之后，官方版本已经可以稳定通过。

### 4.1 Bug 1：消息发送破坏了顺序保证

**位置：** `raft/rafttest/node_with_wal.go`，节点的 `start()` 方法

**原代码：**
```go
// 异步发送消息
for _, m := range rd.Messages {
    mlocal := m
    go func() {
        time.Sleep(time.Duration(rand.Int63n(10)) * time.Millisecond)
        n.iface.send(mlocal)
    }()
}
```

**问题：** 每一条要发送的消息都单独开一个 goroutine，各自 sleep 随机时间后再发送。Go 的 goroutine 调度不保证任何顺序，即使原本连续发送的三条消息（比如 index=100、101、102），也完全可能乱序到达接收方（比如 101 先到，100 后到）。

**为什么这是个问题：** Raft 算法本身不处理消息乱序。它的设计前提是"同一个连接上发出去的消息，按发送顺序到达"——这正是真实系统里 TCP 协议提供的保证（操作系统内核负责把乱序到达的包排好序再交给应用层）。Raft 只处理"丢失"和"延迟"这两种真实网络会有的问题，从未设计成能应对乱序。这次的压力测试为了模拟"真实网络"，反而在真实网络里几乎不会发生的乱序上引入了大量噪音，这是模拟过头、和真实场景脱节的地方。

**修复：** 改成单个发送队列 + 一个专属 goroutine 顺序消费，网络层的丢包/延迟逻辑不变：

```go
// runSender 按入队顺序依次把消息交给网络层，模拟真实 TCP 连接的保序特性
func (n *nodeWithWAL) runSender() {
    for {
        select {
        case m := <-n.sendQueue:
            n.iface.send(m)
        case <-n.sendStopc:
            return
        }
    }
}
```
Ready() 处理时改为把消息推入队列而不是各自开 goroutine：
```go
for _, m := range rd.Messages {
    n.sendQueue <- m
}
```
同时，收到消息后的处理也从 `go n.Step(...)` 改为同步调用 `n.Step(...)`，避免在接收端又引入一次并发调用导致的处理顺序错乱。

**结果：** 修复后消息乱序问题消除，但**单独修这一个问题并不能让测试通过**——说明它只是让其它问题更容易触发的诱因之一，不是卡死的直接原因。

### 4.2 Bug 2：没有开启 PreVote 和 CheckQuorum，丢包引发选举风暴

这是本次排查中最容易被忽略、也最值得记录的一个问题，因为它涉及 Raft 协议里两个专门为了解决"有损网络下的稳定性"而设计的机制。

#### 4.2.1 没有这两个开关时会发生什么

**位置：** `raft/rafttest/node_with_wal.go`，节点启动时构造的 `raft.Config`

**原代码：**
```go
c := &raft.Config{
    ID:                        id,
    ElectionTick:              10,
    HeartbeatTick:             1,
    Storage:                   st,
    MaxSizePerMsg:             1024 * 1024,
    MaxInflightMsgs:           256,
    MaxUncommittedEntriesSize: 1 << 30,
    // 没有设置 PreVote、CheckQuorum
}
```

修复前完整跑一次卡死的测试，日志里能看到这样的内容：
```
3 is starting a new election at term 351
3 became candidate at term 352
...
3 is starting a new election at term 352
3 became candidate at term 353
...
（term 在几秒钟内从个位数飙升到 450+）
...
1 [term: 448] received a MsgVote message with higher term from 2 [term: 449]
1 became follower at term 449
1 [logterm: 2, index: 14270, vote: 0] rejected MsgVote from 2 [logterm: 2, index: 10073] at term 449
```

真正的 Leader（节点 1，日志进度遥遥领先，index=14270）被迫一次又一次地把自己的 term 追上去、变成 follower，即使它每次都拒绝投票（因为它知道自己的日志更新），这个"追term"的动作本身就会打断 Leader 正常的心跳和日志复制节奏。当这种情况发生的频率高到每隔几毫秒一次时，Leader 几乎没有窗口去正常工作，日志复制就停滞了。

三个节点的 commit index 最终完全一致（说明日志内容没有错），但停在一个远小于 target 的数字——这正是观测到的现象。

#### 4.2.2 PreVote 是什么

**要解决的问题：** 一个被网络分区暂时隔离、或者只是暂时收不到心跳的 Follower，会认为"很久没收到 Leader 心跳了，我要发起选举"，于是把自己的 term 自增并向其他节点发起投票请求（`MsgVote`）。

**没有 PreVote 时的风险：** Raft 规定"看到更高 term 的请求，必须无条件把自己的 term 追上去、变成 Follower"，即使最终没投票给它。这意味着，哪怕这个发起选举的节点根本选不赢（比如它被隔离在少数派里，永远拿不到多数票），它每发一次 `MsgVote`，都会强迫当前正常工作的 Leader 掉一次 term、变成 Follower，打断集群的正常服务。如果这个节点因为网络问题反复超时、反复发起选举，就会反复打断 Leader，形成"闹得所有人都不得安宁，但自己永远选不赢"的破坏性效果——Raft 论文里称之为 **disruptive server（扰乱型节点）** 问题。

**PreVote 的机制：** 在真正自增 term、发起正式选举之前，先发一轮"预投票"（`MsgPreVote`），这轮预投票**不会改变任何节点的 term**，只是问一句"如果我现在发起选举，你会投给我吗"。只有当预投票也能拿到多数派认可时，才会真正自增 term 进入候选人状态。这样，一个注定选不赢的节点（比如被隔离的少数派节点）会在预投票阶段就被拒绝，它自己的 term 也不会真的往上跳，自然也不会拿着一个"虚高"的 term 去打断正常工作的 Leader。

#### 4.2.3 CheckQuorum 是什么

**要解决的问题：** 即使有 PreVote，如果 Follower 判断"心跳超时"的阈值设置得不够宽容，网络稍微抖动（比如连续丢了几个心跳包）就可能频繁触发预投票请求，虽然预投票不会打断 Leader 的 term，但频繁的预投票交互本身仍然是一种噪音。

**CheckQuorum 的机制：** 给节点维护一个"最近是否见过活跃的 Leader"的租约状态。只要 Follower 最近确实收到过来自当前 Leader 的有效心跳，即使短暂丢了几个心跳包、election timeout 快到了，它也会**拒绝响应别的节点发来的预投票请求**（因为它知道 Leader 大概率还活着，只是网络抖动），日志里会看到：
```
3 [logterm: 2, index: 14248, vote: 1] ignored MsgPreVote from 2 [logterm: 2, index: 14248] at term 2: lease is not expired (remaining ticks: 9)
```
这条日志的意思是：节点 3 收到了节点 2 发来的预投票请求，但它判断"租约还没过期（剩 9 个 tick）"，于是直接忽略，不参与这次预投票，从根源上掐灭一次不必要的选举尝试。

同时，`CheckQuorum` 也会让 Leader 自己定期检查"我最近是否还能联系上多数派"，如果联系不上（比如 Leader 自己被隔离了），会主动下台变成 Follower，让集群能更快选出新的、真正可用的 Leader。

#### 4.2.4 修复

```go
c := &raft.Config{
    ID:                        id,
    ElectionTick:              10,
    HeartbeatTick:             1,
    Storage:                   st,
    MaxSizePerMsg:             1024 * 1024,
    MaxInflightMsgs:           256,
    MaxUncommittedEntriesSize: 1 << 30,
    // 真实 etcd 生产环境默认开启，用于防止有损网络下 follower
    // 因为丢失心跳而反复发起选举，扰乱已经工作正常的 leader
    PreVote:     true,
    CheckQuorum: true,
}
```
`restart()` 里重建节点时用到的 `raft.Config` 也要加上同样的两个字段，否则崩溃重启后的节点又会退回没有防护的状态。

**修复效果：** 同样跑一次原来会卡死的场景，选举相关日志从 902 行骤降到 25 行，term 全程稳定在 2，再没有出现 term 暴涨的情况。但**单独修这一个问题，测试仍然会卡死**（只是卡死时不再伴随疯狂选举），说明还有第三个问题没有解决。

### 4.3 Bug 3（决定性问题）：Leader 查找函数返回了错误的节点

**位置：** `raft/rafttest/stress_realistic_test.go`，`waitLeaderWithTimeoutWAL` 函数

**原代码：**
```go
func waitLeaderWithTimeoutWAL(t *testing.T, nodes []*nodeWithWAL, timeout time.Duration) int {
    deadline := time.Now().Add(timeout)
    for time.Now().Before(deadline) {
        leaders := make(map[uint64]int)
        for i, n := range nodes {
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
        ...
```

**这个函数原本的意图：** 遍历所有节点，每个节点都会报告"我认为当前 Leader 的节点 ID 是谁"（`SoftState.Lead`）。如果三个节点的看法完全一致（`len(leaders) == 1`），就返回这个 Leader 在 `nodes` 切片里的下标，方便后续调用 `nodes[leaderIdx].Propose(...)` 直接向 Leader 提交提案。

**实际的问题：** `leaders[lead] = i` 这一行把语义写反了——`lead`（Leader 的节点 ID）被当成 key，`i`（当前遍历到的下标，也就是"是谁在报告"）被当成 value。三个节点如果都认可同一个 Leader，这个 map 最终只会有一个 key，但对应的 value 是**最后一次遍历覆盖写入的下标**，不是"Leader 自己在 nodes 切片里的下标"。这两者只有在恰好相等的时候才是对的，其余情况下函数返回的就是一个错误的节点。

**验证证据：** 修复前的一次运行里，raft 库日志明确显示：
```
1 became leader at term 2
raft.node: 1 elected leader 1 at term 2
```
但测试代码打印的却是：
```
stress_realistic_test.go:73: Leader elected: node 3
```
节点 1 才是真正的 Leader，测试却认为是节点 3。

**引发的连锁问题：** 测试拿着这个错误的下标，把所有 `Propose()` 调用都发给了节点 3（一个 Follower）。Raft 协议规定 Follower 收到提案后会把它转发给真正的 Leader，所以测试一开始还能正常推进一段——但这个转发要经过一次额外的网络传输，而这次传输同样会被网络层按 5% 概率丢包，且**转发没有任何重试机制**，一旦某条提案在转发路径上被丢弃，它就永久消失，不会出现在任何节点的日志里。

由于测试主循环只负责把 15000 次 `Propose()` 调用发出去，并不检查每一条是否真正被提交，所以 "Proposed 15000/15000" 照常能打印出来。之后等待收敛时，三个节点会在提交完所有**实际收到**的提案后达成一致，然后**永久停留在一个小于 15000 的数字**——这正是最初观测到的现象：三个节点 commit 完全一致、但卡住不再变化。

**修复：**
```go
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
```
把 map 改成"Leader ID -> 认可它的节点数"（用于判断是否达成一致），返回下标前额外做一次真正的查找：遍历 `nodes`，找到 `n.id == leadID` 的那一个,再返回它的下标。

**修复效果（决定性）：** 单独看这一个 bug，它就是"精确卡在某个数字不再动"这个现象的直接原因。修复后，`Leader elected: node 1` 和日志里 `1 became leader` 完全一致，提案不再被错误转发。

### 4.4 三个修复叠加后的验证结果

三个问题修复后，重新运行验证：

| 测试 | 运行次数 | 结果 | 用时 |
|---|---|---|---|
| TestRealisticStress3NodesLossy | 4 次独立运行 | 全部 PASS | 4.66s ~ 5.29s |
| TestRealisticStress3NodesWithCrash | 1 次 | PASS | 12.01s |

提交速率稳定在 2900 ~ 3300 proposals/sec 区间，不再出现卡死。此前反复出现的"卡死 15 分钟后超时失败"现象没有再复现。

---

## 5. 附带修复：run_stress_test.sh 的结果判断错误

**位置：** `run_stress_test.sh`

**原代码：**
```bash
if go test -count=1 -timeout "$TEST_TIMEOUT" -run TestRealisticStress ./rafttest -v 2>&1 | tee -a "$RESULT_FILE"; then
    TEST_RESULT="PASSED"
```

**问题：** 命令通过管道 `|` 接到 `tee`，`if` 判断的是**管道最后一个命令（`tee`）的退出码**，而 `tee` 几乎总是返回 0。这导致即使 `go test` 内部测试失败（比如某个用例 FAIL），脚本依然会报告 "PASSED"。此前有一次实际运行中，日志里明确出现了 `--- FAIL: TestRealisticStress3NodesLossy`，但脚本汇总时仍打印 "All tests passed!"。

**修复：**
```bash
go test -count=1 -timeout "$TEST_TIMEOUT" -run TestRealisticStress ./rafttest -v 2>&1 | tee -a "$RESULT_FILE"
TEST_EXIT_CODE=${PIPESTATUS[0]}

if [ $TEST_EXIT_CODE -eq 0 ]; then
    TEST_RESULT="PASSED"
```
用 `${PIPESTATUS[0]}` 拿到管道里第一个命令（`go test`）的真实退出码。

---

## 6. 总结

### 6.1 结论

反复出现的"压力测试卡死 15 分钟"现象，**根因是测试代码本身的三个 bug，跟 Raft 核心算法（无论是官方 `raft.go` 还是候选 `6/raft.go`）无关**：

1. `node_with_wal.go`：消息发送用了"每条消息一个 goroutine"，破坏了 Raft 依赖的消息保序假设
2. `node_with_wal.go`：`raft.Config` 没开 `PreVote`/`CheckQuorum`，丢包会诱发选举风暴，反复打断 Leader
3. `stress_realistic_test.go`：`waitLeaderWithTimeoutWAL` 的 map 用反了，导致提案经常被发给 Follower，转发路径丢包后提案永久丢失（这是直接导致"卡在某个数字不再动"的决定性原因）

外加脚本层面的一个附带问题：`run_stress_test.sh` 用管道时判断错了退出码，导致失败的测试被误报成通过。

三个核心问题修复后，官方 `raft.go` 在相同的高压 + 丢包网络条件下稳定通过（4 次独立运行全部在 5 秒左右完成，另加一次崩溃恢复测试 12 秒通过），此前定性为"6/raft.go 独有的严重 bug"的结论已被推翻并撤回——因为官方版本此前在同样条件下也会卡死，问题从来不在被测的 `raft.go` 上。

### 6.2 这次排查的教训

最初看到"卡在某个数字不动"，第一反应是去怀疑被测代码（`6/raft.go`）有指针误用之类的问题，并没有先去完整读日志确认卡死那一刻究竟发生了什么。这个判断方向是错的——正确的做法应该是：先假设问题出在能直接观察到异常行为的地方（选举日志暴涨、Leader 判断和实际不一致），再顺着证据往下查，而不是急于对着一段"看起来可疑"的代码下结论。三个真正的根因都是在把完整日志的每一行都看过一遍之后才找到的。

---

## 7. 进一步改进：心跳/投票消息不应与日志复制消息混用同一条队列

### 7.1 问题：第 4.1 节的修复引入了一个新的简化，不够贴近真实系统

第 4.1 节把"每条消息一个 goroutine"改成了"一个发送队列 + 一个 sender goroutine"，解决了消息乱序问题。但这个改法有一个过度简化的地方：**它把心跳、投票请求、日志复制消息全部塞进了同一条队列**，由同一个 goroutine 顺序发送。

这跟真实 etcd 的做法不一致。查看 etcd 实际的传输层实现（`etcdserver/api/rafthttp/peer.go`）可以看到，每一对节点之间维护的不是一条通道，而是**按消息类型分开的三条独立通路**：

```go
// peer.go: pick() 决定一条消息该走哪条通路
func (p *peer) pick(m *raftpb.Message) (writec chan<- *raftpb.Message, picked string) {
    if isMsgSnap(m) {
        return p.pipeline.msgc, pipelineMsg      // 快照：走短连接 pipeline
    } else if writec, ok = p.msgAppV2Writer.writec(); ok && isMsgApp(m) {
        return writec, streamAppV2                // MsgApp：走专属的持久长连接
    } else if writec, ok = p.writer.writec(); ok {
        return writec, streamMsg                   // 心跳/投票等其它消息：走另一条持久长连接
    }
    return p.pipeline.msgc, pipelineMsg
}
```

也就是说，**日志复制消息（MsgApp）和心跳/投票消息，在真实系统里走的是两条完全独立、互不干扰的连接**。这样设计的原因很直接：日志复制在高负载下可能需要连续发送大批量的 entries，如果心跳和它挤在同一条连接/队列里，一旦前面堆积了大量待发送的日志数据，心跳就会被排在后面、被迫延后。心跳延迟的后果不只是"慢一点"——第 4.2 节已经说明，`CheckQuorum` 依赖及时收到心跳来判断"Leader 是否还活着"，心跳被不必要地延迟会增大误判 Leader 失联、进而触发不必要选举尝试的概率，这跟第 4.2 节修复的选举风暴问题是同一个风险方向。

### 7.2 修复：拆分成三条独立队列，对应真实系统的三条通路

**文件：** `raft/rafttest/node_with_wal.go`

按照真实 `peer.pick()` 的分类方式，把原来的一条 `sendQueue` 拆成三条，各自配一个专属的 sender goroutine：

```go
type nodeWithWAL struct {
    ...
    appSendQueue   chan *raftpb.Message // 只装 MsgApp，对应 streamAppV2
    otherSendQueue chan *raftpb.Message // 心跳、投票等，对应 streamMsg
    snapSendQueue  chan *raftpb.Message // 只装 MsgSnap，对应 pipeline
    sendStopc      chan struct{}
}

func (n *nodeWithWAL) runSender(q <-chan *raftpb.Message) {
    for {
        select {
        case m := <-q:
            n.iface.send(m)
        case <-n.sendStopc:
            return
        }
    }
}
```

启动时开三个 sender goroutine，各自绑定一条队列：
```go
go n.runSender(n.appSendQueue)
go n.runSender(n.otherSendQueue)
go n.runSender(n.snapSendQueue)
```

处理 `Ready()` 时按消息类型分流：
```go
for _, m := range rd.Messages {
    switch m.GetType() {
    case raftpb.MsgApp:
        n.appSendQueue <- m
    case raftpb.MsgSnap:
        n.snapSendQueue <- m
    default:
        n.otherSendQueue <- m
    }
}
```

**效果：**
- 每条队列内部仍然严格保序（对应真实系统里单条长连接的保序特性，第 4.1 节的修复思路保留）
- 三条队列之间互不阻塞：一批体积很大的 `MsgApp` 堆积在 `appSendQueue` 里时，`otherSendQueue` 里的心跳/投票消息不会被拖慢，这一点上跟真实 etcd 的行为对齐了
- 接收端不需要改动：真实系统里 Follower 收到消息后也是统一交给 `Step()` 处理，不区分消息来自哪条连接，所以 `realisticRaftNetwork` 的接收队列维持现状即可，只有发送端需要按类型分流

### 7.3 验证结果

拆分后重新跑两个压力测试用例：

| 测试 | 结果 | 用时 |
|---|---|---|
| TestRealisticStress3NodesLossy（15000 条提案） | PASS | 3.73s（4183 proposals/sec） |
| TestRealisticStress3NodesWithCrash | PASS | 7.09s |

均一次性通过，没有引入新的卡死或异常。

---

## 8. 常用命令

```bash
# 丢包压力测试
cd D:/ETCD/raft
go test -count=1 -timeout 20m -run TestRealisticStress3NodesLossy ./rafttest -v

# 崩溃恢复测试
go test -count=1 -timeout 20m -run TestRealisticStress3NodesWithCrash ./rafttest -v

# 两个一起跑（run_stress_test.sh 内部用的写法）
go test -count=1 -timeout 30m -run TestRealisticStress ./rafttest -v
```

`-count=1` 用于强制跳过 Go 的测试结果缓存，确保每次都是真实执行；`STRESS_PROPOSALS` 环境变量可覆盖默认的提案数量（默认 15000）。

---

**文档版本：** v3.0
**创建时间：** 2026-07-03
**更新时间：** 2026-07-18
**作者：** Kiro AI

