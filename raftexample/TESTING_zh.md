# raftexample 测试指南

本文档说明如何在本仓库（`/mnt/d/ETCD`）中，按 `README_zh.md` 逐项完成全部手动测试。

---

## 0. 测试前准备

### 端口说明

| 节点 | Raft 通信端口（`--cluster`） | HTTP 键值 API 端口（`--port`） |
|------|------------------------------|--------------------------------|
| 1    | 12379                        | 12380                          |
| 2    | 22379                        | 22380                          |
| 3    | 32379                        | 32380                          |
| 4    | 42379                        | 42380                          |

- **Raft 端口**：节点之间共识通信，不对外提供 curl 读写。
- **HTTP 端口**：对外提供 `GET` / `PUT` / `POST` / `DELETE` API。

### 终端分工

| 终端 | 用途 |
|------|------|
| **终端 A** | 启动集群并**持续查看日志**（`goreman start` 或单节点 `./raftexample`）。该终端会被占用，**不要再在这里输入其他命令** |
| **终端 B** | 执行所有操作命令：`curl` 读写、`goreman run stop/start` 启停节点等 |

> **重要**：`goreman start` 在前台运行后会一直刷日志，终端 A 无法同时输入命令。停/启节点请在**终端 B**执行 `goreman run ...`。若要一次性结束全部进程，回到终端 A 按 `Ctrl+C`。

两个终端的工作目录都设为：

```bash
cd /mnt/d/ETCD/raftexample
```

### 一次性构建

在**终端 A**执行：

```bash
cd /mnt/d/ETCD/raftexample
go build -o raftexample 
```

成功后在当前目录生成可执行文件 `./raftexample`。

### 安装 goreman（本地集群测试需要）

容错测试和 Procfile 三节点集群需要 [goreman](https://github.com/mattn/goreman)。若尚未安装，在任意终端执行：

```bash
go install github.com/mattn/goreman@latest
```

确认可用：

```bash
goreman -v
```

### 测试间清理

每次测试结束后停止所有进程，避免端口占用影响下一轮：

```bash
# 方式 1（推荐）：回到终端 A，按 Ctrl+C 结束 goreman

# 方式 2：在终端 B 执行（需 goreman start 仍在运行）
cd /mnt/d/ETCD/raftexample
goreman run stop-all

# 方式 3：强制结束（备用）
pkill -f './raftexample' || true
```

---

## 1. 单节点测试

**目标**：验证单个 raft 节点可以正常写入和读取键值。

### 终端 A — 启动单节点

```bash
cd /mnt/d/ETCD/raftexample
./raftexample --id 1 --cluster http://127.0.0.1:12379 --port 12380
```

保持该终端运行，看到日志持续输出即表示节点已启动。

### 终端 B — 写入与读取

```bash
# 写入
curl -L http://127.0.0.1:12380/my-key -XPUT -d hello

# 读取（期望返回 hello）
curl -L http://127.0.0.1:12380/my-key
```

### 预期结果

- `PUT` 返回 HTTP 204（无响应体）。
- `GET` 返回 `hello`。

### 结束

在**终端 A**按 `Ctrl+C` 停止节点。

---

## 2. 本地三节点集群测试

**目标**：验证三节点集群中，向任意节点写入后，可从任意节点读到相同值。

### 终端 A — 用 goreman 启动集群

```bash
cd /mnt/d/ETCD/raftexample
goreman start
```

`Procfile` 会同时启动三个进程：

- `raftexample1` → HTTP `12380`
- `raftexample2` → HTTP `22380`
- `raftexample3` → HTTP `32380`

等待几秒，确认三个进程均无报错。

### 终端 B — 跨节点读写

```bash
# 向节点 1 写入
curl -L http://127.0.0.1:12380/cluster-key -XPUT -d value-from-node1

# 从节点 2 读取（期望 value-from-node1）
curl -L http://127.0.0.1:22380/cluster-key

# 向节点 3 写入
curl -L http://127.0.0.1:32380/cluster-key -XPUT -d value-from-node3

# 从节点 1 读取（期望 value-from-node3）
curl -L http://127.0.0.1:12380/cluster-key
```

### 预期结果

- 任意节点的 `PUT` 均成功（HTTP 204）。
- 从其他节点 `GET` 能读到**最新已提交**的值（Raft 复制后一致）。

> 说明：`PUT` 是乐观提交，写入后立刻 `GET` 偶尔可能读到旧值；若发生，等待 1～2 秒后重试 `GET`。

### 结束

回到**终端 A**按 `Ctrl+C` 停止全部进程；或在**终端 B**执行 `goreman run stop-all`。

---

## 3. 容错测试

**目标**：节点故障时集群仍可用；故障节点恢复后能同步到最新数据。

### 终端 A — 启动三节点集群

```bash
cd /mnt/d/ETCD/raftexample
goreman start
```

### 终端 B — 步骤 1：写入初始值

```bash
curl -L http://127.0.0.1:12380/my-key -XPUT -d foo
curl -L http://127.0.0.1:22380/my-key
```

期望读到 `foo`。

### 终端 B — 步骤 2：停止节点 2

> 终端 A 正被 `goreman start` 占用，此命令在**终端 B**输入。

```bash
cd /mnt/d/ETCD/raftexample
goreman run stop raftexample2
```

此时集群剩节点 1、3，仍满足多数派（2/3）。终端 A 的日志里应能看到 `raftexample2` 停止的输出。

### 终端 B — 步骤 3：故障期间继续读写

```bash
# 通过存活节点更新值
curl -L http://127.0.0.1:12380/my-key -XPUT -d bar

# 从另一存活节点读取（期望 bar）
curl -L http://127.0.0.1:32380/my-key
```

### 终端 B — 步骤 4：恢复节点 2

```bash
cd /mnt/d/ETCD/raftexample
goreman run start raftexample2
```

等待几秒，让节点 2 完成日志追赶。终端 A 应重新出现 `raftexample2` 的日志。

### 终端 B — 步骤 5：验证恢复节点数据一致

```bash
curl -L http://127.0.0.1:22380/my-key
```

### 预期结果

| 步骤 | 期望 |
|------|------|
| 停掉节点 2 后 PUT | 成功，值为 `bar` |
| 从节点 3 读取 | `bar` |
| 重启节点 2 后从节点 2 读取 | `bar`（已追上集群） |

### 结束

回到**终端 A**按 `Ctrl+C`；或在**终端 B**执行 `goreman run stop-all`。

---

## 4. 动态集群重新配置测试

**目标**：运行中通过 REST API 增删节点，验证配置变更后集群仍可正常服务。

> 本测试**不用 goreman**，需在三个独立终端分别手动启动节点，便于观察增删节点行为。

### 4.1 启动初始三节点集群

#### 终端 A — 节点 1

```bash
cd /mnt/d/ETCD/raftexample
./raftexample --id 1 --cluster http://127.0.0.1:12379,http://127.0.0.1:22379,http://127.0.0.1:32379 --port 12380
```

#### 终端 B — 节点 2

```bash
cd /mnt/d/ETCD/raftexample
./raftexample --id 2 --cluster http://127.0.0.1:12379,http://127.0.0.1:22379,http://127.0.0.1:32379 --port 22380
```

#### 终端 C — 节点 3

```bash
cd /mnt/d/ETCD/raftexample
./raftexample --id 3 --cluster http://127.0.0.1:12379,http://127.0.0.1:22379,http://127.0.0.1:32379 --port 32380
```

等待集群选主完成（约 3～5 秒）。

#### 终端 D — 验证集群可用

```bash
curl -L http://127.0.0.1:12380/reconfig-key -XPUT -d before-add
curl -L http://127.0.0.1:22380/reconfig-key
```

期望读到 `before-add`。

---

### 4.2 添加节点 4

#### 终端 D — 向 leader 提交加节点请求

```bash
curl -L http://127.0.0.1:12380/4 -XPOST -d http://127.0.0.1:42379
```

说明：

- URL 路径 `/4` 表示新节点 ID 为 `4`。
- 请求体 `http://127.0.0.1:42379` 是节点 4 的 Raft 通信地址。

#### 终端 E — 启动节点 4（必须带 `--join`）

```bash
cd /mnt/d/ETCD/raftexample
./raftexample --id 4 \
  --cluster http://127.0.0.1:12379,http://127.0.0.1:22379,http://127.0.0.1:32379,http://127.0.0.1:42379 \
  --port 42380 \
  --join
```

等待几秒后，在**终端 D**验证：

```bash
# 通过新节点写入
curl -L http://127.0.0.1:42380/reconfig-key -XPUT -d after-add-node4

# 从旧节点读取（期望 after-add-node4）
curl -L http://127.0.0.1:12380/reconfig-key
```

### 预期结果（添加节点）

- `POST /4` 返回 HTTP 204。
- 节点 4 启动后无 panic，可正常 `PUT` / `GET`。
- 四节点间数据一致。

---

### 4.3 删除节点 3

#### 终端 D — 提交删节点请求

```bash
curl -L http://127.0.0.1:12380/3 -XDELETE
```

#### 观察

- **终端 C**（节点 3）应在配置变更提交后**自动退出**。
- 其余节点（1、2、4）继续运行。

#### 终端 D — 验证删除后集群仍可用

```bash
curl -L http://127.0.0.1:12380/reconfig-key -XPUT -d after-remove-node3
curl -L http://127.0.0.1:22380/reconfig-key
curl -L http://127.0.0.1:42380/reconfig-key
```

### 预期结果（删除节点）

| 检查项 | 期望 |
|--------|------|
| `DELETE /3` | HTTP 204 |
| 节点 3 进程 | 自动停止 |
| 节点 1、2、4 | 可读写，值为 `after-remove-node3` |

### 结束

在**终端 A、B、E** 分别 `Ctrl+C` 停止剩余节点。

---

## 5. 完整测试检查清单

按顺序执行并勾选：

- [ ] **构建**：`go build -o raftexample .` 成功
- [ ] **单节点**：写入 `hello`，读取一致
- [ ] **三节点集群**：任意节点写入，其他节点可读
- [ ] **容错**：停节点 2 → 更新为 `bar` → 重启节点 2 → 读到 `bar`
- [ ] **动态加节点**：`POST /4` → 节点 4 `--join` 启动 → 四节点读写正常
- [ ] **动态删节点**：`DELETE /3` → 节点 3 退出 → 剩余节点读写正常

---

## 6. 常见问题

### 端口已被占用

```bash
# 查看占用
ss -tlnp | grep -E '12379|12380|22379|22380|32379|32380|42379|42380'

# 清理残留进程
pkill -f './raftexample' || true
```

### `curl` 返回空或旧值

`PUT` 为乐观提交，未等待 Raft 确认。等待 1～2 秒后重试 `GET`。

### `goreman run` 报错 `connect: connection refused`

说明 `goreman start` 未在运行，或终端 B 的工作目录不对。确认：

1. 终端 A 中 `goreman start` 仍在运行（未被 `Ctrl+C` 结束）。
2. 终端 B 已 `cd /mnt/d/ETCD/raftexample` 再执行 `goreman run ...`。

### `goreman start` 找不到 `./raftexample`

确认在 `raftexample` 目录下已执行 `go build -o raftexample .`，且 `Procfile` 中的路径为 `./raftexample`。

### 动态加节点后节点 4 无法加入

检查：

1. 是否先执行了 `POST /4`（在启动节点 4 之前）。
2. 节点 4 是否带了 `--join` 标志。
3. `--cluster` 参数是否包含全部四个 Raft 地址。

### 测试修改版 raft 库

本仓库通过 `go.work` 将 `go.etcd.io/raft/v3` 替换为 `../raft`。若你修改了 `raft/raft.go`，重新测试前在 `raftexample` 目录执行：

```bash
go build -o raftexample .
```

然后按本文档重新跑一遍测试即可验证你的 raft 实现。

---

## 7. 命令速查

```bash
# 构建
cd /mnt/d/ETCD/raftexample && go build -o raftexample .

# 单节点
./raftexample --id 1 --cluster http://127.0.0.1:12379 --port 12380

# 三节点（goreman）
# 终端 A：
goreman start
# 终端 B（goreman 运行期间）：
goreman run stop raftexample2    # 停单个
goreman run start raftexample2   # 启单个
goreman run stop-all             # 停全部
# 或回到终端 A 按 Ctrl+C 结束全部

# 键值 API
curl -L http://127.0.0.1:12380/<key> -XPUT -d <value>   # 写
curl -L http://127.0.0.1:12380/<key>                    # 读

# 集群配置变更
curl -L http://127.0.0.1:12380/<nodeID> -XPOST -d <raft-url>  # 加节点
curl -L http://127.0.0.1:12380/<nodeID> -XDELETE             # 删节点
```
