# raftexample

raftexample 是 etcd 的 [raft 库](https://github.com/etcd-io/raft) 的示例用法。它为基于 [Raft][raft] 共识算法的键值存储集群提供了一套简单的 REST API。

[raft]: http://raftconsensus.github.io/

## 快速开始

### 构建 raftexample

将 `etcd` 克隆到 `<目录>/src/go.etcd.io/etcd`

```sh
export GOPATH=<目录>
cd <目录>/src/go.etcd.io/etcd/contrib/raftexample
go build -o raftexample
```

### 运行单节点 raftexample

首先启动一个单成员的 raftexample 集群：

```sh
raftexample --id 1 --cluster http://127.0.0.1:12379 --port 12380
```

每个 raftexample 进程维护一个 raft 实例和一个键值服务器。
进程的逗号分隔的对等节点列表（`--cluster`）、其在对等节点列表中的 raft ID 索引（`--id`）以及 HTTP 键值服务器端口（`--port`）均通过命令行参数传入。

接下来，向键（"my-key"）写入一个值（"hello"）：

```
curl -L http://127.0.0.1:12380/my-key -XPUT -d hello
```

最后，读取已存储的键：

```
curl -L http://127.0.0.1:12380/my-key
```

### 运行本地集群

首先安装 [goreman](https://github.com/mattn/goreman)，它用于管理基于 Procfile 的应用程序。

[Procfile 脚本](./Procfile) 将建立一个本地示例集群。使用以下命令启动：

```sh
goreman start
```

这将启动三个 raftexample 实例。

之后，可以向集群中的任意成员写入键值对，也可以从任意成员读取。

### 容错

要测试集群恢复能力，首先启动集群并写入值 "foo"：

```sh
goreman start
curl -L http://127.0.0.1:12380/my-key -XPUT -d foo
```

接下来，停止一个节点，并将值更新为 "bar" 以检验集群的可用性：

```sh
goreman run stop raftexample2
curl -L http://127.0.0.1:12380/my-key -XPUT -d bar
curl -L http://127.0.0.1:32380/my-key
```

最后，重新启动该节点，验证它是否能以更新后的值 "bar" 恢复：

```sh
goreman run start raftexample2
curl -L http://127.0.0.1:22380/my-key
```

### 动态集群重新配置

可以通过向 REST API 发送请求，在运行中的集群中添加或删除节点。

例如，假设我们有一个通过以下命令启动的 3 节点集群：

```sh
raftexample --id 1 --cluster http://127.0.0.1:12379,http://127.0.0.1:22379,http://127.0.0.1:32379 --port 12380
raftexample --id 2 --cluster http://127.0.0.1:12379,http://127.0.0.1:22379,http://127.0.0.1:32379 --port 22380
raftexample --id 3 --cluster http://127.0.0.1:12379,http://127.0.0.1:22379,http://127.0.0.1:32379 --port 32380
```

可以通过发送 POST 请求添加 ID 为 4 的第四个节点：

```sh
curl -L http://127.0.0.1:12380/4 -XPOST -d http://127.0.0.1:42379
```

然后使用 `--join` 选项像其他节点一样启动新节点：

```sh
raftexample --id 4 --cluster http://127.0.0.1:12379,http://127.0.0.1:22379,http://127.0.0.1:32379,http://127.0.0.1:42379 --port 42380 --join
```

新节点将加入集群，并能够处理键值请求。

可以使用 DELETE 请求删除一个节点：

```sh
curl -L http://127.0.0.1:12380/3 -XDELETE
```

一旦集群处理了该请求，节点 3 将自动关闭。

## 设计

raftexample 由三个组件构成：基于 raft 的键值存储、REST API 服务器，以及基于 etcd raft 实现的 raft 共识服务器。

基于 raft 的键值存储是一个保存所有已提交键值的键值映射表。
它在 raft 服务器与 REST 服务器之间充当通信桥梁。
键值更新通过该存储层提交给 raft 服务器。
一旦 raft 报告更新已提交，存储层便会更新其内部映射表。

REST 服务器通过访问基于 raft 的键值存储来暴露当前的 raft 共识状态。
GET 请求在存储中查找键并返回对应的值（如果存在）。
PUT 请求向存储提交一个更新提案。

raft 服务器与集群中的其他对等节点参与共识过程。
当 REST 服务器提交提案时，raft 服务器将该提案传播给其对等节点。
当 raft 达成共识后，服务器通过提交通道发布所有已提交的更新。
在 raftexample 中，该提交通道由键值存储负责消费。
