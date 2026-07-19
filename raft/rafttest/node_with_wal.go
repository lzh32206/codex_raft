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
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"go.uber.org/zap"

	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

// nodeWithWAL 是带真实磁盘 WAL 的 raft 节点，用于更贴近真实系统的压力测试
type nodeWithWAL struct {
	raft.Node
	id     uint64
	iface  iface
	stopc  chan struct{}
	pausec chan bool

	// 发送队列：对应真实 etcd rafthttp.peer 里维护的两条独立长连接
	// (streamAppV2 只传 MsgApp，streamMsg 传心跳/投票/其它消息)。
	// 每条队列各自保序，对应单条 TCP 连接的保序特性；两条队列之间
	// 互不阻塞，所以一批体积较大的日志复制消息不会拖慢心跳/投票的
	// 送达，这一点上贴近真实系统里心跳不受日志复制影响的行为。
	// 快照 (MsgSnap) 走 appSendQueue 之外的另一条独立队列，对应真实
	// 系统中快照走短连接 pipeline、不占用两条常驻流的做法。
	appSendQueue   chan *raftpb.Message // 只装 MsgApp
	otherSendQueue chan *raftpb.Message // 心跳、投票等除 MsgApp/MsgSnap 外的消息
	snapSendQueue  chan *raftpb.Message // 只装 MsgSnap
	sendStopc      chan struct{}

	// WAL 相关
	waldir  string
	wal     *wal.WAL
	snapdir string

	// 内存索引（仍然用 MemoryStorage 做快速查询，WAL 只负责持久化）
	storage *raft.MemoryStorage

	mu    sync.Mutex
	state raftpb.HardState
}

func startNodeWithWAL(id uint64, peers []raft.Peer, iface iface, walRootDir string) *nodeWithWAL {
	waldir := filepath.Join(walRootDir, fmt.Sprintf("node-%d-wal", id))
	snapdir := filepath.Join(walRootDir, fmt.Sprintf("node-%d-snap", id))

	// 清理旧数据
	os.RemoveAll(waldir)
	os.RemoveAll(snapdir)
	os.MkdirAll(snapdir, 0750)

	st := raft.NewMemoryStorage()
	w, err := wal.Create(zap.NewNop(), waldir, nil)
	if err != nil {
		panic(fmt.Sprintf("failed to create WAL: %v", err))
	}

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
		// (Raft thesis 中的 "disruptive server" 场景)。
		PreVote:     true,
		CheckQuorum: true,
	}
	rn := raft.StartNode(c, peers)
	n := &nodeWithWAL{
		Node:    rn,
		id:      id,
		storage: st,
		iface:   iface,
		pausec:  make(chan bool),
		waldir:  waldir,
		snapdir: snapdir,
		wal:     w,
	}
	n.start()
	return n
}

// runSender 从指定队列中按入队顺序依次把消息交给网络层，用于还原真实
// 系统中单条长连接的保序特性。appSendQueue/otherSendQueue/snapSendQueue
// 分别对应 rafthttp.peer 里的 streamAppV2/streamMsg/pipeline 三条独立
// 通道，各自有专属的 sender goroutine，互不阻塞：日志复制消息多的时候
// 不会拖慢心跳和投票消息的发送，这一点上贴近真实 etcd 的行为。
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

func (n *nodeWithWAL) start() {
	n.stopc = make(chan struct{})
	n.appSendQueue = make(chan *raftpb.Message, 10000)
	n.otherSendQueue = make(chan *raftpb.Message, 10000)
	n.snapSendQueue = make(chan *raftpb.Message, 16)
	n.sendStopc = make(chan struct{})
	ticker := time.NewTicker(5 * time.Millisecond).C

	go n.runSender(n.appSendQueue)
	go n.runSender(n.otherSendQueue)
	go n.runSender(n.snapSendQueue)

	go func() {
		for {
			select {
			case <-ticker:
				n.Tick()
			case rd := <-n.Ready():
				// 保存到 WAL（真实磁盘）
				if rd.HardState != nil && !raft.IsEmptyHardState(rd.HardState) {
					n.mu.Lock()
					n.state = *rd.HardState
					n.mu.Unlock()
				}

				// 先写 WAL，再更新内存
				if err := n.wal.Save(rd.HardState, rd.Entries); err != nil {
					log.Printf("raft.%d: WAL save failed: %v", n.id, err)
				}

				// 更新内存索引
				if rd.HardState != nil {
					n.storage.SetHardState(rd.HardState)
				}
				n.storage.Append(rd.Entries)

				// 模拟磁盘同步延迟
				time.Sleep(time.Millisecond)

				// 按消息类型分流到三条独立队列，对应真实 etcd 的路由方式
				// (rafthttp.peer.pick)：MsgApp 走 streamAppV2，MsgSnap 走
				// pipeline，其余消息（心跳、投票等）走 streamMsg。同一条
				// 队列内部严格保序，队列之间互不阻塞。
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
				n.Advance()
			case m := <-n.iface.recv():
				// 同步处理，避免用 goroutine 并发调用 Step() 导致
				// 处理顺序和网络投递顺序不一致（引入不该有的乱序）
				n.Step(context.TODO(), m)
			case <-n.stopc:
				close(n.sendStopc)
				n.Stop()
				n.wal.Close()
				log.Printf("raft.%d: stop", n.id)
				n.Node = nil
				close(n.stopc)
				return
			case p := <-n.pausec:
				recvms := make([]*raftpb.Message, 0)
				for p {
					select {
					case m := <-n.iface.recv():
						recvms = append(recvms, m)
					case p = <-n.pausec:
					}
				}
				for _, m := range recvms {
					n.Step(context.TODO(), m)
				}
			}
		}
	}()
}

func (n *nodeWithWAL) stop() {
	n.iface.disconnect()
	n.stopc <- struct{}{}
	<-n.stopc
}

func (n *nodeWithWAL) restart() {
	<-n.stopc

	// 从 WAL 恢复
	snapshot := &walpb.Snapshot{}
	w, err := wal.Open(zap.NewNop(), n.waldir, snapshot)
	if err != nil {
		panic(fmt.Sprintf("failed to open WAL: %v", err))
	}
	_, state, ents, err := w.ReadAll()
	if err != nil {
		panic(fmt.Sprintf("failed to read WAL: %v", err))
	}

	// 重建内存索引
	st := raft.NewMemoryStorage()
	if state != nil {
		st.SetHardState(state)
	}
	st.Append(ents)

	n.storage = st
	n.wal = w

	c := &raft.Config{
		ID:                        n.id,
		ElectionTick:              10,
		HeartbeatTick:             1,
		Storage:                   st,
		MaxSizePerMsg:             1024 * 1024,
		MaxInflightMsgs:           256,
		MaxUncommittedEntriesSize: 1 << 30,
		PreVote:                   true,
		CheckQuorum:               true,
	}
	n.Node = raft.RestartNode(c)
	n.start()
	n.iface.connect()
}

func (n *nodeWithWAL) pause() {
	n.pausec <- true
}

func (n *nodeWithWAL) resume() {
	n.pausec <- false
}

// 清理 WAL 目录
func (n *nodeWithWAL) cleanup() {
	os.RemoveAll(n.waldir)
	os.RemoveAll(n.snapdir)
}
