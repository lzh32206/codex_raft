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
	"math/rand"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"go.etcd.io/raft/v3/raftpb"
)

// realisticRaftNetwork 更贴近真实系统的网络模拟：
// - 使用大容量 channel（10000）而非固定 1024，模拟真实 TCP 接收缓冲的动态扩容能力
// - 只在设置的丢包率下丢包，或队列真的满时才丢（10000 容量下很少发生）
// - 相比原来 1024 的固定队列，在高并发下不容易因队列满而丢包
// - 相比无缓冲 channel + 异步发送，避免了大量 goroutine 带来的复杂性和不确定性
type realisticRaftNetwork struct {
	rand         *rand.Rand
	mu           sync.Mutex
	disconnected map[uint64]bool
	dropmap      map[conn]float64
	delaymap     map[conn]delay
	recvQueues   map[uint64]chan *raftpb.Message
	stopC        map[uint64]chan struct{} // 用于停止接收 goroutine
}

func newRealisticRaftNetwork(nodes ...uint64) *realisticRaftNetwork {
	pn := &realisticRaftNetwork{
		rand:         rand.New(rand.NewSource(1)),
		recvQueues:   make(map[uint64]chan *raftpb.Message),
		stopC:        make(map[uint64]chan struct{}),
		dropmap:      make(map[conn]float64),
		delaymap:     make(map[conn]delay),
		disconnected: make(map[uint64]bool),
	}

	for _, n := range nodes {
		// 使用大容量 channel（10000），模拟真实 TCP 接收缓冲的动态扩容能力
		// 相比原来的 1024，这个容量在高并发下不容易满
		// 相比无缓冲 channel，避免了大量异步 goroutine 的复杂性
		pn.recvQueues[n] = make(chan *raftpb.Message, 10000)
		pn.stopC[n] = make(chan struct{})
	}
	return pn
}

func (rn *realisticRaftNetwork) nodeNetwork(id uint64) iface {
	return &realisticNodeNetwork{id: id, net: rn}
}

func (rn *realisticRaftNetwork) send(m *raftpb.Message) {
	rn.mu.Lock()
	to := rn.recvQueues[m.GetTo()]
	if rn.disconnected[m.GetTo()] {
		to = nil
	}
	drop := rn.dropmap[conn{m.GetFrom(), m.GetTo()}]
	dl := rn.delaymap[conn{m.GetFrom(), m.GetTo()}]
	rn.mu.Unlock()

	if to == nil {
		return
	}
	if drop != 0 && rn.rand.Float64() < drop {
		return
	}

	// 延迟（如果设置）
	if dl.d != 0 && rn.rand.Float64() < dl.rate {
		rd := rn.rand.Int63n(int64(dl.d))
		time.Sleep(time.Duration(rd))
	}

	// use marshal/unmarshal to copy message to avoid data race.
	b, err := proto.Marshal(m)
	if err != nil {
		panic(err)
	}

	cm := &raftpb.Message{}
	err = proto.Unmarshal(b, cm)
	if err != nil {
		panic(err)
	}

	// 发送到大容量 channel
	// 用 select + default 避免阻塞，队列满时丢弃（模拟真实网络拥塞丢包）
	select {
	case to <- cm:
		// 成功发送
	default:
		// 队列满，丢弃（这种情况在 10000 容量下很少发生）
	}
}

func (rn *realisticRaftNetwork) recvFrom(from uint64) chan *raftpb.Message {
	rn.mu.Lock()
	fromc := rn.recvQueues[from]
	if rn.disconnected[from] {
		fromc = nil
	}
	rn.mu.Unlock()

	return fromc
}

func (rn *realisticRaftNetwork) drop(from, to uint64, rate float64) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	rn.dropmap[conn{from, to}] = rate
}

func (rn *realisticRaftNetwork) delay(from, to uint64, d time.Duration, rate float64) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	rn.delaymap[conn{from, to}] = delay{d, rate}
}

func (rn *realisticRaftNetwork) disconnect(id uint64) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	rn.disconnected[id] = true
}

func (rn *realisticRaftNetwork) connect(id uint64) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	rn.disconnected[id] = false
}

func (rn *realisticRaftNetwork) stop() {
	for _, stopC := range rn.stopC {
		close(stopC)
	}
}

type realisticNodeNetwork struct {
	id  uint64
	net *realisticRaftNetwork
}

func (nt *realisticNodeNetwork) connect() {
	nt.net.connect(nt.id)
}

func (nt *realisticNodeNetwork) disconnect() {
	nt.net.disconnect(nt.id)
}

func (nt *realisticNodeNetwork) send(m *raftpb.Message) {
	nt.net.send(m)
}

func (nt *realisticNodeNetwork) recv() chan *raftpb.Message {
	return nt.net.recvFrom(nt.id)
}
