package raft

import (
	crand "crypto/rand"
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"sync"

	"google.golang.org/protobuf/proto"

	"go.etcd.io/raft/v3/confchange"
	"go.etcd.io/raft/v3/quorum"
	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
)

const (
	None uint64 = 0

	LocalAppendThread uint64 = math.MaxUint64
	LocalApplyThread  uint64 = math.MaxUint64 - 1
)

const noLimit = 1<<64 - 1

var ErrProposalDropped = errors.New("proposal dropped")

type lockedRand struct {
	sync.Mutex
}

func (r *lockedRand) Intn(n int) int {
	if n <= 0 {
		return 0
	}
	r.Lock()
	defer r.Unlock()

	max := big.NewInt(int64(n))
	v, err := crand.Int(crand.Reader, max)
	if err != nil {
		return 0
	}
	return int(v.Int64())
}

var globalRand = &lockedRand{}

func p64(v uint64) *uint64 {
	return &v
}

func pBool(v bool) *bool {
	return &v
}

type CampaignType string

const (
	campaignPreElection CampaignType = "CampaignPreElection"
	campaignElection    CampaignType = "CampaignElection"
	campaignTransfer    CampaignType = "CampaignTransfer"
)

type StateType uint64

const (
	StateFollower StateType = iota
	StateCandidate
	StateLeader
	StatePreCandidate
	numStates
)

func (s StateType) String() string {
	switch s {
	case StateFollower:
		return "Follower"
	case StateCandidate:
		return "Candidate"
	case StateLeader:
		return "Leader"
	case StatePreCandidate:
		return "PreCandidate"
	default:
		return fmt.Sprintf("StateType(%d)", s)
	}
}

type ReadOnlyOption int

const (
	ReadOnlySafe ReadOnlyOption = iota
	ReadOnlyLeaseBased
)

type Config struct {
	ID                          uint64
	ElectionTick                int
	HeartbeatTick               int
	Storage                     Storage
	Applied                     uint64
	AsyncStorageWrites          bool
	MaxSizePerMsg               uint64
	MaxCommittedSizePerReady    uint64
	MaxUncommittedEntriesSize   uint64
	MaxInflightMsgs             int
	MaxInflightBytes            uint64
	CheckQuorum                 bool
	PreVote                     bool
	ReadOnlyOption              ReadOnlyOption
	Logger                      Logger
	DisableProposalForwarding   bool
	DisableConfChangeValidation bool
	StepDownOnRemoval           bool
	TraceLogger                 TraceLogger
}

func (c *Config) validate() {
	if c == nil {
		panic("nil config")
	}
	if c.ID == None || c.ID == LocalAppendThread || c.ID == LocalApplyThread {
		panic("invalid node id")
	}
	if c.HeartbeatTick <= 0 {
		panic("heartbeat tick must be > 0")
	}
	if c.ElectionTick <= c.HeartbeatTick {
		panic("election tick must be greater than heartbeat tick")
	}
	if c.Storage == nil {
		panic("storage cannot be nil")
	}
	if c.MaxInflightMsgs <= 0 {
		panic("max inflight msgs must be > 0")
	}
	if c.MaxInflightBytes == 0 {
		c.MaxInflightBytes = noLimit
	}
	if c.MaxSizePerMsg == 0 {
		c.MaxSizePerMsg = noLimit
	}
	if c.MaxCommittedSizePerReady == 0 {
		c.MaxCommittedSizePerReady = c.MaxSizePerMsg
	}
	if c.MaxUncommittedEntriesSize == 0 {
		c.MaxUncommittedEntriesSize = noLimit
	}
	if c.ReadOnlyOption == ReadOnlyLeaseBased && !c.CheckQuorum {
		panic("lease-based read requires CheckQuorum")
	}
	if c.Logger == nil {
		c.Logger = getLogger()
	}
}

type stepFunc func(r *raft, m *pb.Message) error

type raft struct {
	id   uint64
	Term uint64
	Vote uint64

	readStates []ReadState
	raftLog    *raftLog
	maxMsgSize entryEncodingSize

	maxUncommittedSize entryPayloadSize
	trk                tracker.ProgressTracker

	state            StateType
	isLearner        bool
	msgs             []*pb.Message
	lead             uint64
	msgsAfterAppend  []*pb.Message
	leadTransferee   uint64
	pendingConfIndex uint64

	disableConfChangeValidation bool
	uncommittedSize             entryPayloadSize
	readOnly                    *readOnly
	readOnlyOpt                 ReadOnlyOption
	pendingReadIndexMessages    []*pb.Message

	electionElapsed           int
	heartbeatElapsed          int
	randomizedElectionTimeout int
	checkQuorum               bool
	preVote                   bool
	heartbeatTimeout          int
	electionTimeout           int

	disableProposalForwarding bool
	stepDownOnRemoval         bool
	tick                      func()
	step                      stepFunc

	logger      Logger
	traceLogger TraceLogger
}

func newRaft(c *Config) *raft {
	c.validate()

	r := &raft{
		id:                          c.ID,
		maxMsgSize:                  entryEncodingSize(c.MaxSizePerMsg),
		maxUncommittedSize:          entryPayloadSize(c.MaxUncommittedEntriesSize),
		lead:                        None,
		leadTransferee:              None,
		checkQuorum:                 c.CheckQuorum,
		preVote:                     c.PreVote,
		heartbeatTimeout:            c.HeartbeatTick,
		electionTimeout:             c.ElectionTick,
		disableProposalForwarding:   c.DisableProposalForwarding,
		disableConfChangeValidation: c.DisableConfChangeValidation,
		stepDownOnRemoval:           c.StepDownOnRemoval,
		logger:                      c.Logger,
		readOnlyOpt:                 c.ReadOnlyOption,
		readOnly:                    newReadOnly(c.ReadOnlyOption),
		traceLogger:                 c.TraceLogger,
	}
	r.raftLog = newLogWithSize(c.Storage, c.Logger, entryEncodingSize(c.MaxCommittedSizePerReady))
	r.trk = tracker.MakeProgressTracker(c.MaxInflightMsgs, c.MaxInflightBytes)

	hs, cs, err := c.Storage.InitialState()
	if err != nil {
		panic(err)
	}
	if hs == nil {
		hs = &pb.HardState{}
	}
	if cs == nil {
		cs = &pb.ConfState{}
	}
	r.loadState(hs)
	r.raftLog.commitTo(hs.GetCommit())

	if c.Applied != 0 {
		r.raftLog.acceptApplying(c.Applied, 0, true)
		r.raftLog.appliedTo(c.Applied, 0)
	}

	cfg, prg, err := confchange.Restore(confchange.Changer{Tracker: r.trk, LastIndex: r.raftLog.lastIndex()}, pb.EnsureConfState(cs))
	if err != nil {
		panic(err)
	}
	r.switchToConfig(cfg, prg)
	assertConfStatesEquivalent(r.logger, r.trk.ConfState(), pb.EnsureConfState(cs))

	r.reset(r.Term)
	r.resetRandomizedElectionTimeout()
	r.becomeFollower(r.Term, None)
	traceInitState(r)
	return r
}

func (r *raft) hasLeader() bool {
	return r.lead != None
}

func (r *raft) softState() SoftState {
	return SoftState{
		Lead:      r.lead,
		RaftState: r.state,
	}
}

func (r *raft) hardState() *pb.HardState {
	return &pb.HardState{
		Term:   p64(r.Term),
		Vote:   p64(r.Vote),
		Commit: p64(r.raftLog.committed),
	}
}

func (r *raft) reset(term uint64) {
	if r.state == StateLeader {
		r.abortLeaderTransfer()
	}
	r.state = StateFollower
	r.lead = None
	r.Term = term
	r.Vote = None
	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.pendingReadIndexMessages = nil
	r.pendingConfIndex = 0
	r.uncommittedSize = 0
	r.resetRandomizedElectionTimeout()
	r.readOnly = newReadOnly(r.readOnlyOpt)
	r.trk.ResetVotes()

	r.trk.Visit(func(id uint64, pr *tracker.Progress) {
		if pr == nil {
			return
		}
		pr.RecentActive = false
		pr.SentCommit(0)
	})
}

func (r *raft) pastElectionTimeout() bool {
	return r.electionElapsed >= r.randomizedElectionTimeout
}

func (r *raft) resetRandomizedElectionTimeout() {
	if r.electionTimeout <= 1 {
		r.randomizedElectionTimeout = r.electionTimeout
		return
	}
	r.randomizedElectionTimeout = r.electionTimeout + globalRand.Intn(r.electionTimeout)
}

func (r *raft) hasUnappliedConfChanges() bool {
	lo := r.raftLog.applied
	hi := r.raftLog.committed
	if lo >= hi {
		return false
	}
	found := errors.New("found")
	if err := r.raftLog.scan(lo+1, hi+1, r.raftLog.maxApplyingEntsSize, func(ents []*pb.Entry) error {
		for _, e := range ents {
			if e == nil {
				continue
			}
			if e.GetType() == pb.EntryConfChange || e.GetType() == pb.EntryConfChangeV2 {
				return found
			}
		}
		return nil
	}); err != nil && !errors.Is(err, found) {
		return false
	}
	return true
}

func (r *raft) send(m *pb.Message) {
	if m == nil || m.GetTo() == 0 {
		return
	}
	if m.GetFrom() == 0 {
		m.From = p64(r.id)
	}
	if !IsLocalMsg(m.GetType()) && m.GetTerm() == 0 {
		m.Term = p64(r.Term)
	}
	if IsLocalMsg(m.GetType()) {
		r.msgsAfterAppend = append(r.msgsAfterAppend, m)
		return
	}
	switch m.GetType() {
	case pb.MsgAppResp, pb.MsgVoteResp, pb.MsgPreVoteResp:
		r.msgsAfterAppend = append(r.msgsAfterAppend, m)
	default:
		r.msgs = append(r.msgs, m)
	}
}

func (r *raft) maybeSendSnapshot(to uint64, pr *tracker.Progress) bool {
	if pr == nil {
		return false
	}
	snap, err := r.raftLog.snapshot()
	if err != nil {
		if errors.Is(err, ErrSnapshotTemporarilyUnavailable) {
			return false
		}
		r.logger.Warningf("failed to get snapshot: %v", err)
		return false
	}
	pr.BecomeSnapshot(snap.GetMetadata().GetIndex())

	m := &pb.Message{
		Type:     pb.MsgSnap.Enum(),
		To:       p64(to),
		From:     p64(r.id),
		Term:     p64(r.Term),
		Index:    p64(snap.GetMetadata().GetIndex()),
		LogTerm:  p64(snap.GetMetadata().GetTerm()),
		Commit:   p64(r.raftLog.committed),
		Snapshot: proto.Clone(snap).(*pb.Snapshot),
	}
	r.send(m)
	return true
}

func (r *raft) maybeSendAppend(to uint64, sendIfEmpty bool) bool {
	pr, ok := r.trk.Progress[to]
	if !ok || pr == nil {
		return false
	}
	if pr.IsPaused() && !sendIfEmpty {
		return false
	}
	next := pr.Next
	if next == 0 {
		next = r.raftLog.lastIndex() + 1
	}
	if next <= r.raftLog.firstIndex()-1 {
		return r.maybeSendSnapshot(to, pr)
	}
	if next > r.raftLog.lastIndex()+1 {
		return false
	}

	ents, err := r.raftLog.slice(next, r.raftLog.lastIndex()+1, uint64(r.maxMsgSize))
	if err != nil {
		return false
	}
	if len(ents) == 0 {
		if !sendIfEmpty {
			return false
		}
		r.sendHeartbeat(to, nil)
		return true
	}

	prevIndex := next - 1
	prevTerm, err := r.raftLog.term(prevIndex)
	if err != nil && prevIndex > 0 {
		r.logger.Warningf("failed to read term at %d: %v", prevIndex, err)
		prevTerm = 0
	}
	msg := &pb.Message{
		Type:    pb.MsgApp.Enum(),
		To:      p64(to),
		From:    p64(r.id),
		Term:    p64(r.Term),
		Index:   p64(prevIndex),
		LogTerm: p64(prevTerm),
		Commit:  p64(r.raftLog.committed),
	}
	msg.Entries = make([]*pb.Entry, len(ents))
	for i, e := range ents {
		msg.Entries[i] = proto.Clone(e).(*pb.Entry)
	}

	if len(msg.Entries) > 0 {
		pr.SentEntries(len(msg.Entries), uint64(payloadsSize(msg.Entries)))
	}
	r.send(msg)
	return true
}

func (r *raft) sendAppend(to uint64) {
	r.maybeSendAppend(to, false)
}

func (r *raft) sendHeartbeat(to uint64, ctx []byte) {
	pr, ok := r.trk.Progress[to]
	if !ok || pr == nil {
		return
	}
	commit := r.raftLog.committed
	if pr.Match < commit {
		commit = pr.Match
	}
	msg := &pb.Message{
		Type:    pb.MsgHeartbeat.Enum(),
		To:      p64(to),
		From:    p64(r.id),
		Term:    p64(r.Term),
		Commit:  p64(commit),
		Context: append([]byte(nil), ctx...),
	}
	r.send(msg)
}

func (r *raft) bcastAppend() {
	r.trk.Visit(func(id uint64, pr *tracker.Progress) {
		if id == r.id || pr == nil {
			return
		}
		r.sendAppend(id)
	})
}

func (r *raft) bcastHeartbeatWithCtx(ctx []byte) {
	r.trk.Visit(func(id uint64, pr *tracker.Progress) {
		if id == r.id || pr == nil {
			return
		}
		r.sendHeartbeat(id, ctx)
	})
}

func (r *raft) bcastHeartbeat() {
	r.bcastHeartbeatWithCtx(r.readOnly.heartbeatCtx())
}

func (r *raft) appliedTo(index uint64, size entryEncodingSize) {
	if index == 0 {
		return
	}
	r.raftLog.acceptApplying(index, size, true)
	r.raftLog.appliedTo(index, size)
	if r.pendingConfIndex != 0 && index >= r.pendingConfIndex {
		r.pendingConfIndex = 0
	}
}

func (r *raft) appliedSnap(s *pb.Snapshot) {
	if s == nil || s.Metadata == nil {
		return
	}
	r.raftLog.stableSnapTo(s.GetMetadata().GetIndex())
	r.raftLog.appliedTo(s.GetMetadata().GetIndex(), 0)
}

func (r *raft) maybeCommit() bool {
	cmt := r.trk.Committed()
	if cmt == 0 {
		return false
	}
	ok := r.raftLog.maybeCommit(entryID{term: r.Term, index: cmt})
	if ok {
		r.bcastAppend()
		r.releasePendingReadIndexMessages()
	}
	return ok
}

func (r *raft) increaseUncommittedSize(ents []*pb.Entry) bool {
	if r.maxUncommittedSize == 0 || r.maxUncommittedSize == entryPayloadSize(noLimit) {
		return true
	}
	inc := entryPayloadSize(0)
	for _, e := range ents {
		inc += entryPayloadSize(payloadSize(e))
	}
	if inc+r.uncommittedSize > r.maxUncommittedSize {
		return false
	}
	r.uncommittedSize += inc
	return true
}

func (r *raft) reduceUncommittedSize(s entryPayloadSize) {
	if r.uncommittedSize <= s {
		r.uncommittedSize = 0
		return
	}
	r.uncommittedSize -= s
}

func (r *raft) appendEntry(ents ...*pb.Entry) bool {
	if len(ents) == 0 {
		return true
	}
	entries := make([]*pb.Entry, len(ents))
	base := r.raftLog.lastIndex()
	for i, e := range ents {
		if e == nil {
			return false
		}
		c := proto.Clone(e).(*pb.Entry)
		c.Term = p64(r.Term)
		c.Index = p64(base + uint64(i) + 1)
		if c.Type == nil {
			c.Type = pb.EntryNormal.Enum()
		}
		entries[i] = c
	}
	entries = limitSize(entries, r.maxMsgSize)
	if !r.increaseUncommittedSize(entries) {
		return false
	}
	r.raftLog.append(entries...)
	r.send(&pb.Message{
		Type:   pb.MsgAppResp.Enum(),
		To:     p64(r.id),
		From:   p64(r.id),
		Term:   p64(r.Term),
		Reject: pBool(false),
		Index:  p64(entries[len(entries)-1].GetIndex()),
	})
	return true
}

func (r *raft) tickElection() {
	r.electionElapsed++
	if !r.pastElectionTimeout() {
		return
	}
	r.electionElapsed = 0
	if r.preVote {
		r.hup(campaignPreElection)
	} else {
		r.hup(campaignElection)
	}
}

func (r *raft) tickHeartbeat() {
	r.heartbeatElapsed++
	if r.heartbeatElapsed >= r.heartbeatTimeout {
		r.heartbeatElapsed = 0
		r.bcastHeartbeat()
	}

	if r.checkQuorum && !r.trk.QuorumActive() {
		r.becomeFollower(r.Term, None)
	}

	if r.leadTransferee != None {
		r.electionElapsed++
		if r.electionElapsed >= r.electionTimeout {
			pr, ok := r.trk.Progress[r.leadTransferee]
			if ok && pr != nil {
				if pr.Match >= r.raftLog.lastIndex() {
					r.sendTimeoutNow(r.leadTransferee)
				} else {
					r.sendAppend(r.leadTransferee)
				}
			}
			r.electionElapsed = 0
		}
	}
}

func (r *raft) becomeFollower(term uint64, lead uint64) {
	r.reset(term)
	r.lead = lead
	r.state = StateFollower
	r.step = stepFollower
	r.tick = r.tickElection
	traceBecomeFollower(r, r.logger)
}

func (r *raft) becomeCandidate() {
	r.reset(r.Term + 1)
	r.state = StateCandidate
	r.lead = None
	r.step = stepCandidate
	r.tick = r.tickElection
	r.Vote = r.id
	r.trk.RecordVote(r.id, true)
	traceBecomeCandidate(r, r.logger)
}

func (r *raft) becomePreCandidate() {
	r.reset(r.Term)
	r.state = StatePreCandidate
	r.lead = None
	r.step = stepCandidate
	r.tick = r.tickElection
	r.Vote = None
	r.trk.RecordVote(r.id, true)
	traceBecomeCandidate(r, r.logger)
}

func (r *raft) becomeLeader() {
	r.reset(r.Term)
	r.state = StateLeader
	r.lead = r.id
	r.leadTransferee = None
	r.step = stepLeader
	r.tick = r.tickHeartbeat

	r.trk.Visit(func(id uint64, pr *tracker.Progress) {
		if pr == nil {
			return
		}
		if id == r.id {
			pr.Match = r.raftLog.lastIndex()
			pr.Next = pr.Match + 1
			pr.IsLearner = false
			pr.BecomeReplicate()
		} else {
			pr.IsLearner = false
			if _, ok := r.trk.Learners[id]; ok {
				pr.IsLearner = true
			}
			pr.BecomeProbe()
			if pr.Next < r.raftLog.lastIndex()+1 {
				pr.Next = r.raftLog.lastIndex() + 1
			}
		}
	})

	r.appendEntry(&pb.Entry{Type: pb.EntryNormal.Enum()})
	r.bcastHeartbeat()
	traceBecomeLeader(r, r.logger)
}

func (r *raft) hup(t CampaignType) {
	if r.state == StateLeader {
		return
	}
	if !r.promotable() {
		return
	}
	if r.hasUnappliedConfChanges() {
		return
	}
	r.campaign(t)
}

func (r *raft) campaign(t CampaignType) {
	if t == campaignTransfer {
		r.becomeCandidate()
	} else if t == campaignPreElection {
		r.becomePreCandidate()
	} else {
		r.becomeCandidate()
	}

	msgType := pb.MsgVote
	term := r.Term
	if t == campaignPreElection {
		msgType = pb.MsgPreVote
		term = r.Term + 1
	}

	last := r.raftLog.lastEntryID()
	peers := make([]uint64, 0, len(r.trk.Progress))
	r.trk.Visit(func(id uint64, _ *tracker.Progress) {
		peers = append(peers, id)
	})
	slices.Sort(peers)
	for _, id := range peers {
		m := &pb.Message{
			Type:    msgType.Enum(),
			To:      p64(id),
			From:    p64(r.id),
			Term:    p64(term),
			Index:   p64(last.index),
			LogTerm: p64(last.term),
			Commit:  p64(r.raftLog.committed),
		}
		r.send(m)
	}
}

func (r *raft) poll(id uint64, t pb.MessageType, v bool) (granted int, rejected int, result quorum.VoteResult) {
	r.trk.RecordVote(id, v)
	granted, rejected, result = r.trk.TallyVotes()
	return
}

func (r *raft) Step(m *pb.Message) error {
	if m == nil {
		return nil
	}
	if IsLocalMsg(m.GetType()) {
		switch m.GetType() {
		case pb.MsgHup:
			r.hup(campaignElection)
			return nil
		case pb.MsgBeat:
			if r.state == StateLeader {
				r.bcastHeartbeat()
			}
			return nil
		case pb.MsgStorageAppendResp:
			r.raftLog.stableTo(entryID{term: m.GetTerm(), index: m.GetIndex()})
			r.msgs = append(r.msgs, r.msgsAfterAppend...)
			r.msgsAfterAppend = nil
			return nil
		case pb.MsgStorageApplyResp:
			r.raftLog.acceptApplying(m.GetIndex(), 0, true)
			r.reduceUncommittedSize(0)
			r.msgs = append(r.msgs, r.msgsAfterAppend...)
			r.msgsAfterAppend = nil
			return nil
		default:
			return nil
		}
	}

	if m.GetTerm() > r.Term && m.GetType() != pb.MsgPreVote {
		r.becomeFollower(m.GetTerm(), m.GetFrom())
	}
	if m.GetTerm() < r.Term {
		switch m.GetType() {
		case pb.MsgVote, pb.MsgPreVote:
			if m.GetType() == pb.MsgVote {
				r.send(&pb.Message{
					Type:    voteRespMsgType(m.GetType()),
					To:      p64(m.GetFrom()),
					From:    p64(r.id),
					Term:    p64(r.Term),
					Reject:  pBool(true),
					Index:   p64(r.raftLog.lastIndex()),
					LogTerm: p64(r.raftLog.lastEntryID().term),
				})
			} else {
				r.send(&pb.Message{
					Type:   pb.MsgPreVoteResp.Enum(),
					To:     p64(m.GetFrom()),
					From:   p64(r.id),
					Term:   p64(r.Term + 1),
					Reject: pBool(true),
				})
			}
		default:
			if IsResponseMsg(m.GetType()) {
				return nil
			}
		}
		return nil
	}

	switch m.GetType() {
	case pb.MsgApp, pb.MsgHeartbeat, pb.MsgReadIndex:
		if m.GetType() == pb.MsgApp || m.GetType() == pb.MsgHeartbeat {
			r.electionElapsed = 0
		}
	case pb.MsgPreVote:
		// handled by role logic below
	case pb.MsgVote:
	default:
	}

	if r.step == nil {
		return nil
	}
	return r.step(r, m)
}

func (r *raft) stepLeader(m *pb.Message) error {
	switch m.GetType() {
	case pb.MsgProp:
		if len(m.GetEntries()) == 0 {
			return nil
		}
		if r.leadTransferee != None {
			return ErrProposalDropped
		}
		ents := make([]*pb.Entry, len(m.GetEntries()))
		for i, e := range m.GetEntries() {
			if e == nil {
				return ErrProposalDropped
			}
			ne := proto.Clone(e).(*pb.Entry)
			if ne.Type == nil {
				ne.Type = pb.EntryNormal.Enum()
			}
			if ne.Type != nil && (*ne.Type == pb.EntryConfChange || *ne.Type == pb.EntryConfChangeV2) {
				if !r.disableConfChangeValidation {
					if err := r.validateConfEntryData(ne.GetType(), ne.GetData()); err != nil {
						return ErrProposalDropped
					}
				}
			}
			ents[i] = ne
		}
		if len(ents) == 0 {
			return nil
		}
		// mark first pending conf-change entry index when first appended
		for _, e := range ents {
			if e.GetType() == pb.EntryConfChange || e.GetType() == pb.EntryConfChangeV2 {
				if r.pendingConfIndex == 0 {
					r.pendingConfIndex = r.raftLog.lastIndex() + 1
				}
				break
			}
		}
		if !r.appendEntry(ents...) {
			return ErrProposalDropped
		}
		r.bcastAppend()
		return nil

	case pb.MsgReadIndex:
		r.sendMsgReadIndexResponse(m)
		return nil

	case pb.MsgAppResp:
		pr, ok := r.trk.Progress[m.GetFrom()]
		if !ok || pr == nil {
			return nil
		}
		if m.GetReject() {
			if pr.MaybeDecrTo(m.GetIndex(), m.GetRejectHint()) {
				r.sendAppend(m.GetFrom())
			}
			return nil
		}
		if pr.MaybeUpdate(m.GetIndex()) {
			r.maybeCommit()
			if r.trk.Config.Voters.IsSingleton() {
				r.sendHeartbeat(m.GetFrom(), nil)
			}
		}
		pr.RecentActive = true
		return nil

	case pb.MsgHeartbeatResp:
		if pr, ok := r.trk.Progress[m.GetFrom()]; ok && pr != nil {
			pr.RecentActive = true
			pr.SentCommit(m.GetCommit())
		}
		r.readOnly.recvAck(m.GetFrom(), m.Context)
		r.readOnly.maybeAdvance(r.trk.Config.Voters)
		return nil

	case pb.MsgUnreachable:
		if pr, ok := r.trk.Progress[m.GetFrom()]; ok && pr != nil {
			pr.BecomeProbe()
		}
		return nil

	case pb.MsgSnapStatus:
		pr, ok := r.trk.Progress[m.GetFrom()]
		if !ok || pr == nil {
			return nil
		}
		if m.GetReject() {
			pr.BecomeProbe()
		} else {
			pr.RecentActive = true
		}
		return nil

	case pb.MsgTransferLeader:
		r.campaignTransfer(m.GetFrom())
		return nil

	case pb.MsgTimeoutNow:
		return nil

	case pb.MsgCheckQuorum:
		if r.checkQuorum && !r.trk.QuorumActive() {
			r.becomeFollower(r.Term, None)
		}
		return nil

	default:
		return nil
	}
}

func (r *raft) stepCandidate(m *pb.Message) error {
	switch m.GetType() {
	case pb.MsgProp:
		return ErrProposalDropped

	case pb.MsgVoteResp, pb.MsgPreVoteResp:
		granted, rejected, result := r.poll(m.GetFrom(), m.GetType(), !m.GetReject())
		_ = rejected
		switch result {
		case quorum.VoteWon:
			if m.GetType() == pb.MsgPreVoteResp {
				r.campaign(campaignElection)
			} else {
				r.becomeLeader()
			}
		case quorum.VoteLost:
			r.becomeFollower(r.Term, None)
		default:
			if m.GetType() == pb.MsgVoteResp {
				_ = granted
			}
		}
		return nil

	case pb.MsgApp:
		r.becomeFollower(r.Term, m.GetFrom())
		r.handleAppendEntries(m)
		return nil

	case pb.MsgHeartbeat:
		r.becomeFollower(r.Term, m.GetFrom())
		r.handleHeartbeat(m)
		return nil

	case pb.MsgSnap:
		r.becomeFollower(r.Term, m.GetFrom())
		return r.handleSnapshot(m)

	case pb.MsgVote, pb.MsgPreVote:
		r.handleVote(m, m.GetType() == pb.MsgPreVote)
		return nil

	default:
		return nil
	}
}

func (r *raft) stepFollower(m *pb.Message) error {
	switch m.GetType() {
	case pb.MsgProp:
		if r.disableProposalForwarding {
			return ErrProposalDropped
		}
		if r.lead == None {
			return ErrProposalDropped
		}
		mm := proto.Clone(m).(*pb.Message)
		mm.To = p64(r.lead)
		r.send(mm)
		return nil

	case pb.MsgReadIndex:
		if r.lead == None {
			return nil
		}
		if r.lead == r.id {
			r.sendMsgReadIndexResponse(m)
			return nil
		}
		mm := proto.Clone(m).(*pb.Message)
		mm.To = p64(r.lead)
		r.send(mm)
		return nil

	case pb.MsgTransferLeader:
		if r.lead == None {
			return nil
		}
		if r.lead == r.id {
			return nil
		}
		mm := proto.Clone(m).(*pb.Message)
		mm.To = p64(r.lead)
		r.send(mm)
		return nil

	case pb.MsgTimeoutNow:
		r.hup(campaignTransfer)
		return nil

	case pb.MsgVote, pb.MsgPreVote:
		r.handleVote(m, m.GetType() == pb.MsgPreVote)
		return nil

	case pb.MsgApp:
		r.handleAppendEntries(m)
		return nil

	case pb.MsgHeartbeat:
		r.handleHeartbeat(m)
		return nil

	case pb.MsgSnap:
		return r.handleSnapshot(m)

	case pb.MsgForgetLeader:
		r.lead = None
		return nil

	default:
		return nil
	}
}

func (r *raft) handleVote(m *pb.Message, preVote bool) {
	if m == nil {
		return
	}
	if preVote {
		if m.GetTerm() != r.Term+1 {
			return
		}
	} else if m.GetTerm() != r.Term {
		return
	}
	if r.checkQuorum && r.state == StateLeader {
		if !r.trk.QuorumActive() {
			r.becomeFollower(r.Term, r.lead)
			return
		}
	}

	grant := r.raftLog.isUpToDate(entryID{term: m.GetLogTerm(), index: m.GetIndex()})
	if !preVote {
		if r.Vote != None && r.Vote != m.GetFrom() {
			grant = false
		}
		if grant {
			r.Vote = m.GetFrom()
		}
	}

	respType := voteRespMsgType(m.GetType())
	if respType == 0 {
		respType = pb.MsgVoteResp
	}
	term := m.GetTerm()
	if preVote {
		term = r.Term + 1
	}
	r.send(&pb.Message{
		Type:    respType.Enum(),
		To:      p64(m.GetFrom()),
		From:    p64(r.id),
		Term:    p64(term),
		Reject:  pBool(!grant),
		Index:   p64(r.raftLog.lastIndex()),
		LogTerm: p64(r.raftLog.lastEntryID().term),
	})
}

func (r *raft) handleAppendEntries(m *pb.Message) {
	if m == nil {
		return
	}
	if m.GetTerm() < r.Term {
		r.send(&pb.Message{
			Type:    pb.MsgAppResp.Enum(),
			To:      p64(m.GetFrom()),
			From:    p64(r.id),
			Term:    p64(r.Term),
			Reject:  pBool(true),
			Index:   p64(r.raftLog.lastIndex()),
			LogTerm: p64(r.raftLog.lastEntryID().term),
			Context: append([]byte(nil), m.Context...),
		})
		return
	}

	r.lead = m.GetFrom()
	if m.GetTerm() == r.Term {
		r.electionElapsed = 0
	}

	last, ok := r.raftLog.maybeAppend(logSliceFromMsgApp(m), m.GetCommit())
	if !ok {
		conflictIndex, conflictTerm := r.raftLog.findConflictByTerm(m.GetIndex(), m.GetLogTerm())
		r.send(&pb.Message{
			Type:       pb.MsgAppResp.Enum(),
			To:         p64(m.GetFrom()),
			From:       p64(r.id),
			Term:       p64(r.Term),
			Reject:     pBool(true),
			Index:      p64(conflictIndex),
			LogTerm:    p64(conflictTerm),
			RejectHint: p64(conflictIndex),
			Context:    append([]byte(nil), m.Context...),
		})
		return
	}

	if m.GetCommit() > 0 {
		cm := m.GetCommit()
		if cm > last {
			cm = last
		}
		r.raftLog.commitTo(cm)
		r.releasePendingReadIndexMessages()
	}
	r.send(&pb.Message{
		Type:    pb.MsgAppResp.Enum(),
		To:      p64(m.GetFrom()),
		From:    p64(r.id),
		Term:    p64(r.Term),
		Reject:  pBool(false),
		Index:   p64(last),
		Context: append([]byte(nil), m.Context...),
	})
}

func (r *raft) handleHeartbeat(m *pb.Message) {
	if m == nil {
		return
	}
	if m.GetTerm() < r.Term {
		return
	}

	r.lead = m.GetFrom()
	if m.GetTerm() == r.Term {
		r.electionElapsed = 0
	}
	if m.GetCommit() > 0 {
		c := m.GetCommit()
		if c > r.raftLog.lastIndex() {
			c = r.raftLog.lastIndex()
		}
		r.raftLog.commitTo(c)
		r.releasePendingReadIndexMessages()
	}
	r.send(&pb.Message{
		Type:    pb.MsgHeartbeatResp.Enum(),
		To:      p64(m.GetFrom()),
		From:    p64(r.id),
		Term:    p64(r.Term),
		Index:   p64(r.raftLog.committed),
		Context: append([]byte(nil), m.Context...),
	})
}

func (r *raft) handleSnapshot(m *pb.Message) error {
	if m == nil || m.Snapshot == nil {
		return nil
	}
	if !r.restore(m.Snapshot) {
		r.send(&pb.Message{
			Type:    pb.MsgAppResp.Enum(),
			To:      p64(m.GetFrom()),
			From:    p64(r.id),
			Term:    p64(r.Term),
			Reject:  pBool(true),
			Index:   p64(r.raftLog.lastIndex()),
			Commit:  p64(r.raftLog.committed),
			Context: append([]byte(nil), m.Context...),
		})
		return nil
	}
	r.send(&pb.Message{
		Type:    pb.MsgAppResp.Enum(),
		To:      p64(m.GetFrom()),
		From:    p64(r.id),
		Term:    p64(r.Term),
		Reject:  pBool(false),
		Index:   p64(m.Snapshot.GetMetadata().GetIndex()),
		Context: append([]byte(nil), m.Context...),
	})
	return nil
}

func (r *raft) restore(s *pb.Snapshot) bool {
	if s == nil || s.GetData() == nil && s.Metadata == nil {
		return false
	}
	meta := s.GetMetadata()
	if meta == nil {
		return false
	}
	if meta.GetIndex() == 0 {
		return false
	}
	if meta.GetIndex() <= r.raftLog.lastIndex() {
		t, err := r.raftLog.term(meta.GetIndex())
		if err == nil && t == meta.GetTerm() {
			return false
		}
	}
	if meta.GetTerm() > r.Term {
		r.becomeFollower(meta.GetTerm(), None)
	}

	if err := r.raftLog.restore(s); err != nil {
		r.logger.Warningf("restore failed: %v", err)
		return false
	}

	cfg, trk, err := confchange.Restore(confchange.Changer{Tracker: r.trk, LastIndex: r.raftLog.lastIndex()}, pb.EnsureConfState(meta.GetConfState()))
	if err != nil {
		return false
	}
	if _, ok := trk[r.id]; !ok {
		return false
	}
	r.switchToConfig(cfg, trk)
	r.raftLog.commitTo(meta.GetIndex())
	return true
}

func (r *raft) promotable() bool {
	if r.raftLog.hasNextOrInProgressSnapshot() {
		return false
	}
	if r.isLearner {
		return false
	}
	_, ok := r.trk.Progress[r.id]
	return ok
}

func (r *raft) applyConfChange(cc *pb.ConfChangeV2) *pb.ConfState {
	if cc == nil {
		return r.trk.ConfState()
	}
	ch := confchange.Changer{Tracker: r.trk, LastIndex: r.raftLog.lastIndex()}
	var cfg tracker.Config
	var trk tracker.ProgressMap
	var err error

	transition := cc.GetTransition()
	switch transition {
	case pb.ConfChangeTransition_ENTER_JOINT:
		cfg, trk, err = ch.EnterJoint(r.trk.AutoLeave, cc.GetChanges()...)
	case pb.ConfChangeTransition_LEAVE_JOINT:
		cfg, trk, err = ch.LeaveJoint()
	default:
		cfg, trk, err = ch.Simple(cc.GetChanges()...)
	}
	if err != nil {
		r.logger.Warningf("failed to apply conf change: %v", err)
		return r.trk.ConfState()
	}
	return r.switchToConfig(cfg, trk)
}

func (r *raft) switchToConfig(cfg tracker.Config, trk tracker.ProgressMap) *pb.ConfState {
	r.trk.Config = cfg
	if trk != nil {
		r.trk.Progress = trk
	}

	if _, ok := r.trk.Progress[r.id]; ok {
		if _, lear := r.trk.Learners[r.id]; lear {
			r.isLearner = true
		} else if _, learNext := r.trk.LearnersNext[r.id]; learNext {
			r.isLearner = true
		} else {
			r.isLearner = false
		}
	} else {
		r.isLearner = true
	}

	if r.state == StateLeader {
		r.trk.Visit(func(id uint64, pr *tracker.Progress) {
			if pr == nil {
				return
			}
			pr.IsLearner = false
			if _, ok := r.trk.Learners[id]; ok {
				pr.IsLearner = true
			}
			if _, ok := r.trk.LearnersNext[id]; ok {
				pr.IsLearner = true
			}
			if id == r.id {
				pr.Match = r.raftLog.lastIndex()
				pr.Next = pr.Match + 1
			} else if pr.Next <= pr.Match {
				pr.Next = r.raftLog.lastIndex() + 1
			}
			pr.BecomeProbe()
		})
	}

	if r.stepDownOnRemoval && r.state == StateLeader && r.isLearner {
		r.becomeFollower(r.Term, None)
	}
	if r.leadTransferee != None {
		if _, ok := r.trk.Progress[r.leadTransferee]; !ok {
			r.abortLeaderTransfer()
		}
	}
	if r.pendingConfIndex != 0 && r.state == StateLeader && r.lead != r.id {
		r.pendingConfIndex = 0
	}

	return r.trk.ConfState()
}

func (r *raft) loadState(state *pb.HardState) {
	if state == nil {
		return
	}
	r.Term = state.GetTerm()
	r.Vote = state.GetVote()
}

func (r *raft) committedEntryInCurrentTerm() bool {
	if r.raftLog.committed == 0 {
		return false
	}
	t, err := r.raftLog.term(r.raftLog.committed)
	return r.raftLog.zeroTermOnOutOfBounds(t, err) == r.Term
}

func (r *raft) responseToReadIndexReq(req *pb.Message, readIndex uint64) *pb.Message {
	if req == nil {
		return &pb.Message{
			Type:    pb.MsgReadIndexResp.Enum(),
			From:    p64(r.id),
			To:      p64(r.id),
			Term:    p64(r.Term),
			Index:   p64(readIndex),
			Context: nil,
		}
	}
	return &pb.Message{
		Type:    pb.MsgReadIndexResp.Enum(),
		To:      p64(req.GetFrom()),
		From:    p64(r.id),
		Term:    p64(r.Term),
		Index:   p64(readIndex),
		Context: append([]byte(nil), req.Context...),
	}
}

func (r *raft) releasePendingReadIndexMessages() {
	if len(r.pendingReadIndexMessages) == 0 {
		return
	}
	if r.readOnlyOpt == ReadOnlyLeaseBased && !r.committedEntryInCurrentTerm() {
		return
	}
	for _, req := range r.pendingReadIndexMessages {
		if req == nil {
			continue
		}
		resp := r.responseToReadIndexReq(req, r.raftLog.committed)
		r.msgs = append(r.msgs, resp)
		r.readStates = append(r.readStates, ReadState{Index: r.raftLog.committed, RequestCtx: append([]byte(nil), req.Context...)})
	}
	r.pendingReadIndexMessages = nil
}

func (r *raft) sendMsgReadIndexResponse(m *pb.Message) {
	if m == nil {
		return
	}
	switch r.readOnlyOpt {
	case ReadOnlySafe:
		r.readOnly.addRequest(r.raftLog.committed, m)
		r.bcastHeartbeatWithCtx(r.readOnly.heartbeatCtx())
		if r.trk.IsSingleton() {
			r.msgs = append(r.msgs, r.responseToReadIndexReq(m, r.raftLog.committed))
			r.readStates = append(r.readStates, ReadState{Index: r.raftLog.committed, RequestCtx: append([]byte(nil), m.Context...)})
		}
		return
	case ReadOnlyLeaseBased:
		if r.trk.IsSingleton() {
			if r.committedEntryInCurrentTerm() {
				r.msgs = append(r.msgs, r.responseToReadIndexReq(m, r.raftLog.committed))
				r.readStates = append(r.readStates, ReadState{Index: r.raftLog.committed, RequestCtx: append([]byte(nil), m.Context...)})
			} else {
				r.pendingReadIndexMessages = append(r.pendingReadIndexMessages, proto.Clone(m).(*pb.Message))
			}
			return
		}
		if !r.committedEntryInCurrentTerm() {
			r.pendingReadIndexMessages = append(r.pendingReadIndexMessages, proto.Clone(m).(*pb.Message))
			return
		}
		r.msgs = append(r.msgs, r.responseToReadIndexReq(m, r.raftLog.committed))
		r.readStates = append(r.readStates, ReadState{Index: r.raftLog.committed, RequestCtx: append([]byte(nil), m.Context...)})
	default:
		r.msgs = append(r.msgs, r.responseToReadIndexReq(m, r.raftLog.committed))
		r.readStates = append(r.readStates, ReadState{Index: r.raftLog.committed, RequestCtx: append([]byte(nil), m.Context...)})
	}
}

func (r *raft) sendTimeoutNow(to uint64) {
	if to == None {
		return
	}
	r.send(&pb.Message{
		Type: pb.MsgTimeoutNow.Enum(),
		To:   p64(to),
		From: p64(r.id),
		Term: p64(r.Term),
	})
}

func (r *raft) abortLeaderTransfer() {
	r.leadTransferee = None
}

func (r *raft) campaignTransfer(to uint64) {
	if !r.promotable() {
		return
	}
	if to == None || to == r.id {
		return
	}
	if _, ok := r.trk.Progress[to]; !ok {
		return
	}
	if _, ok := r.trk.Learners[to]; ok {
		return
	}
	if !r.trk.Config.Voters.IsSingleton() {
		// no-op for now; keeps single-step semantics
	}

	if r.leadTransferee != None && r.leadTransferee != to {
		r.abortLeaderTransfer()
	}
	r.leadTransferee = to
	r.electionElapsed = 0

	pr := r.trk.Progress[to]
	if pr == nil {
		return
	}
	if pr.Match >= r.raftLog.lastIndex() {
		r.sendTimeoutNow(to)
	} else {
		r.sendAppend(to)
	}
}

func (r *raft) validateConfEntryData(t *pb.EntryType, data []byte) error {
	if t == nil {
		return errors.New("entry type nil")
	}
	switch *t {
	case pb.EntryConfChange:
		if len(data) == 0 {
			return errors.New("empty conf change")
		}
		var cc pb.ConfChange
		if err := proto.Unmarshal(data, &cc); err != nil {
			return err
		}
		if cc.GetContext() != nil {
			if _, err := proto.Marshal(&cc); err != nil {
				return err
			}
		}
	case pb.EntryConfChangeV2:
		var cc pb.ConfChangeV2
		if err := proto.Unmarshal(data, &cc); err != nil {
			return err
		}
		_ = cc
	default:
		return errors.New("not a config change entry")
	}
	return nil
}

func logSliceFromMsgApp(m *pb.Message) logSlice {
	if m == nil {
		return logSlice{}
	}
	msgEntries := m.GetEntries()
	ents := make([]*pb.Entry, len(msgEntries))
	for i, e := range msgEntries {
		if e == nil {
			continue
		}
		ents[i] = proto.Clone(e).(*pb.Entry)
	}
	return logSlice{ents, m.GetIndex()}
}
