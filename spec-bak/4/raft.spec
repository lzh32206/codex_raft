TARGET
======

Generate exactly one file: raft.go (package raft).

It must be a drop-in replacement for the etcd raft module's core state
machine. Use only the infrastructure described in RELY; do not generate
or modify any other source files. Implement the algorithm per
spec/etcdraft.tla.


RELY
====

The generated `raft.go` may rely on the following already-existing packages,
types, functions, and fields. Use them directly. Do not reimplement them inside
`raft.go`.

Hoare contract notation used below.

For every operation `op`, the surrounding contract is written as:

    { Pre: condition before op }
    op
    { Post: condition after normal return }

`old(x)` denotes the value of `x` in the pre-state. `ret`, `err`, and other
named result variables denote return values. `Panic:` clauses describe required
panic behavior. `Error:` clauses describe non-nil error returns. `Frame:`
clauses list state that must not be changed except as explicitly allowed by the
Post/Panic/Error clauses.

Allowed imports.

The generated file may import only these standard-library packages when used:

    "bytes"        // compare message context, especially campaignTransfer.
    "crypto/rand"  // randomized election timeout source.
    "errors"       // exported or sentinel errors.
    "fmt"          // log and panic formatting.
    "math"         // MaxUint64 constants.
    "math/big"     // crypto/rand integer bounds.
    "slices"       // stable sorted peer iteration.
    "strings"      // diagnostic strings.
    "sync"         // locked random helper.

The generated file may import this protobuf package when used:

    "google.golang.org/protobuf/proto"
        - `proto.Clone(m)` returns a deep protobuf clone.
        - `proto.Unmarshal(data, msg)` decodes proposed configuration changes.
        - Use it when copying entries before appending and when reading
          `EntryConfChange` / `EntryConfChangeV2`.

The generated file may import only these etcd raft packages:

    pb "go.etcd.io/raft/v3/raftpb"
    "go.etcd.io/raft/v3/confchange"
    "go.etcd.io/raft/v3/quorum"
    "go.etcd.io/raft/v3/tracker"

Never import `go.etcd.io/raft/v3/pb`.

Reusable protobuf API from `raftpb`.

Use `pb.Message` as the only wire and local-control message type:

    type pb.Message struct {
        Type       *pb.MessageType
        To         *uint64
        From       *uint64
        Term       *uint64
        LogTerm    *uint64
        Index      *uint64
        Entries    []*pb.Entry
        Commit     *uint64
        Vote       *uint64
        Snapshot   *pb.Snapshot
        Reject     *bool
        RejectHint *uint64
        Context    []byte
        Responses  []*pb.Message
    }

Read fields with getters such as `m.GetType()`, `m.GetTerm()`,
`m.GetFrom()`, `m.GetIndex()`, and `m.GetEntries()`. Set enum pointer fields
with `.Enum()`, for example `Type: pb.MsgApp.Enum()`. Set scalar pointer fields
with Go's generic `new(value)` helper. Do not introduce private helper
functions (such as `p64` or `pBool`) as alternatives; use `new(value)`
consistently throughout.

The message types available to `raft.go` include:

    pb.MsgHup, pb.MsgBeat, pb.MsgProp,
    pb.MsgApp, pb.MsgAppResp,
    pb.MsgVote, pb.MsgVoteResp,
    pb.MsgPreVote, pb.MsgPreVoteResp,
    pb.MsgSnap, pb.MsgHeartbeat, pb.MsgHeartbeatResp,
    pb.MsgUnreachable, pb.MsgSnapStatus,
    pb.MsgCheckQuorum, pb.MsgTransferLeader, pb.MsgTimeoutNow,
    pb.MsgReadIndex, pb.MsgReadIndexResp, pb.MsgForgetLeader,
    pb.MsgStorageAppendResp, pb.MsgStorageApplyResp

Use `pb.Entry` for log entries:

    type pb.Entry struct {
        Term  *uint64
        Index *uint64
        Type  *pb.EntryType
        Data  []byte
    }

Entry types are `pb.EntryNormal`, `pb.EntryConfChange`, and
`pb.EntryConfChangeV2`. `pb.EntryNormal` carries application data or the empty
entry created by a new leader. Configuration entries carry marshaled
`pb.ConfChange` or `pb.ConfChangeV2` data.

Use `pb.HardState` for persisted term, vote, and commit:

    Term   -> current term
    Vote   -> candidate voted for in the current term
    Commit -> committed log index

Use `pb.Snapshot` and `pb.ConfState` for snapshot restore and membership state.
`pb.EnsureSnapshot` and `pb.EnsureConfState` are available to normalize nil
snapshot/configuration pointers before reading metadata.

Use configuration-change protobufs:

    type pb.ConfChangeI interface {
        AsV2() *pb.ConfChangeV2
        AsV1() (*pb.ConfChange, bool)
    }

    type pb.ConfChangeV2 struct {
        Transition *pb.ConfChangeTransition
        Changes    []*pb.ConfChangeSingle
        Context    []byte
    }

`cc.AsV2().EnterJoint()`, `cc.AsV2().LeaveJoint()`, and `cc.AsV2().Changes`
are used to choose the correct `confchange.Changer` path.

Reusable package-local state and helpers.

The following names are already defined outside `raft.go`; use them and do not
redeclare them:

    type Logger interface
    getLogger() Logger
        { Pre: diagnostics or invariant failure must be reported }
        loggerOp()
        { Post: Debugf/Infof/Warningf/Errorf/Panicf and related methods are
                used for diagnostics; getLogger() supplies the default logger
                when Config.Logger is nil. }

    type Storage interface
        InitialState() (*pb.HardState, *pb.ConfState, error)
        Entries(lo, hi, maxSize uint64) ([]*pb.Entry, error)
        Term(i uint64) (uint64, error)
        LastIndex() (uint64, error)
        FirstIndex() (uint64, error)
        Snapshot() (*pb.Snapshot, error)
        { Pre: raft.go needs persisted state or log data }
        storageOp()
        { Post: InitialState is called by raft.go only during newRaft; normal
                entry/term/index/snapshot reads go through raftLog-backed
                Storage operations. }

    var ErrCompacted error
    var ErrUnavailable error
    var ErrSnapshotTemporarilyUnavailable error
        These errors describe compacted entries, unavailable entries, and
        delayed snapshot generation. Snapshot sending must treat
        `ErrSnapshotTemporarilyUnavailable` as retryable.

    type SoftState struct { Lead uint64; RaftState StateType }
        { Invariant: softState().Lead == r.lead &&
                     softState().RaftState == r.state. }

    type ReadState struct { Index uint64; RequestCtx []byte }
        { Invariant: each appended ReadState represents a confirmed local
                     ReadIndex at Index with RequestCtx from the request entry. }

    type readOnly struct { option ReadOnlyOption }
    newReadOnly(option ReadOnlyOption) *readOnly
        { Pre: option in {ReadOnlySafe, ReadOnlyLeaseBased} }
        ro := newReadOnly(option)
        { Post: ro.option == option and ro is initialized with empty read-only
                tracking state; raft.go may read ro.option when resetting state
                and branching between Safe and LeaseBased handling. }
        { Forbidden: reimplementing or duplicating readOnly in raft.go. }

    readIndexRequest (defined in `read_only.go`, not exported)
        Opaque pair returned by `maybeAdvance` in confirmed order:
            req   *pb.Message   // original MsgReadIndex message
            index uint64        // commit index at queue time, not current committed
        `raft.go` may read `.req` and `.index` but must not define this type.

    readOnly methods (exact signatures and contracts):
        func (ro *readOnly) addRequest(commitIndex uint64, req *pb.Message)
            { Pre: ro != nil && req != nil }
            addRequest(commitIndex, req)
            { Post: ro has an unconfirmed read request whose `.req == req`
                    and `.index == commitIndex`; prior unconfirmed requests
                    remain in order. }

        func (ro *readOnly) recvAck(from uint64, ctx []byte)
            { Pre: ro != nil }
            recvAck(from, ctx)
            { Post: if len(ctx) == 0 then ro is unchanged; otherwise ro records
                    an ack from `from` for the read round encoded in `ctx`. }

        func (ro *readOnly) maybeAdvance(c quorum.JointConfig) []*readIndexRequest
            { Pre: ro != nil && c == r.trk.Voters at the raft call site }
            ret := maybeAdvance(c)
            { Post: ret is the ordered prefix of unconfirmed read requests
                    confirmed by quorum `c`; ret may be nil; each element is a
                    `*readIndexRequest` with readable `.req` and `.index`, not
                    a `*pb.Message`; returned requests are removed from the
                    unconfirmed queue. }

        func (ro *readOnly) heartbeatCtx() []byte
            { Pre: ro != nil }
            ctx := heartbeatCtx()
            { Post: ctx is nil iff there is no pending Safe-read heartbeat
                    round; otherwise ctx is the binary context that peers must
                    echo in MsgHeartbeatResp. }

    type entryID struct { term uint64; index uint64 }
        Identifies a log entry by term and index.

    type logSlice struct
        Represents a contiguous AppendEntries slice with fields `term` (leader
        term from the MsgApp), `prev` (previous entry id), and `entries`. Use
        `logSliceFromMsgApp` in `raft.go` to convert a `MsgApp` into this type.

    type entryEncodingSize uint64
    type entryPayloadSize uint64
    entsSize(ents []*pb.Entry) entryEncodingSize
    payloadSize(e *pb.Entry) entryPayloadSize
    payloadsSize(ents []*pb.Entry) entryPayloadSize
    limitSize(ents []*pb.Entry, max entryEncodingSize) []*pb.Entry
        { Pre: entries may be nil or non-nil }
        sizeOp()
        { Post: entsSize/limitSize use encoded entry size for message and
                Ready limits; payloadSize/payloadsSize use payload bytes for
                uncommitted proposal backpressure; inputs are not mutated. }

    IsLocalMsg(msgt pb.MessageType) bool
    IsLocalMsgTarget(id uint64) bool
    IsResponseMsg(msgt pb.MessageType) bool
    voteRespMsgType(msgt pb.MessageType) pb.MessageType
    IsEmptyHardState(st *pb.HardState) bool
    IsEmptySnap(sp *pb.Snapshot) bool
    DescribeConfChange(cc pb.ConfChangeI) string
    assertConfStatesEquivalent(l Logger, cs1, cs2 *pb.ConfState)
        { Pre: helper inputs may be nil only where the helper supports nil }
        helper()
        { Post: returns the package-defined message classification, empty-state
                test, vote-response type, ConfChange description, or ConfState
                equivalence assertion; callers must not duplicate these rules. }

    confChangeToMsg(c pb.ConfChangeI) (*pb.Message, error)
        { Pre: c is either a ConfChangeI or nil for auto-leave }
        m, err := confChangeToMsg(c)
        { Post: err == nil => m is a MsgProp-style message that proposes c;
                c == nil => m proposes an empty ConfChangeV2 suitable for
                automatic joint leave. }

    type TraceLogger interface
        Optional trace sink type defined by `state_trace*.go`; in normal builds
        it is an empty interface and in tracing builds it accepts
        `TraceEvent(*TracingEvent)`.

    traceInitState(r *raft)
    traceCommit(r *raft)
    traceReplicate(r *raft, ents ...*pb.Entry)
    traceBecomeFollower(r *raft)
    traceBecomeCandidate(r *raft)
    traceBecomeLeader(r *raft)
    traceConfChangeEvent(cfg tracker.Config, r *raft)
    traceChangeConfEvent(cc pb.ConfChangeI, r *raft)
    traceSendMessage(r *raft, m *pb.Message)
    traceReceiveMessage(r *raft, m *pb.Message)
        { Pre: event-specific arguments match the signature exactly }
        traceHook()
        { Post: normal builds are no-ops; tracing builds may emit exactly the
                corresponding state-machine event; callers pass no extra
                parameters such as Logger. }

Reusable `raftLog`.

Use the existing `raftLog` APIs without reimplementing log storage rules:

    newLogWithSize(storage Storage, logger Logger, maxApplyingEntsSize entryEncodingSize) *raftLog
    l.lastIndex() uint64
    l.firstIndex() uint64
    l.term(i uint64) (uint64, error)
    l.lastEntryID() entryID
    l.matchTerm(id entryID) bool
    l.isUpToDate(id entryID) bool
    l.entries(lo uint64, maxSize entryEncodingSize) ([]*pb.Entry, error)
    l.slice(lo, hi uint64, maxSize entryEncodingSize) ([]*pb.Entry, error)
    l.maybeAppend(a logSlice, committed uint64) (lastnewi uint64, ok bool)
    l.append(ents ...*pb.Entry) uint64
    l.maybeCommit(id entryID) bool
    l.commitTo(index uint64)
    l.appliedTo(index uint64, size entryEncodingSize)
    l.acceptApplying(index uint64, size entryEncodingSize, allowUnstable bool)
    l.stableTo(id entryID)
    l.stableSnapTo(index uint64)
    l.snapshot() (*pb.Snapshot, error)
    l.restore(snapshot *pb.Snapshot)
    l.findConflictByTerm(index, term uint64) (uint64, uint64)
    l.scan(lo, hi uint64, pageSize entryEncodingSize, v func([]*pb.Entry) error) error
    l.hasNextOrInProgressSnapshot() bool
    l.zeroTermOnOutOfBounds(t uint64, err error) uint64
    l.maxApplyingEntsSize entryEncodingSize

        { Pre: receivers and callbacks are non-nil where required }
        raftLogOp()
        { Post: query APIs are non-mutating; append/commit/apply/stable/
                restore APIs mutate only log state named by the method; range
                APIs preserve raftLog and return storage errors instead of
                inventing entries; `maybeAppend` and `maybeCommit` advance only
                when the required term/index checks pass. }

Reusable `tracker` and `quorum`.

Use the existing tracker and quorum APIs:

    tracker.MakeProgressTracker(maxInflight int, maxBytes uint64) tracker.ProgressTracker
    tracker.NewInflights(size int, maxBytes uint64) *tracker.Inflights
    r.trk.Config
    r.trk.Voters quorum.JointConfig
    r.trk.Learners map[uint64]struct{}
    r.trk.LearnersNext map[uint64]struct{}
    r.trk.AutoLeave bool
    r.trk.MaxInflight int
    r.trk.MaxInflightBytes uint64
    r.trk.Progress map[uint64]*tracker.Progress
    r.trk.ResetVotes()
    r.trk.RecordVote(id uint64, granted bool)
    r.trk.TallyVotes() (granted int, rejected int, result quorum.VoteResult)
    r.trk.Committed() uint64
    r.trk.QuorumActive() bool
    r.trk.IsSingleton() bool
    r.trk.Visit(func(id uint64, pr *tracker.Progress))
    r.trk.ConfState() *pb.ConfState
    r.trk.VoterNodes() []uint64

Progress entries expose:

    pr.Match uint64
    pr.Next uint64
    pr.State tracker.StateType
    pr.PendingSnapshot uint64
    pr.RecentActive bool
    pr.MsgAppFlowPaused bool
    pr.Inflights *tracker.Inflights
    pr.IsLearner bool
    pr.IsPaused() bool
    pr.BecomeProbe()
    pr.BecomeReplicate()
    pr.BecomeSnapshot(snapshotIndex uint64)
    pr.SentEntries(entries int, bytes uint64)
    pr.SentCommit(commit uint64)
    pr.Inflights.Full() bool
    pr.Inflights.FreeLE(index uint64)
    pr.MaybeUpdate(index uint64) bool
    pr.MaybeDecrTo(rejected, matchHint uint64) bool
    pr.CanBumpCommit(index uint64) bool

Use `quorum.VoteResult` values `quorum.VotePending`, `quorum.VoteLost`, and
`quorum.VoteWon`.

        { Pre: tracker/progress receivers and callbacks are non-nil }
        trackerOp()
        { Post: tracker owns membership, vote accounting, quorum commit,
                peer progress, inflight flow control, and ConfState conversion;
                raft.go must use these APIs instead of custom quorum or
                progress arithmetic. }

Reusable `confchange`.

Use `confchange.Changer` and `confchange.Restore`:

    confchange.Changer{Tracker: r.trk, LastIndex: r.raftLog.lastIndex()}
    changer.Simple(changes...)
    changer.EnterJoint(autoLeave, changes...)
    changer.LeaveJoint()
    confchange.Restore(changer, confState)

        { Pre: changer.Tracker is initialized }
        cfg, trk, err := confChangeOp()
        { Post: err == nil => cfg/trk may be installed by switchToConfig;
                err != nil => raft state is unchanged. Restore reconstructs
                tracker state from persisted ConfState. }

Existing RawNode/Ready behavior.

`rawnode.go` owns Ready construction and Advance processing. `raft.go` must
cooperate by maintaining these fields:

    r.msgs
        Messages that may be emitted immediately.

    r.msgsAfterAppend
        Messages that must be emitted only after unstable local state is
        persisted.

    r.raftLog.unstable
        New local entries and snapshots made visible as Ready work.

    r.raftLog.committed / applying / applied
        Commit and apply positions used by Ready and Advance.

When async storage writes are enabled, `rawnode.go` will create and consume
`MsgStorageAppend`, `MsgStorageApply`, `MsgStorageAppendResp`, and
`MsgStorageApplyResp`. `raft.go` handles the response messages.


GUARANTEE
=========

The generated `raft.go` must define the constants, types, fields, functions,
and behavior below.

Required package-level definitions.

    const None uint64 = 0
        No node or no known leader.

    const LocalAppendThread uint64 = math.MaxUint64
        Local async append pseudo target; not a raft peer.

    const LocalApplyThread uint64 = math.MaxUint64 - 1
        Local async apply pseudo target; not a raft peer.

    const noLimit = math.MaxUint64
        Untyped unlimited-size sentinel; initializer is exactly `math.MaxUint64`.

    var ErrProposalDropped = errors.New("raft proposal dropped")
        Proposal refusal error; string is exactly "raft proposal dropped".

    var errBreak = errors.New("break")
        Package-level scan-break sentinel; string is exactly "break".

    type lockedRand struct { mu sync.Mutex }
        Synchronized random helper; `mu` is a named field, not embedded.

    func (r *lockedRand) Intn(n int) int
        { Pre: r != nil && n > 0 }
        v := r.Intn(n)
        { Post: 0 <= v < n; r.mu was locked and unlocked manually around
                rand.Int(rand.Reader, big.NewInt(int64(n))). }
        { Forbidden: using defer for unlock, adding extra n <= 0 guards, or
                     handling the rand.Int error differently from raft.go. }

    var globalRand = &lockedRand{}
        Shared helper; use this composite literal.

    type CampaignType string
        Campaign reason.

    const (
        campaignPreElection CampaignType = "CampaignPreElection"
            PreVote campaign.

        campaignElection    CampaignType = "CampaignElection"
            Real election.

        campaignTransfer    CampaignType = "CampaignTransfer"
            Transfer election; bypasses PreVote.
    )

    type StateType uint64
        Local role.

    const (
        StateFollower StateType = iota
            Follower.

        StateCandidate
            Real candidate.

        StateLeader
            Leader.

        StatePreCandidate
            PreVote candidate.

        numStates
            State count.
    )

    var stmap = [...]string{
        "StateFollower", "StateCandidate", "StateLeader", "StatePreCandidate",
    }
        Package-level StateType string table.

    func (st StateType) String() string
        { Pre: 0 <= st < numStates }
        s := st.String()
        { Post: s == stmap[st] and every returned string keeps the "State"
                prefix. }

    type ReadOnlyOption int
        ReadIndex mode.

    const (
        ReadOnlySafe ReadOnlyOption = iota
            Heartbeat-quorum ReadIndex.

        ReadOnlyLeaseBased
            Leader-lease ReadIndex; requires CheckQuorum.
    )

`Config` must include exactly these public fields:

    ID uint64
        Local node ID; non-zero and not a local pseudo target.

    ElectionTick int
        Election timeout base; must be greater than HeartbeatTick.

    HeartbeatTick int
        Leader heartbeat interval; must be positive.

    Storage Storage
        Persistent log/state storage; must be non-nil.

    Applied uint64
        Restart applied index.

    AsyncStorageWrites bool
        Enables local storage messages and their responses.

    MaxSizePerMsg uint64
        MsgApp entry byte limit; zero means one entry, noLimit means unlimited.

    MaxCommittedSizePerReady uint64
        Ready committed-entry byte limit; defaults to MaxSizePerMsg.

    MaxUncommittedEntriesSize uint64
        Leader proposal backpressure limit; zero defaults to noLimit.

    MaxInflightMsgs int
        Per-peer inflight append count; must be positive.

    MaxInflightBytes uint64
        Per-peer inflight byte limit; zero defaults to noLimit.

    CheckQuorum bool
        Enables quorum activity checks and leader-lease vote suppression.

    PreVote bool
        Enables pre-election probing.

    ReadOnlyOption ReadOnlyOption
        ReadIndex mode; ReadOnlyLeaseBased requires CheckQuorum.

    Logger Logger
        Diagnostics logger; defaults to getLogger().

    DisableProposalForwarding bool
        If true, followers drop instead of forward proposals.

    DisableConfChangeValidation bool
        If true, relax leader proposal-time config-change validation.

    StepDownOnRemoval bool
        If true, removed/demoted leaders step down.

    TraceLogger TraceLogger
        Optional trace sink.

`Config.validate()` must have the signature `func (c *Config) validate() error`.

    { Pre: c != nil }
    err := c.validate()
    { Post: err == nil => all Config validity predicates and defaulting
            predicates from the required function contract hold. }
    { Error: err != nil for invalid ID, local pseudo-node ID, non-positive
             HeartbeatTick, ElectionTick <= HeartbeatTick, nil Storage,
             non-positive MaxInflightMsgs, non-zero MaxInflightBytes <
             MaxSizePerMsg, or ReadOnlyLeaseBased without CheckQuorum. }
    { Caller obligation: newRaft panics on err != nil. }

`raft` must contain exactly these fields and no others:

    id uint64
        Local node ID.

    Term uint64
        Current term; persisted through HardState.

    Vote uint64
        Voted node in current term; None means no vote.

    readStates []ReadState
        Ready-visible ReadIndex results.

    raftLog *raftLog
        Log, snapshot, commit, and apply state.

    maxMsgSize entryEncodingSize
        MsgApp size limit.

    maxUncommittedSize entryPayloadSize
        Proposal backpressure limit.

    trk tracker.ProgressTracker
        Membership, votes, progress, quorum, and commit tracker.

    state StateType
        Current role.

    isLearner bool
        Local learner flag.

    msgs []*pb.Message
        Immediate outbound messages.

    msgsAfterAppend []*pb.Message
        Outbound messages gated on local persistence.

    lead uint64
        Known leader, or None.

    leadTransferee uint64
        Leader transfer target, or None.

    pendingConfIndex uint64
        Highest unapplied proposed config-change index; zero means none.

    disableConfChangeValidation bool
        Cached Config.DisableConfChangeValidation.

    uncommittedSize entryPayloadSize
        Leader uncommitted proposal bytes.

    readOnly *readOnly
        ReadIndex helper.

    electionElapsed int
        Election timer counter.

    heartbeatElapsed int
        Heartbeat timer counter.

    checkQuorum bool
        Cached Config.CheckQuorum.

    preVote bool
        Cached Config.PreVote.

    heartbeatTimeout int
        Configured heartbeat tick interval.

    electionTimeout int
        Configured base election timeout.

    randomizedElectionTimeout int
        Election timeout with jitter.

    disableProposalForwarding bool
        Cached Config.DisableProposalForwarding.

    stepDownOnRemoval bool
        Cached Config.StepDownOnRemoval.

    tick func()
        Role-specific timer function.

    step stepFunc
        Role-specific message handler.

    logger Logger
        Logger used by raft state machine.

    pendingReadIndexMessages []*pb.Message
        ReadIndex requests delayed until current-term commit.

    traceLogger TraceLogger
        Optional trace sink.

`tick` is a field, not a method. Do not generate `func (r *raft) tick()`.

Required function signatures.

The generated file must define these signatures exactly. Detailed behavior is
specified in the Hoare blocks below this list.

    type stepFunc func(r *raft, m *pb.Message) error
        { Invariant: r.step in {stepFollower, stepCandidate, stepLeader}. }

    func (c *Config) validate() error
        { Post: fills defaults and rejects invalid Config as specified above. }

    func newRaft(c *Config) *raft
        { Post: builds raft from Config + Storage InitialState; starts follower. }

    func (r *raft) hasLeader() bool
        { Post: ret == (r.lead != None). }

    func (r *raft) softState() SoftState
        { Post: ret == SoftState{Lead:r.lead, RaftState:r.state}. }

    func (r *raft) hardState() *pb.HardState
        { Post: ret == HardState{Term:r.Term, Vote:r.Vote, Commit:r.raftLog.committed}. }

    func (r *raft) send(m *pb.Message)
        { Post: sets From/Term, routes durability responses to msgsAfterAppend,
                routes other messages to msgs; panics on invalid terms/self-send. }

    func (r *raft) sendAppend(to uint64)
        { Post: same as maybeSendAppend(to, true). }

    func (r *raft) maybeSendAppend(to uint64, sendIfEmpty bool) bool
        { Pre: pr := r.trk.Progress[to] is non-nil when called from replication
                paths that already checked membership. }
        { Post: if pr.IsPaused() then ret == false; else if prev-term lookup
                fails then ret == maybeSendSnapshot(to, pr); else if
                pr.State == StateReplicate && pr.Inflights.Full() then ents
                MUST remain empty (MAY still send an empty MsgApp when sendIfEmpty);
                otherwise ents are loaded from raftLog.entries(pr.Next,...);
                if len(ents)==0 && !sendIfEmpty then ret == false; else sends
                MsgApp with prev index/term, updates SentEntries and SentCommit;
                ret == true. }
        { MUST NOT: load entries while StateReplicate && Inflights.Full()
                     (causes Inflights.Add panic or replication stall). }

    func (r *raft) maybeSendSnapshot(to uint64, pr *tracker.Progress) bool
        { Post: returns false when inactive or snapshot temporarily unavailable;
                otherwise BecomeSnapshot and send MsgSnap; panic on fatal snapshot errors. }

    func (r *raft) sendHeartbeat(to uint64, ctx []byte)
        { Post: sends MsgHeartbeat with Commit=min(pr.Match, committed), then SentCommit. }

    func (r *raft) bcastAppend()
        { Post: attempts sendAppend to every tracked peer except self. }

    func (r *raft) bcastHeartbeat()
        { Post: same as bcastHeartbeatWithCtx(readOnly.heartbeatCtx()). }

    func (r *raft) bcastHeartbeatWithCtx(ctx []byte)
        { Post: sends heartbeat to every tracked peer except self. }

    func (r *raft) appliedTo(index uint64, size entryEncodingSize)
        { Post: applies max(index, old(applied)); may propose auto-leave. }

    func (r *raft) appliedSnap(snap *pb.Snapshot)
        { Post: stableSnapTo(snap.Metadata.Index), then appliedTo(index, 0). }

    func (r *raft) maybeCommit() bool
        { Post: ret == raftLog.maybeCommit(entryID{term:r.Term,index:r.trk.Committed()});
                traceCommit is deferred. }

    func (r *raft) reset(term uint64)
        { Post: resets term/vote if needed, leader/timers/transfer/votes/progress,
                pendingConfIndex, uncommittedSize, and readOnly; does not set state. }
        { Mandatory: MUST assign `pr.Inflights = tracker.NewInflights(...)` before
                ANY call that resets Progress state (BecomeProbe, ResetState, or
                equivalent); for each peer, self id MUST get Match=lastIndex,
                Next=lastIndex+1, RecentActive=true; other peers MUST get
                Match=0, Next=lastIndex+1. }
        { MUST NOT: call pr.BecomeProbe() (or any Progress method that invokes
                   Inflights.reset) while pr.Inflights is nil. }

    func (r *raft) appendEntry(es ...*pb.Entry) (accepted bool)
        { Post: clones, terms, indexes, quota-checks, appends, traces, and self-acks entries. }

    func (r *raft) tickElection()
        { Post: increments electionElapsed; on timeout steps MsgHup through Step. }

    func (r *raft) tickHeartbeat()
        { Post: increments heartbeatElapsed and electionElapsed; on election
                timeout MAY Step(MsgCheckQuorum) when checkQuorum and MAY abort
                leader transfer when state==StateLeader && leadTransferee!=None;
                MUST Step(MsgBeat) only when state==StateLeader &&
                heartbeatElapsed>=heartbeatTimeout. }

    func (r *raft) becomeFollower(term uint64, lead uint64)
    func (r *raft) becomeCandidate()
        { Post: install role-specific step/tick/state per State-transition behavior. }

    func (r *raft) becomePreCandidate()
        { Post: step=stepCandidate, tick=tickElection, lead=None,
                state=StatePreCandidate; MUST call trk.ResetVotes() only; Term
                and Vote MUST remain unchanged; Frame: progress Match/Next/
                Inflights and readOnly queue MUST remain unchanged. }
        { MUST NOT: call reset() or otherwise clear replication progress. }

    func (r *raft) becomeLeader()
        { Post: install role-specific step/tick/state per State-transition behavior. }

    func (r *raft) hup(t CampaignType)
        { Post: campaigns only when leader=false, promotable=true, no unapplied conf change. }

    func (r *raft) hasUnappliedConfChanges() bool
        { Post: scans committed unapplied entries with errBreak; ret iff conf entry found. }

    func (r *raft) campaign(t CampaignType)
        { Post: PreVote uses StatePreCandidate/Term+1; real vote increments term;
                self vote is durability-ordered; peers get vote requests. }

    func (r *raft) poll(id uint64, t pb.MessageType, v bool) (granted int, rejected int, result quorum.VoteResult)
        { Post: RecordVote(id,v), then return TallyVotes(). }

    func (r *raft) Step(m *pb.Message) error
        { Post: handles nil, term transitions, local/storage/vote cases, then r.step. }

    func stepLeader(r *raft, m *pb.Message) error
    func stepCandidate(r *raft, m *pb.Message) error
    func stepFollower(r *raft, m *pb.Message) error
        { Post: role-specific handlers; must be package-level funcs matching stepFunc. }

    func logSliceFromMsgApp(m *pb.Message) logSlice
        { Post: ret == logSlice{term:m.Term, prev:(m.LogTerm,m.Index), entries:m.Entries}. }

    func (r *raft) handleAppendEntries(m *pb.Message)
        { Post: maybeAppend or reject with findConflictByTerm hint; sends MsgAppResp. }

    func (r *raft) handleHeartbeat(m *pb.Message)
        { Post: commitTo(m.Commit), then MsgHeartbeatResp with Context. }

    func (r *raft) handleSnapshot(m *pb.Message)
        { Post: EnsureSnapshot, restore if valid, send MsgAppResp; returns no error. }

    func (r *raft) restore(s *pb.Snapshot) bool
        { Post: rejects stale/invalid/non-follower snapshots; otherwise restores log/config. }

    func (r *raft) promotable() bool
        { Post: ret == self progress exists && !learner && !hasNextOrInProgressSnapshot(). }

    func (r *raft) applyConfChange(cc *pb.ConfChangeV2) *pb.ConfState
        { Post: Changer Simple/EnterJoint/LeaveJoint, then switchToConfig. }

    func (r *raft) switchToConfig(cfg tracker.Config, trk tracker.ProgressMap) *pb.ConfState
        { Post: installs config/progress; updates learner, stepdown/probe/commit/transfer. }

    func (r *raft) loadState(state *pb.HardState)
        { Post: loads Commit/Term/Vote; panics if Commit out of range. }

    func (r *raft) pastElectionTimeout() bool
        { Post: ret == (electionElapsed >= randomizedElectionTimeout). }

    func (r *raft) resetRandomizedElectionTimeout()
        { Post: randomizedElectionTimeout in [electionTimeout, 2*electionTimeout-1]. }

    func (r *raft) sendTimeoutNow(to uint64)
        { Post: sends MsgTimeoutNow to `to`. }

    func (r *raft) abortLeaderTransfer()
        { Post: leadTransferee == None. }

    func (r *raft) committedEntryInCurrentTerm() bool
        { Post: ret == zeroTermOnOutOfBounds(term(committed)) == r.Term. }

    func (r *raft) responseToReadIndexReq(req *pb.Message, readIndex uint64) *pb.Message
        { Post: local req appends ReadState and returns empty Message; remote req returns MsgReadIndexResp. }

    func (r *raft) increaseUncommittedSize(ents []*pb.Entry) bool
        { Post: rejects only when old(uncommittedSize)>0 && payload>0 && limit exceeded. }

    func (r *raft) reduceUncommittedSize(s entryPayloadSize)
        { Post: subtracts s, saturating at zero. }

    func releasePendingReadIndexMessages(r *raft)
        { Post: drains pending reads only after committedEntryInCurrentTerm(); package-level func. }

    func sendMsgReadIndexResponse(r *raft, m *pb.Message)
        { Post: ReadOnlySafe: MUST addRequest(committed,m), MUST
                recvAck(r.id, readOnly.heartbeatCtx()), MUST bcastHeartbeat();
                ReadOnlyLeaseBased: responseToReadIndexReq at committed
                immediately; package-level func. }
        { MUST NOT: recvAck with m's entry Data/Context in the Safe path. }

Initialization behavior.

    { Pre: c.validate() returns nil and c.Storage.InitialState() returns
           (hs, cs, nil) }
    r := newRaft(c)
    { Post: newLogWithSize, tracker.MakeProgressTracker, and newReadOnly have
            initialized r; Config options have been copied into r; traceInitState(r)
            was called immediately after the struct literal; confchange.Restore(cs)
            was installed through switchToConfig; ConfState equivalence was checked;
            non-empty hs was loaded; c.Applied was applied when non-zero;
            r.becomeFollower(r.Term, None) completed; newRaft logged
            r.trk.VoterNodes(). }
    { Panic: validation, InitialState, confchange.Restore, or ConfState
             equivalence failure. }

Message sending and persistence behavior.

    { Pre: send(m) is called }
    r.send(m)
    { Post: vote/pre-vote messages have caller-supplied non-zero terms;
            other non-local messages receive r.Term; MsgProp and MsgReadIndex
            remain termless; durability responses
            {MsgAppResp, MsgVoteResp, MsgPreVoteResp} are appended to
            msgsAfterAppend; all other messages are appended to msgs; self
            addressing is permitted only for durability responses. }
    { Panic: missing vote/pre-vote term, extra term on other messages, or
             self-addressed immediate message. }

State-transition behavior.

    { Pre: reset(term) is called }
    r.reset(term)
    { Post: term/Vote, lead, elapsed timers, randomized timeout, leader
            transfer, votes, progress, pendingConfIndex, uncommittedSize, and
            readOnly state satisfy the reset contract above. }
    { Frame: r.state is unchanged. }

    { Pre: becomeFollower / becomeCandidate / becomePreCandidate / becomeLeader
           is called }
    transition()
    { Post: the corresponding per-function Hoare contract above holds; only
            becomeCandidate increments Term and records Vote=r.id;
            becomePreCandidate preserves Term, Vote, and all Progress fields
            except vote tallies; becomePreCandidate MUST NOT call reset();
            becomeLeader sets pendingConfIndex to lastIndex before appending
            the empty entry. }

Step behavior.

    { Pre: m == nil }
    err := r.Step(m)
    { Post: err != nil; Frame: r state-machine fields are unchanged. }

    { Pre: m != nil && m.Term == 0 }
    err := r.Step(m)
    { Post: m is treated as local/control input and then handled by direct
            Step cases or r.step. }

    { Pre: m.Term > old(r.Term) }
    err := r.Step(m)
    { Post: MsgVote/MsgPreVote may be suppressed by active lease unless
            Context == campaignTransfer; MsgPreVote and granted MsgPreVoteResp
            do not change local term; all other higher-term messages make r a
            follower at m.Term, with lead=m.From for MsgApp/MsgHeartbeat/MsgSnap
            and lead=None otherwise. }

    { Pre: m.Term < old(r.Term) }
    err := r.Step(m)
    { Post: stale MsgApp/MsgHeartbeat under checkQuorum or preVote sends
            MsgAppResp; stale MsgPreVote sends rejected MsgPreVoteResp; stale
            MsgStorageAppendResp does not stableTo entries but applies snapshot
            when present; all other stale messages are ignored and no role
            dispatch occurs. }

    { Pre: m.Type in {MsgHup, MsgStorageAppendResp, MsgStorageApplyResp,
                      MsgVote, MsgPreVote} and term dispatch did not return }
    err := r.Step(m)
    { Post: MsgHup calls hup according to preVote; MsgStorageAppendResp
            stableTo(Index,LogTerm) when Index != 0 and appliedSnap when
            Snapshot != nil; MsgStorageApplyResp applies and reduces
            uncommitted size for Entries; vote/pre-vote grant uses
            canVote == (Vote==from) || (Vote==None && lead==None) ||
            (MsgPreVote && m.Term>r.Term) plus raftLog.isUpToDate; granted
            vote responses MUST use Term=m.Term and MUST omit Reject (leave nil,
            MUST NOT set Reject=false); rejected responses MUST use Term=r.Term
            and Reject=new(true); Vote/electionElapsed change only for granted
            MsgVote. }

    { Pre: no direct Step case matched }
    err := r.Step(m)
    { Post: err == r.step(r, m). }

Election behavior.

    { Pre: election timeout elapses }
    tickElection -> Step(MsgHup) -> hup
    { Post: campaign starts only if r is not leader, promotable(), and
            !hasUnappliedConfChanges(); PreVote MUST enter StatePreCandidate and
            MUST send MsgPreVote at Term+1 without changing Term/Vote; real
            election increments Term, records self Vote, sends MsgVote, and
            counts votes through tracker.ProgressTracker / quorum.VoteResult. }

Leader and proposal behavior.

    { Pre: r.state == StateLeader && m.Type == MsgProp }
    err := stepLeader(r, m)
    { Post: empty proposal panics; proposal is dropped iff self progress is nil
            or leadTransferee != None or appendEntry quota rejects it; config
            entries are decoded before append; failed best-effort validation
            rewrites the entry to EntryNormal when validation is enabled;
            otherwise pendingConfIndex is set to lastIndex()+i+1 and config
            proposal is traced; accepted proposals are cloned, term/indexed,
            appended, self-acked by MsgAppResp, and bcastAppend is called. }

Replication and commit behavior.

    { Pre: leader replication or response handling occurs }
    replication()
    { Post: Next, Match, inflights, probe/replicate/snapshot state, rejection
            hints, and commit propagation are governed only by tracker.Progress
            and raftLog; commit advancement uses
            r.raftLog.maybeCommit(entryID{term:r.Term,index:r.trk.Committed()});
            older-term entries are not committed solely by quorum count. }

    { Pre: r.state == StateLeader && m.Type == MsgAppResp && pr exists }
    stepLeader(r, m)
    { Post: on reject, MaybeDecrTo with optional findConflictByTerm hint then
            sendAppend(from); on accept, RecentActive=true; Inflights.FreeLE
            when State==StateReplicate; MaybeUpdate may trigger BecomeReplicate;
            StateSnapshot may recover via BecomeProbe then BecomeReplicate when
            Match+1>=firstIndex; maybeCommit (and releasePendingReadIndexMessages
            + bcastAppend on success) MUST run inside the accepted-update block,
            MUST NOT be gated solely on MaybeUpdate returning true; additional
            appends MUST use `for maybeSendAppend(from, false)` only when
            r.id != from; self MsgAppResp from appendEntry MUST NOT trigger
            maybeSendAppend(self); when r.id!=from && !maybeCommit &&
            pr.CanBumpCommit(committed) then sendAppend(from) may push commit;
            leader transfer completes with sendTimeoutNow when transferee caught up. }
    { MUST NOT: call maybeSendAppend(m.GetFrom(), ...) when m.GetFrom()==r.id. }

    { Pre: peer was unreachable or partitioned and later becomes active }
    recovery()
    { Post: MsgUnreachable moves StateReplicate to probe; MsgHeartbeatResp and
            MsgAppResp resume append replication until Match reaches leader
            lastIndex and the peer learns the committed index; the follower
            converges to the quorum committed prefix. }

ReadIndex behavior.

    { Pre: Config.ReadOnlyOption == ReadOnlyLeaseBased }
    c.validate()
    { Post: c.CheckQuorum == true. }

    { Pre: r.state == StateLeader && m.Type == MsgReadIndex }
    stepLeader(r, m)
    { Post: singleton responds immediately at r.raftLog.committed; non-singleton
            with no committed current-term entry appends m to
            pendingReadIndexMessages and does not respond; otherwise
            sendMsgReadIndexResponse(r,m) handles the read. }

    { Pre: r.state == StateFollower && m.Type in {MsgProp, MsgReadIndex, MsgReadIndexResp, MsgForgetLeader} }
    stepFollower(r, m)
    { Post: MsgProp forwards to lead when allowed, returns ErrProposalDropped
            when no leader or forwarding disabled; MUST NOT panic on empty
            Entries in stepFollower (leader-only empty MsgProp panic); MsgReadIndex
            drops without leader or forwards to lead; MsgReadIndexResp appends
            ReadState only when exactly one Entry is present; MsgForgetLeader
            clears lead only when readOnly.option != ReadOnlyLeaseBased. }

    { Pre: r.readOnly.option == ReadOnlySafe }
    sendMsgReadIndexResponse / MsgHeartbeatResp maybeAdvance
    { Post: sendMsgReadIndexResponse MUST call addRequest(committed,m), then
            MUST recvAck(r.id, readOnly.heartbeatCtx()) — MUST NOT use the
            request entry Data/Context — then MUST bcastHeartbeat();
            MsgHeartbeatResp MUST handle replication first (sendAppend when
            Match<lastIndex or StateProbe), then MUST recvAck/maybeAdvance only
            when option==ReadOnlySafe && len(m.Context)>0; maybeAdvance returns
            readIndexRequest values and responses MUST use rs.req and rs.index,
            MUST NOT use the leader's later committed index. }
    { MUST NOT: recvAck(r.id, req.GetEntries()[0].Data) or recvAck with user
                 request context in sendMsgReadIndexResponse (heartbeatCtx encodes
                 read-round position, not application request bytes). }

`maybeAdvance` contract (critical for compilation):

    { Pre: rss := r.readOnly.maybeAdvance(r.trk.Voters) }
    for _, rs := range rss { responseToReadIndexReq(rs.req, rs.index) }
    { Post: rss has static type []*readIndexRequest; each response uses the
            stored request and stored queued commit index. }
    { Forbidden: treating rss as []*pb.Message; iterating with req as though it
                 were *pb.Message; using r.raftLog.committed instead of
                 rs.index; testing resp != nil instead of resp.GetTo() != None. }

    { Pre: r.readOnly.option == ReadOnlyLeaseBased or r.trk.IsSingleton() }
    readIndex()
    { Post: response uses r.raftLog.committed immediately without Safe-read
            quorum tracking. }

    { Pre: new leader has not committed an entry in current term }
    stepLeader(MsgReadIndex)
    { Post: request is delayed in pendingReadIndexMessages and no ReadState or
            MsgReadIndexResp is produced. }

Snapshot behavior.

    { Pre: maybeSendSnapshot is reached because entries are unavailable }
    ret := r.maybeSendSnapshot(to, pr)
    { Post: temporarily unavailable snapshots return false; fatal snapshot
            errors or empty snapshots panic; successful snapshots call
            pr.BecomeSnapshot and enqueue MsgSnap. }

    { Pre: r.restore(s) is called }
    ret := r.restore(s)
    { Post: stale snapshots return false; non-follower callers step down and
            return false; snapshots excluding r.id from Voters/Learners/
            VotersOutgoing return false; matching local log term fast-forwards
            commit and returns false; otherwise raftLog.restore and
            confchange.Restore rebuild state and ret == true. }

Configuration-change behavior.

    { Pre: configuration change is proposed }
    stepLeader(MsgProp)
    { Post: the change remains a log entry; pendingConfIndex may be set; active
            membership is unchanged until applyConfChange after commitment and
            application. }

    { Pre: committed ConfChangeV2 is applied }
    cs := r.applyConfChange(cc)
    { Post: confchange.Changer uses Simple, EnterJoint, or LeaveJoint; the
            resulting tracker config/progress is installed through
            switchToConfig. }

    { Pre: switchToConfig(cfg,trk) is called }
    cs := r.switchToConfig(cfg,trk)
    { Post: tracker config/progress installed; isLearner updated; removed or
            demoted leader steps down iff stepDownOnRemoval; leader probes peers
            or advances commit; transfer aborts when transferee is not a voter. }

Leader-transfer behavior.

    { Pre: follower receives MsgTransferLeader }
    stepFollower(r, m)
    { Post: message is forwarded to known leader; if no leader is known it is
            dropped. }

    { Pre: leader receives MsgTransferLeader from transferee }
    stepLeader(r, m)
    { Post: learner transferees and self-transfer are ignored; different prior
            transfer is aborted; leadTransferee is set; electionElapsed is reset;
            caught-up target receives MsgTimeoutNow, otherwise sendAppend catches
            it up. }

    { Pre: follower/candidate receives MsgTimeoutNow }
    stepFollower/stepCandidate(r, m)
    { Post: follower calls hup(campaignTransfer) without PreVote; candidate
            ignores MsgTimeoutNow. }

Common forbidden simplifications.

The following patterns appear in broken generated code and MUST NOT be used:
- Missing package-level `errBreak`, or substituting ad-hoc scan errors.
- `return found || err != nil` from `hasUnappliedConfChanges`.
- Calling `hup` directly from `tickElection` instead of `Step(MsgHup)`.
- Calling `bcastAppend` inside `becomeLeader` instead of `stepCandidate`.
- MUST NOT call `maybeCommit` only when `MaybeUpdate` returned true.
- Factoring vote handling into `handleVoteRequest` with semantics that diverge
  from inline `Step` grant/reject rules.
- Omitting `pendingConfIndex = lastIndex()` in `becomeLeader`.
- Using `increaseUncommittedSize` logic that rejects empty entries or ignores
  the `uncommittedSize > 0 && s > 0` guard.
- MUST NOT call `reset()` from `becomePreCandidate()`.
- MUST assign `pr.Inflights = tracker.NewInflights(...)` BEFORE calling
  `pr.BecomeProbe()` in `reset()`.
- MUST NOT call `maybeSendAppend(r.id, ...)` after processing the leader's own
  `MsgAppResp`.
- MUST NOT set `Reject: new(false)` on granted vote responses (MUST omit/nil).
- MUST NOT pass user ReadIndex request bytes to `readOnly.recvAck` in
  `sendMsgReadIndexResponse`; MUST use `readOnly.heartbeatCtx()`.
- MUST NOT load append entries in `maybeSendAppend` while `StateReplicate &&
  Inflights.Full()`.


SPECIFICATION
=============

The algorithmic specification is:

    spec/etcdraft.tla

For Raft algorithm details not fixed by TARGET, RELY, or GUARANTEE, use
`spec/etcdraft.tla` as the sole authority. In particular, use it for terms,
votes, leader election, log matching, AppendEntries, commitment, and membership
safety.

The TLA specification is abstract. Use the following concrete mapping when
implementing it in Go.

Variable mapping.

    TLA `currentTerm[i]`
        -> `r.Term`
        -> persisted through `hardState().Term`

    TLA `votedFor[i]`
        -> `r.Vote`
        -> persisted through `hardState().Vote`

    TLA `state[i]`
        -> `r.state`
        -> one of `StateFollower`, `StateCandidate`, `StatePreCandidate`,
           `StateLeader`
        -> Note: TLA has only Follower/Candidate/Leader; `StatePreCandidate`
           is a Go-specific PreVote extension with no TLA counterpart.

    TLA `log[i]`
        -> `r.raftLog` stable storage plus unstable entries
        -> entries are `pb.Entry{Term, Index, Type, Data}`

    TLA `commitIndex[i]`
        -> `r.raftLog.committed`
        -> persisted through `hardState().Commit`

    Go-only applied prefix (no TLA counterpart)
        -> `r.raftLog.applied`, `r.raftLog.applying`
        -> advanced by Ready/Advance or storage apply responses
        -> Note: the standard Raft paper has `lastApplied`, but `etcdraft.tla`
           omits it; application progress is a Go-level optimization split from
           `commitIndex` for the Ready/Advance pipeline.

    TLA `messages`  (network-visible messages; a multiset/bag in transit)
        -> messages already delivered to the transport layer (what has been
           handed out via Ready.Messages or Ready.MsgAfterAppend after Advance)

    TLA `pendingMessages`  (queued by the node, pending persistence)
        -> `r.msgsAfterAppend`
        -> These are moved to the "network" only after `Ready(i)` fires, i.e.
           after the app persists HardState/entries and calls Advance.

    Go-only `r.msgs`  (no direct TLA variable)
        -> Messages placed in `r.msgs` can be delivered immediately without
           waiting for persistence. They model the subset of TLA messages that
           carry no durability obligation before being sent.

    TLA `matchIndex[i][j]`
        -> `r.trk.Progress[j].Match`

    TLA next append position for a peer
        -> `r.trk.Progress[j].Next`

    TLA `votesGranted[i]`  (set of peers that voted yes)
        -> keys in `r.trk.Votes` whose value is `true`

    TLA `votesResponded[i]`  (set of peers that replied to vote request)
        -> all keys present in `r.trk.Votes` (true or false)
        -> maintained by `RecordVote`; queried by `TallyVotes`

    TLA `pendingConfChangeIndex[i]`
        -> `r.pendingConfIndex`
        -> set by `stepLeader` when a config-change entry is appended; cleared
           by `applyConfChange` / `switchToConfig` after application

    TLA `config[i]`
        -> `r.trk.Config`
        -> `config[i].jointConfig[1]` (active voters)  -> `r.trk.Config.Voters[0]`
        -> `config[i].jointConfig[2]` (outgoing voters) -> `r.trk.Config.Voters[1]`
        -> `config[i].learners`                          -> `r.trk.Config.Learners`
        -> `LearnersNext` and `AutoLeave` are Go extensions with no TLA
           counterpart; they support joint-consensus auto-leave and promotion.
        -> serialized as `pb.ConfState`

    TLA `reconfigCount`
        -> No Go counterpart. This is a model-checker verification counter
           used to bound configuration changes during TLC model checking.
           It does not need to be implemented.

    TLA `durableState[i]`
        -> `pb.HardState` {Term, Vote, Commit}; persisted atomically before
           sending any response that depends on it
        -> unstable log entries in `r.raftLog.unstable`; durable after
           the app writes them to storage (signaled by `MsgStorageAppendResp`
           or `Advance`)
        -> unstable snapshot in `r.raftLog.unstable.snapshot`; same path
        -> `durableState[i].config` -> `pb.ConfState` embedded in snapshot
           metadata; recovered at restart via `c.Storage.InitialState()`

Action mapping.

TLA `Restart(i)` -> `newRaft(c *Config)`.
    { Post: volatile raft state is fresh; HardState/ConfState/log are read
            from Storage; `loadState` and `confchange.Restore` install the
            recovered term, vote, commit, and config. }

TLA `Timeout(i)` + `RequestVote(i,j)` -> `tickElection`, `Step(MsgHup)`,
`hup`, and `campaign`.
    { Post: timeout enters PreVote or real election; real election increments
            Term and records self-vote; PreVote sends Term+1 probes without
            changing Term/Vote; self responses are sent through
            `msgsAfterAppend`; transfer campaigns bypass PreVote. }
    { Forbidden: calling `hup` directly from `tickElection`. }

TLA `HandleRequestVoteRequest(i,j,m)` -> `Step(MsgVote|MsgPreVote)`.
    { Post: Go term/lease rules run first; grant iff vote compatibility and
            `raftLog.isUpToDate` hold; only granted `MsgVote` records `Vote`;
            response type is `MsgVoteResp` or `MsgPreVoteResp`. }

TLA `HandleRequestVoteResponse(i,j,m)` -> `stepCandidate`.
    { Post: votes are counted by `poll`/tracker; PreVote win starts real
            election; real vote win calls `becomeLeader()` then `bcastAppend()`;
            loss returns to follower. }

TLA `BecomeLeader(i)` -> `becomeLeader` plus `stepCandidate` replication.
    { Post: leader handlers/progress are reset; `pendingConfIndex=lastIndex()`;
            self is active; empty current-term entry is appended; replication
            starts from `stepCandidate`, not inside `becomeLeader`. }

TLA client append -> `MsgProp` in `stepLeader`.
    { Post: leader validates, decodes config changes, appends via
            `appendEntry`, and broadcasts; followers forward unless forwarding
            is disabled. }

TLA `AppendEntries(i,j,range)` -> `sendAppend` / `maybeSendAppend`.
    { Post: sends `MsgApp`, `MsgHeartbeat`, or `MsgSnap` as appropriate and
            updates progress flow control through tracker APIs. }

TLA `AppendEntriesToSelf(i)` -> `appendEntry`.
    { Post: leader emits a self `MsgAppResp`; commit still advances only via
            normal response handling and `maybeCommit`. }

TLA `HandleAppendEntriesRequest(i,j,m)` -> `handleAppendEntries`,
`handleHeartbeat`, `handleSnapshot`.
    { Post: valid leader messages reset election timer and set `lead`;
            `MsgApp` uses `raftLog.maybeAppend`; stale-prev-index succeeds at
            committed index; rejections include RejectHint and LogTerm from
            `findConflictByTerm`. }

TLA `HandleAppendEntriesResponse(i,j,m)` -> `stepLeader`.
    { Post: rejection applies conflict hints before `MaybeDecrTo`; accepted
            responses update progress, free inflights, recover snapshots, call
            `maybeCommit` inside the accepted block, broadcast on commit,
            maybe send more appends (MUST be remote peers only, MUST NOT self), and may
            complete leader transfer; self-originated `MsgAppResp` from
            `appendEntry` updates commit/progress but MUST NOT enqueue MsgApp
            to r.id. }
    { Post: `MsgHeartbeatResp` marks active, clears `MsgAppFlowPaused`, MUST
            sendAppend when behind or probing before ReadIndex handling, then MUST
            contribute to ReadIndex quorum under ReadOnlySafe with non-empty
            Context, and MUST use `rs.req`/`rs.index` when advancing ReadOnlySafe
            requests. }
    { MUST NOT: gate `maybeCommit` solely on `MaybeUpdate`; use
                 `r.raftLog.committed` for queued ReadIndex responses;
                 call maybeSendAppend to self after MsgAppResp. }

TLA `AdvanceCommitIndex(i)` -> `maybeCommit`.
    { Post: candidate index is `r.trk.Committed()`; commit advances only if
            `raftLog.maybeCommit(entryID{term:r.Term,index:candidate})` accepts;
            leaders broadcast append after advancement. }

TLA `Ready(i)`, `PersistState(i)`, `SendPendingMessages(i)` -> `rawnode.go`
Ready/Advance plus raft-maintained `msgs`, `msgsAfterAppend`, and unstable log.
    { Post: durable state is written by the application; raft observes storage
            responses or Advance; `msgsAfterAppend` reaches transport only after
            local persistence. }

TLA configuration actions -> `MsgProp`, `applyConfChange`, `switchToConfig`.
    { Post: config changes are log entries until committed and applied; Changer
            validates/derives tracker state; `switchToConfig` installs it. }

Safety mapping.

- TLA Election Safety maps to term/vote handling in `Step`, PreVote rules, and
  vote counting through `tracker`.
- TLA Log Matching maps to `raftLog.matchTerm`, `maybeAppend`,
  and `findConflictByTerm`.
- TLA Leader Completeness maps to `raftLog.isUpToDate` in vote granting and
  current-term-only leader commit.
- TLA State Machine Safety maps to `raftLog.committed`, `applying`, `applied`,
  Ready/Advance ordering, and configuration changes taking effect only after
  log application.
