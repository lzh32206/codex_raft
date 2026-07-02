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
        { Post: on success calls commitTo(min(committed, lastnewi)); the follower
                caps commit locally — leader MsgApp MAY carry the full leader
                committed index (see GUARANTEE maybeSendAppend). }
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
        { Mandatory: restore() MUST allocate a fresh tracker via MakeProgressTracker
                after raftLog.restore(s) and before confchange.Restore — see GUARANTEE
                Contract 4. Reusing the pre-snapshot tracker leaves stale progress. }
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
