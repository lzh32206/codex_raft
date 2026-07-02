SPECIFICATION
=============

The algorithmic specification is:

    spec/etcdraft.tla

For Raft algorithm details not fixed by TARGET, RELY, or GUARANTEE, use
`spec/etcdraft.tla` for safety intuition (election safety, log matching, leader
completeness). When GUARANTEE specifies a concrete RPC field or call order,
GUARANTEE overrides any conflicting TLA simplification — especially MsgApp.Commit
on leader send (GUARANTEE sends full `committed`; TLA caps to `lastEntry`).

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
           only by `reset()`, NOT by `switchToConfig` / `applyConfChange`
        -> "already pending" guard in stepLeader(MsgProp) is
           (r.pendingConfIndex > r.raftLog.applied), not (pendingConfIndex != 0)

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
            self progress MUST call `pr.BecomeReplicate()` and
            `pr.RecentActive=true` after `reset(term)` and before noop append;
            empty current-term entry is appended; replication starts from
            `stepCandidate`, not inside `becomeLeader`. }
    { See: GUARANTEE Contract 5 for exact call order. }

TLA client append -> `MsgProp` in `stepLeader`.
    { Post: leader validates, decodes config changes, appends via
            `appendEntry`, and broadcasts; followers forward unless forwarding
            is disabled. }

TLA `AppendEntries(i,j,range)` -> `sendAppend` / `maybeSendAppend`.
    { Post: sends `MsgApp`, `MsgHeartbeat`, or `MsgSnap` as appropriate and
            updates progress flow control through tracker APIs. }
    { Mandatory — MsgApp.Commit: MUST be `r.raftLog.committed` on send; see
            GUARANTEE `maybeSendAppend`. TLA `Min(commitIndex, lastEntry)` on
            leader append is a verification shortcut, not the Go wire format. }

TLA `AppendEntriesToSelf(i)` -> `appendEntry`.
    { Post: leader emits a self `MsgAppResp`; commit still advances only via
            normal response handling and `maybeCommit`. }

TLA `HandleAppendEntriesRequest(i,j,m)` -> `handleAppendEntries`,
`handleHeartbeat`, `handleSnapshot`.
    { Post: valid leader messages reset election timer and set `lead`;
            `MsgApp` uses `raftLog.maybeAppend`; stale-prev-index succeeds at
            committed index; rejections include RejectHint and LogTerm from
            `findConflictByTerm(min(m.Index, lastIndex), m.LogTerm)`. }
    { See: GUARANTEE Contract 1 (reject hint), Contract 3 (snapshot resp Index),
            Contract 4 (restore path). }

TLA configuration auto-leave -> `appliedTo` + `confChangeToMsg(nil)`.
    { Post: when `Config.AutoLeave` and `newApplied >= pendingConfIndex`,
            leader MUST Step an empty LeaveJoint proposal. }
    { See: GUARANTEE Contract 9. }

TLA `HandleAppendEntriesResponse(i,j,m)` -> `stepLeader`.
    { Post: rejection applies conflict hints before `MaybeDecrTo`; on reject
            after MaybeDecrTo, `StateReplicate` MUST `BecomeProbe` before
            `sendAppend`; See GUARANTEE Contract 10. Accepted
            responses update progress when MaybeUpdate(index) OR
            (Match==index && StateProbe), then switch on Progress.State;
            Inflights.FreeLE ONLY in StateReplicate branch; recover snapshots,
            call `maybeCommit` inside the accepted block, broadcast on commit,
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
