package raft

import (
	"errors"
	"sync"
	"testing"
	"time"
)

var errPartition = errors.New("network partition")

// fakeNetwork 把 RPC 直接投递给目标节点的 handler（阶段 2 仍不需要真实网络）。
type fakeNetwork struct {
	mu       sync.Mutex
	nodes    []*Raft
	isolated map[int]bool
}

func (f *fakeNetwork) target(from, to int) (*Raft, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.isolated[from] || f.isolated[to] {
		return nil, errPartition
	}
	return f.nodes[to], nil
}

func (f *fakeNetwork) isolate(id int) {
	f.mu.Lock()
	f.isolated[id] = true
	f.mu.Unlock()
}

func (f *fakeNetwork) restore() {
	f.mu.Lock()
	f.isolated = make(map[int]bool)
	f.mu.Unlock()
}

func (f *fakeNetwork) RequestVote(to int, args *RequestVoteArgs) (*RequestVoteReply, error) {
	target, err := f.target(args.CandidateID, to)
	if err != nil {
		return nil, err
	}
	reply := &RequestVoteReply{}
	if err := target.RequestVote(args, reply); err != nil {
		return nil, err
	}
	return reply, nil
}

func (f *fakeNetwork) AppendEntries(to int, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	target, err := f.target(args.LeaderID, to)
	if err != nil {
		return nil, err
	}
	reply := &AppendEntriesReply{}
	if err := target.AppendEntries(args, reply); err != nil {
		return nil, err
	}
	return reply, nil
}

type testCluster struct {
	net     *fakeNetwork
	nodes   []*Raft
	applies []chan ApplyMsg
}

func newCluster(t *testing.T, n int) *testCluster {
	t.Helper()
	net := &fakeNetwork{
		nodes:    make([]*Raft, n),
		isolated: make(map[int]bool),
	}
	c := &testCluster{
		net:     net,
		nodes:   make([]*Raft, n),
		applies: make([]chan ApplyMsg, n),
	}
	for i := 0; i < n; i++ {
		c.applies[i] = make(chan ApplyMsg, 100)
		rf := MakeRaft(i, n, net, c.applies[i])
		c.nodes[i] = rf
		net.mu.Lock()
		net.nodes[i] = rf
		net.mu.Unlock()
	}
	for _, rf := range c.nodes {
		t.Cleanup(rf.Stop)
	}
	return c
}

// waitForLeader 等待出现唯一 leader，且所有 follower 的 term 都追平。
func waitForLeader(t *testing.T, nodes []*Raft) (leaderIdx int, term int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		leaderIdx = -1
		leaders := 0
		term = 0
		for i, rf := range nodes {
			rf.mu.Lock()
			st, cur := rf.state, rf.currentTerm
			rf.mu.Unlock()
			if st == Leader {
				leaders++
				leaderIdx = i
				term = cur
			}
		}
		if leaders == 1 {
			ok := true
			for i, rf := range nodes {
				if i == leaderIdx {
					continue
				}
				rf.mu.Lock()
				st, cur := rf.state, rf.currentTerm
				rf.mu.Unlock()
				if st != Follower || cur != term {
					ok = false
					break
				}
			}
			if ok {
				return leaderIdx, term
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("timed out waiting for a single leader")
	return -1, 0
}

func waitApplies(t *testing.T, ch <-chan ApplyMsg, startIndex int, want []string) {
	t.Helper()
	timeout := time.After(3 * time.Second)
	for i, w := range want {
		select {
		case msg := <-ch:
			if !msg.CommandValid {
				t.Fatalf("got invalid ApplyMsg: %+v", msg)
			}
			if msg.CommandIndex != startIndex+i || string(msg.Command) != w {
				t.Fatalf("apply[%d] = (index=%d cmd=%q), want (index=%d cmd=%q)",
					i, msg.CommandIndex, msg.Command, startIndex+i, w)
			}
		case <-timeout:
			t.Fatalf("timeout waiting for apply #%d (%q)", i, w)
		}
	}
}

// ---------- 阶段 1：选举 ----------

func TestSingleNodeBecomesLeader(t *testing.T) {
	c := newCluster(t, 1)
	_, term := waitForLeader(t, c.nodes)
	if term == 0 {
		t.Fatal("leader term should be > 0")
	}
}

func TestThreeNodesElectSingleLeader(t *testing.T) {
	c := newCluster(t, 3)
	waitForLeader(t, c.nodes)
}

func TestRequestVoteNoDoubleVoteSameTerm(t *testing.T) {
	c := newCluster(t, 1)
	rf := c.nodes[0]
	rf.Stop() // 只测 handler，不需要后台选举

	var reply RequestVoteReply
	if err := rf.RequestVote(&RequestVoteArgs{Term: 5, CandidateID: 1}, &reply); err != nil {
		t.Fatal(err)
	}
	if !reply.VoteGranted || reply.Term != 5 {
		t.Fatalf("first vote: granted=%v term=%d, want true/5", reply.VoteGranted, reply.Term)
	}

	reply = RequestVoteReply{}
	if err := rf.RequestVote(&RequestVoteArgs{Term: 5, CandidateID: 2}, &reply); err != nil {
		t.Fatal(err)
	}
	if reply.VoteGranted || reply.Term != 5 {
		t.Fatalf("second candidate same term: granted=%v term=%d, want false/5", reply.VoteGranted, reply.Term)
	}

	reply = RequestVoteReply{}
	if err := rf.RequestVote(&RequestVoteArgs{Term: 5, CandidateID: 1}, &reply); err != nil {
		t.Fatal(err)
	}
	if !reply.VoteGranted {
		t.Fatalf("retry from same candidate should still be granted")
	}

	reply = RequestVoteReply{}
	if err := rf.RequestVote(&RequestVoteArgs{Term: 4, CandidateID: 3}, &reply); err != nil {
		t.Fatal(err)
	}
	if reply.VoteGranted || reply.Term != 5 {
		t.Fatalf("lower term: granted=%v term=%d, want false/5", reply.VoteGranted, reply.Term)
	}
}

func TestLeaderStepsDownOnHigherTerm(t *testing.T) {
	t.Run("RequestVote", func(t *testing.T) {
		c := newCluster(t, 3)
		leaderIdx, term := waitForLeader(t, c.nodes)
		leader := c.nodes[leaderIdx]

		var reply RequestVoteReply
		err := leader.RequestVote(&RequestVoteArgs{Term: term + 1, CandidateID: (leaderIdx + 1) % 3}, &reply)
		if err != nil {
			t.Fatal(err)
		}
		if reply.Term != term+1 || !reply.VoteGranted {
			t.Fatalf("reply term=%d granted=%v, want %d/true", reply.Term, reply.VoteGranted, term+1)
		}
		if gotTerm, isLeader := leader.GetState(); gotTerm != term+1 || isLeader {
			t.Fatalf("leader state=(%d,%v), want (%d,false)", gotTerm, isLeader, term+1)
		}
	})

	t.Run("AppendEntries", func(t *testing.T) {
		c := newCluster(t, 3)
		leaderIdx, term := waitForLeader(t, c.nodes)
		leader := c.nodes[leaderIdx]

		var reply AppendEntriesReply
		err := leader.AppendEntries(&AppendEntriesArgs{Term: term + 1, LeaderID: (leaderIdx + 1) % 3}, &reply)
		if err != nil {
			t.Fatal(err)
		}
		if reply.Term != term+1 || !reply.Success {
			t.Fatalf("reply term=%d success=%v, want %d/true", reply.Term, reply.Success, term+1)
		}
		if gotTerm, isLeader := leader.GetState(); gotTerm != term+1 || isLeader {
			t.Fatalf("leader state=(%d,%v), want (%d,false)", gotTerm, isLeader, term+1)
		}
	})
}

func TestHeartbeatPreventsElection(t *testing.T) {
	c := newCluster(t, 3)
	leaderIdx, term := waitForLeader(t, c.nodes)

	time.Sleep(1000 * time.Millisecond)

	gotLeader, gotTerm := waitForLeader(t, c.nodes)
	if gotLeader != leaderIdx || gotTerm != term {
		t.Fatalf("after heartbeats leader=(%d,%d), want (%d,%d)", gotLeader, gotTerm, leaderIdx, term)
	}
}

// ---------- 阶段 2：日志复制 / 提交 / 应用 ----------

func TestLeaderReplicatesAndCommits(t *testing.T) {
	c := newCluster(t, 3)
	leaderIdx, term := waitForLeader(t, c.nodes)
	leader := c.nodes[leaderIdx]

	for i, cmd := range []string{"x", "y", "z"} {
		idx, gotTerm, ok := leader.Start([]byte(cmd))
		if !ok || idx != i+1 || gotTerm != term {
			t.Fatalf("Start(%q) = (%d,%d,%v), want (%d,%d,true)", cmd, idx, gotTerm, ok, i+1, term)
		}
		for node := range c.nodes {
			waitApplies(t, c.applies[node], i+1, []string{cmd})
		}
	}
}

func TestNonLeaderCannotStart(t *testing.T) {
	c := newCluster(t, 3)
	leaderIdx, _ := waitForLeader(t, c.nodes)
	follower := c.nodes[(leaderIdx+1)%3]

	idx, _, ok := follower.Start([]byte("nope"))
	if ok || idx != -1 {
		t.Fatalf("follower Start = (%d,%v), want (-1,false)", idx, ok)
	}
}

func TestFollowerLogConflictOverwritten(t *testing.T) {
	c := newCluster(t, 3)
	leaderIdx, term := waitForLeader(t, c.nodes)
	leader := c.nodes[leaderIdx]
	fIdx := (leaderIdx + 1) % 3
	follower := c.nodes[fIdx]

	// 给 follower 注入一条未提交的冲突旧日志。
	follower.mu.Lock()
	follower.log = []LogEntry{{Term: 0}, {Term: 99, Command: []byte("stale")}}
	follower.mu.Unlock()

	idx, gotTerm, ok := leader.Start([]byte("real"))
	if !ok || idx != 1 || gotTerm != term {
		t.Fatalf("Start = (%d,%d,%v), want (1,%d,true)", idx, gotTerm, ok, term)
	}

	for node := range c.nodes {
		waitApplies(t, c.applies[node], 1, []string{"real"})
	}

	follower.mu.Lock()
	defer follower.mu.Unlock()
	if len(follower.log) != 2 || string(follower.log[1].Command) != "real" || follower.log[1].Term != term {
		t.Fatalf("follower log = %+v, want sentinel + real(term=%d)", follower.log, term)
	}
}

func TestIsolatedFollowerCatchesUp(t *testing.T) {
	c := newCluster(t, 3)
	leaderIdx, _ := waitForLeader(t, c.nodes)
	isolatedIdx := (leaderIdx + 1) % 3
	leader := c.nodes[leaderIdx]

	c.net.isolate(isolatedIdx)

	idx, _, ok := leader.Start([]byte("a"))
	if !ok || idx != 1 {
		t.Fatalf("Start = (%d,%v), want (1,true)", idx, ok)
	}
	for i := range c.nodes {
		if i == isolatedIdx {
			continue
		}
		waitApplies(t, c.applies[i], 1, []string{"a"})
	}
	select {
	case msg := <-c.applies[isolatedIdx]:
		t.Fatalf("isolated follower should not apply yet, got %+v", msg)
	case <-time.After(150 * time.Millisecond):
	}

	c.net.restore()
	waitApplies(t, c.applies[isolatedIdx], 1, []string{"a"})
}

func TestLeaderInMinorityCannotCommit(t *testing.T) {
	c := newCluster(t, 3)
	leaderIdx, _ := waitForLeader(t, c.nodes)
	leader := c.nodes[leaderIdx]

	c.net.isolate(leaderIdx)

	idx, _, ok := leader.Start([]byte("minority"))
	if !ok || idx != 1 {
		t.Fatalf("Start = (%d,%v), want (1,true)", idx, ok)
	}
	time.Sleep(300 * time.Millisecond)

	leader.mu.Lock()
	commit := leader.commitIndex
	leader.mu.Unlock()
	if commit != 0 {
		t.Fatalf("isolated leader commitIndex=%d, want 0", commit)
	}
	select {
	case msg := <-c.applies[leaderIdx]:
		t.Fatalf("isolated leader must not apply, got %+v", msg)
	default:
	}
}

func TestAdvanceCommitIndexOnlyCurrentTerm(t *testing.T) {
	rf := &Raft{
		me:          0,
		n:           3,
		state:       Leader,
		currentTerm: 2,
		log: []LogEntry{
			{Term: 0},
			{Term: 1, Command: []byte("old1")},
			{Term: 1, Command: []byte("old2")},
		},
		nextIndex:  make([]int, 3),
		matchIndex: []int{2, 2, 2},
	}

	// 旧任期的日志即使复制到多数派也不能直接提交。
	rf.advanceCommitIndexLocked()
	if rf.commitIndex != 0 {
		t.Fatalf("commitIndex=%d, want 0 (only old-term entries)", rf.commitIndex)
	}

	// 当前任期条目只在自己这里有，还不够多数派。
	rf.log = append(rf.log, LogEntry{Term: 2, Command: []byte("cur")})
	rf.matchIndex = []int{3, 2, 0}
	rf.advanceCommitIndexLocked()
	if rf.commitIndex != 0 {
		t.Fatalf("commitIndex=%d, want 0 (no majority for current term)", rf.commitIndex)
	}

	// 当前任期条目到多数派后可提交到该下标（顺带提交之前的条目）。
	rf.matchIndex = []int{3, 3, 0}
	rf.advanceCommitIndexLocked()
	if rf.commitIndex != 3 {
		t.Fatalf("commitIndex=%d, want 3", rf.commitIndex)
	}
}
