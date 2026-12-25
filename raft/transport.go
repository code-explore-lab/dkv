package raft

// type Transport interface {
// 	RequestVote(to int, args *VoteReq) (*VoteReply, error)
// 	AppendEntries(to int, args *ApEntriesReq) (*ApEntriesReply, error)
// }

type Transport interface {
	RequestVote(to int, args *RequestVoteArgs) (*RequestVoteReply, error)
	AppendEntries(to int, args *AppendEntriesArgs) (*AppendEntriesReply, error)
}
