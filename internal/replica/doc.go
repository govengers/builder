// Package replica keeps a standby's data directory a copy of the leader's (design B166): the
// signed requests between the two, the leader's feed of what changed, and the standby's Follower,
// which copies each project's refs with git's own fetch and each ended log and file by path.
package replica
