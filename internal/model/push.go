package model

// PushAgain ends the sentences by which the server refuses a push that the same push can get
// past later: a server with standbys that could not take it now. The words are a contract of the
// server with the CLI: the CLI tries a push again that a "builder: " line with them refused, and
// takes every other such line as final (B66).
const PushAgain = ", push it again"
