# TODO

Defects and improvements seen on the way that belong to no open work package. Each line says where
it came from.

- CLI: treat git's `! [remote rejected]` for the run's ref as a refusal that cancels the run, instead of leaving it to the server's waiting deadline (review of W3, round 6).
- CLI: read the server's references and push in one remote-helper session; a push costs three HTTP requests today (review of W3, round 6).
- CLI: a 1008 close that arrives inside a fragmented message is retried instead of being final; classify close errors on all three read paths of `internal/follow` (review of W3, round 9).
- CI: the hot path cap is hit when runners queue and the image builds cold (558 s and 610 s against 540 s on two pull requests); give the image build a cache that survives between runs.
