#include "textflag.h"

// noopSignalHandler is the handler the runner gives the signals Go's runtime leaves at their
// default (sigaction_linux.go): it returns at once. It runs on the thread's signal stack
// (SA_ONSTACK), touches no Go state and needs no g.
TEXT noopSignalHandler<>(SB),NOSPLIT,$0-0
	RET

// signalReturn is the handler's restorer: rt_sigreturn, which x86-64 requires the caller of
// rt_sigaction to supply (SA_RESTORER).
TEXT signalReturn<>(SB),NOSPLIT,$0-0
	MOVQ	$15, AX // SYS_rt_sigreturn
	SYSCALL
	INT	$3 // not reached

GLOBL ·noopSignalHandlerAddress(SB), RODATA, $8
DATA ·noopSignalHandlerAddress(SB)/8, $noopSignalHandler<>(SB)
GLOBL ·signalReturnAddress(SB), RODATA, $8
DATA ·signalReturnAddress(SB)/8, $signalReturn<>(SB)
