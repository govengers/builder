#include "textflag.h"

// noopSignalHandler is the handler the runner gives the signals Go's runtime leaves at their
// default (sigaction_linux.go): it returns at once, to the restorer in the link register. It runs
// on the thread's signal stack (SA_ONSTACK), touches no Go state and needs no g.
TEXT noopSignalHandler<>(SB),NOSPLIT|NOFRAME,$0-0
	RET

// signalReturn is the handler's restorer (SA_RESTORER): rt_sigreturn.
TEXT signalReturn<>(SB),NOSPLIT|NOFRAME,$0-0
	MOVD	$139, R8 // SYS_rt_sigreturn
	SVC

GLOBL ·noopSignalHandlerAddress(SB), RODATA, $8
DATA ·noopSignalHandlerAddress(SB)/8, $noopSignalHandler<>(SB)
GLOBL ·signalReturnAddress(SB), RODATA, $8
DATA ·signalReturnAddress(SB)/8, $signalReturn<>(SB)
