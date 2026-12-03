package service

import "syscall"

func deviceOf(status *syscall.Stat_t) uint64 { return status.Dev }
