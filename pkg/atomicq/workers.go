package atomicq

type WorkItem[R, C any] struct {
	item   Dispatchable[R, C]
	resCtx ResourceContext[R]
	out    chan C
}
