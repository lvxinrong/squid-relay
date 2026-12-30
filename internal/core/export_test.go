package core

// Only tests need to hold the single consumer at a precise FIFO boundary.
func (e *Engine) EnqueueTest(f func()) error { return e.enqueue(e.link, f) }
