package dispatcher

// networkChanged invalidates the old route observations and wakes the event
// pump. The account, pending outbox, trust store and device keys survive.
func (d *Dispatcher) networkChanged() {
	d.mu.Lock()
	for _, tr := range [...]any{d.tr, d.subTr} {
		if routes, ok := tr.(*ladder); ok {
			routes.ResetRoutes()
		}
	}
	d.targetGen++
	if d.subCancel != nil {
		d.subCancel()
		d.subCancel = nil
	}
	d.mu.Unlock()
	if d.guard != nil {
		d.guard.mu.Lock()
		old := d.guard.narrowedLocked()
		d.guard.mu.Unlock()
		for _, conn := range old {
			_ = conn.Close()
		}
	}
	d.interruptSessions()
}
