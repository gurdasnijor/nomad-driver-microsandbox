package microsandbox

import "sync"

// taskStore maps Nomad task IDs to live driver handles. It is the in-memory
// source of truth for tasks this plugin process is currently tracking; it is
// rebuilt from persisted TaskState on RecoverTask after an agent restart.
type taskStore struct {
	store map[string]*taskHandle
	lock  sync.RWMutex
}

func newTaskStore() *taskStore {
	return &taskStore{store: map[string]*taskHandle{}}
}

func (ts *taskStore) Set(id string, handle *taskHandle) {
	ts.lock.Lock()
	defer ts.lock.Unlock()
	ts.store[id] = handle
}

func (ts *taskStore) Get(id string) (*taskHandle, bool) {
	ts.lock.RLock()
	defer ts.lock.RUnlock()
	t, ok := ts.store[id]
	return t, ok
}

func (ts *taskStore) Delete(id string) {
	ts.lock.Lock()
	defer ts.lock.Unlock()
	delete(ts.store, id)
}

// SandboxNames returns the set of sandbox names currently tracked, used by the
// orphan reconciler to tell live tasks apart from reapable sandboxes.
func (ts *taskStore) SandboxNames() map[string]bool {
	ts.lock.RLock()
	defer ts.lock.RUnlock()
	names := make(map[string]bool, len(ts.store))
	for _, h := range ts.store {
		names[h.sandboxName] = true
	}
	return names
}
