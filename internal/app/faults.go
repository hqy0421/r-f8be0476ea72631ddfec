package app

import "sync"

type Faults struct {
	mu     sync.RWMutex
	values map[string]bool
}

func NewFaults() *Faults                   { return &Faults{values: make(map[string]bool)} }
func (f *Faults) Enabled(name string) bool { f.mu.RLock(); defer f.mu.RUnlock(); return f.values[name] }
func (f *Faults) Replace(values map[string]bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.values = make(map[string]bool, len(values))
	for name, value := range values {
		if value {
			f.values[name] = true
		}
	}
}
func (f *Faults) Snapshot() map[string]bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	out := make(map[string]bool, len(f.values))
	for name, value := range f.values {
		out[name] = value
	}
	return out
}
