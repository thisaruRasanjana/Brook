package broker

import "sync"

type topicPartition struct {
	topic     string
	partition int32
}

type fetchWaiter struct {
	keys     []topicPartition
	notifyCh chan struct{}
}

// purgatory manages delayed fetch watchers keyed by (topic, partition).
type purgatory struct {
	mu       sync.Mutex
	watchers map[topicPartition]map[*fetchWaiter]struct{}
	closed   bool
	closedCh chan struct{}
}

func newPurgatory() *purgatory {
	return &purgatory{
		watchers: make(map[topicPartition]map[*fetchWaiter]struct{}),
		closedCh: make(chan struct{}),
	}
}

func (p *purgatory) register(keys []topicPartition) (*fetchWaiter, bool) {
	w := &fetchWaiter{
		keys:     keys,
		notifyCh: make(chan struct{}, 1),
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, false
	}
	for _, k := range keys {
		set := p.watchers[k]
		if set == nil {
			set = make(map[*fetchWaiter]struct{})
			p.watchers[k] = set
		}
		set[w] = struct{}{}
	}
	return w, true
}

func (p *purgatory) unregister(w *fetchWaiter) {
	if w == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, k := range w.keys {
		set := p.watchers[k]
		if set == nil {
			continue
		}
		delete(set, w)
		if len(set) == 0 {
			delete(p.watchers, k)
		}
	}
}

func (p *purgatory) notify(k topicPartition) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	for w := range p.watchers[k] {
		select {
		case w.notifyCh <- struct{}{}:
		default:
		}
	}
}

func (p *purgatory) close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	close(p.closedCh)
	p.watchers = nil
	p.mu.Unlock()
}
