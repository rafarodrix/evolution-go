// Package connection owns the process-local lifetime of WhatsApp clients.
package connection

import (
	"context"
	"sync"

	"go.mau.fi/whatsmeow"
)

type Registry struct {
	mu sync.RWMutex
	sessions map[string]*Session
	operations map[string]bool
	devices map[string]*Session
	closing bool
}

type Session struct {
	mu sync.RWMutex
	client *whatsmeow.Client
	metadata any
	ctx context.Context
	cancel context.CancelFunc
	shutdown bool
	done chan struct{}
	stopped bool
	workers sync.WaitGroup
}

func NewRegistry() *Registry {
	return &Registry{sessions: make(map[string]*Session), operations: make(map[string]bool), devices: make(map[string]*Session)}
}

// TryOperation serializes explicit lifecycle operations per instance.
func (r *Registry) TryOperation(id string) (func(), bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closing || r.operations[id] { return nil, false }
	r.operations[id] = true
	var once sync.Once
	return func() { once.Do(func() { r.mu.Lock(); delete(r.operations,id); r.mu.Unlock() }) }, true
}

// Reserve establishes ownership before launching a connection goroutine.
func (r *Registry) Reserve(id string) (*Session,bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _,exists:=r.sessions[id]; r.closing || exists { return nil,false }
	ctx,cancel:=context.WithCancel(context.Background())
	s:=&Session{ctx:ctx,cancel:cancel,done:make(chan struct{})}
	r.sessions[id]=s
	return s,true
}

func (r *Registry) Current(id string) *Session {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.sessions[id]
}

func (r *Registry) Client(id string) *whatsmeow.Client {
	if s:=r.Current(id); s!=nil { return s.Client() }
	return nil
}

func (s *Session) Client() *whatsmeow.Client {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.stopped { return nil }
	return s.client
}

func (s *Session) Publish(c *whatsmeow.Client, metadata any) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped { return false }
	s.client=c
	s.metadata=metadata
	return true
}

func (s *Session) Metadata() any {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.stopped { return nil }
	return s.metadata
}

func (s *Session) Stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.stopped { s.stopped=true; s.cancel() }
}

func (s *Session) Context() context.Context { return s.ctx }
func (s *Session) Stopping() <-chan struct{} { return s.ctx.Done() }
func (s *Session) ShutdownRequested() bool { s.mu.RLock(); defer s.mu.RUnlock(); return s.shutdown }
func (s *Session) Done() <-chan struct{} { return s.done }

// Enter registers a worker before shutdown can begin.
func (s *Session) Enter() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped { return false }
	s.workers.Add(1)
	return true
}

func (s *Session) Leave() { s.workers.Done() }
func (s *Session) WaitWorkers() { s.workers.Wait() }

// Finish is called only by the session owner after all cleanup.
func (r *Registry) Finish(id string, s *Session) {
	s.Stop()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sessions[id]==s {
		delete(r.sessions,id)
		for key, owner := range r.devices { if owner == s { delete(r.devices,key) } }
		close(s.done)
	}
}

// StopAndWait never removes a session early. A timeout preserves ownership.
func (r *Registry) StopAndWait(ctx context.Context,id string) error {
	s:=r.Current(id)
	if s==nil { return nil }
	s.Stop()
	select {
	case <-s.Done(): return nil
	case <-ctx.Done(): return ctx.Err()
	}
}


// Shutdown stops admission and cancels all sessions before waiting for any one.
func (r *Registry) Shutdown(ctx context.Context) error {
	r.mu.Lock()
	r.closing=true
	sessions:=make([]*Session,0,len(r.sessions))
	for _,s:=range r.sessions {
		s.mu.Lock()
		if !s.stopped { s.shutdown=true; s.stopped=true; s.cancel() }
		s.mu.Unlock()
		sessions=append(sessions,s)
	}
	r.mu.Unlock()
	for _,s:=range sessions {
		select { case <-s.Done(): case <-ctx.Done(): return ctx.Err() }
	}
	return nil
}

type Stats struct {
	Starting int
	Published int
	Stopping int
}

// Stats intentionally exposes no identifiers or credentials.
func (r *Registry) Stats() Stats {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out Stats
	for _,s:=range r.sessions {
		s.mu.RLock()
		switch { case s.stopped: out.Stopping++; case s.client!=nil: out.Published++; default: out.Starting++ }
		s.mu.RUnlock()
	}
	return out
}

 // ClaimDevice prevents two local sessions from opening the same exact companion JID.
func (r *Registry) ClaimDevice(id string, s *Session, jid string) bool {
	if jid == "" { return false }
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closing || r.sessions[id] != s || s.Context().Err() != nil { return false }
	if owner := r.devices[jid]; owner != nil && owner != s { return false }
	r.devices[jid] = s
	return true
}
