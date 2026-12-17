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
}

type Session struct {
	mu sync.RWMutex
	client *whatsmeow.Client
	metadata any
	stop chan struct{}
	done chan struct{}
	stopped bool
	workers sync.WaitGroup
}

func NewRegistry() *Registry {
	return &Registry{sessions: make(map[string]*Session), operations: make(map[string]bool)}
}

// TryOperation serializes explicit lifecycle operations per instance.
func (r *Registry) TryOperation(id string) (func(), bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.operations[id] { return nil, false }
	r.operations[id] = true
	return func() { r.mu.Lock(); delete(r.operations,id); r.mu.Unlock() }, true
}

// Reserve establishes ownership before launching a connection goroutine.
func (r *Registry) Reserve(id string) (*Session,bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _,exists:=r.sessions[id]; exists { return nil,false }
	s:=&Session{stop:make(chan struct{}),done:make(chan struct{})}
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
	if !s.stopped { s.stopped=true; close(s.stop) }
}

func (s *Session) Stopping() <-chan struct{} { return s.stop }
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
