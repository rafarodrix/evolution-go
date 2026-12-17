package whatsmeow_service

import (
	"context"
	"errors"
	"io"
	"math/rand"
	"net"
	"strings"
	"sync"
	"time"
)

type reconnectBudget struct {
	mu sync.Mutex
	failures int
}

func (b *reconnectBudget) reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failures = 0
}

// Unknown and authentication errors fail closed. The native transport already
// applies its own linear delay; this hook adds capped jitter and a retry budget.
func transientReconnectError(err error) bool {
	if err == nil || errors.Is(err,context.Canceled) { return false }
	msg:=strings.ToLower(err.Error())
	for _,word:=range []string{"authentication failed","unauthorized","forbidden","proxy authentication","certificate","device deleted","logged out","401","403","407"} {
		if strings.Contains(msg,word) { return false }
	}
	var n net.Error
	return errors.Is(err,io.EOF) || errors.Is(err,io.ErrUnexpectedEOF) || errors.Is(err,context.DeadlineExceeded) || (errors.As(err,&n) && n.Timeout())
}

func (b *reconnectBudget) allow(ctx context.Context,err error) bool {
	if ctx.Err()!=nil || !transientReconnectError(err) { return false }
	b.mu.Lock()
	b.failures++
	n:=b.failures
	b.mu.Unlock()
	if n>=6 { return false }
	delay:=time.Duration(1<<uint(n-1))*time.Second
	delay+=time.Duration(rand.Int63n(int64(delay/2)+1))
	timer:=time.NewTimer(delay)
	defer timer.Stop()
	select { case <-ctx.Done(): return false; case <-timer.C: return true }
}
