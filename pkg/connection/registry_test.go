package connection

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
)

func TestConcurrentReserveOnlyOneOwner(t *testing.T) {
	r:=NewRegistry()
	var wins atomic.Int32
	var wg sync.WaitGroup
	for n:=0;n<100;n++ {
		wg.Add(1)
		go func(){ defer wg.Done(); if _,ok:=r.Reserve("same");ok { wins.Add(1) } }()
	}
	wg.Wait()
	if wins.Load()!=1 { t.Fatalf("owners: %d",wins.Load()) }
	if _,ok:=r.Reserve("other");!ok { t.Fatal("independent instance blocked") }
}

func TestStopBroadcastAndWait(t *testing.T) {
	r:=NewRegistry()
	s,_:=r.Reserve("a")
	c:=&whatsmeow.Client{}
	if !s.Publish(c,"metadata") || r.Client("a")!=c { t.Fatal("publication failed") }
	var exits atomic.Int32
	for n:=0;n<8;n++ {
		if !s.Enter() { t.Fatal("worker rejected") }
		go func(){ defer s.Leave(); <-s.Stopping(); exits.Add(1) }()
	}
	s.Stop()
	s.Stop()
	s.WaitWorkers()
	if exits.Load()!=8 || s.Enter() || r.Client("a")!=nil || s.Publish(c,nil) { t.Fatal("stopped session still active") }
	if _,ok:=r.Reserve("a");ok { t.Fatal("cleanup not finished") }
	r.Finish("a",s)
	select { case <-s.Done(): default: t.Fatal("completion not signaled") }
	next,ok:=r.Reserve("a")
	if !ok { t.Fatal("new generation rejected") }
	r.Finish("a",s)
	if r.Current("a")!=next { t.Fatal("stale generation removed replacement") }
}

func TestStopTimeoutPreservesOwnership(t *testing.T) {
	r:=NewRegistry()
	s,_:=r.Reserve("a")
	ctx,cancel:=context.WithCancel(context.Background())
	cancel()
	if err:=r.StopAndWait(ctx,"a");err==nil { t.Fatal("expected timeout") }
	if r.Current("a")!=s { t.Fatal("owner removed before cleanup") }
	r.Finish("a",s)
	ctx2,cancel2:=context.WithTimeout(context.Background(),time.Second)
	defer cancel2()
	if err:=r.StopAndWait(ctx2,"a");err!=nil { t.Fatal(err) }
}

func TestOperationsArePerInstance(t *testing.T) {
	r:=NewRegistry()
	release,ok:=r.TryOperation("a")
	if !ok { t.Fatal("first operation rejected") }
	if _,ok:=r.TryOperation("a");ok { t.Fatal("concurrent operation accepted") }
	other,ok:=r.TryOperation("b")
	if !ok { t.Fatal("independent operation rejected") }
	other()
	release()
	again,ok:=r.TryOperation("a")
	if !ok { t.Fatal("operation not released") }
	again()
}


func TestShutdownCancelsAllAndRejectsAdmission(t *testing.T) {
	r:=NewRegistry()
	a,_:=r.Reserve("a")
	b,_:=r.Reserve("b")
	done:=make(chan error,1)
	go func(){ ctx,cancel:=context.WithTimeout(context.Background(),time.Second);defer cancel();done<-r.Shutdown(ctx) }()
	for _,s:=range []*Session{a,b} {
		select { case <-s.Context().Done(): case <-time.After(time.Second): t.Fatal("session not canceled") }
		if !s.ShutdownRequested(){t.Fatal("shutdown reason missing")}
	}
	if _,ok:=r.Reserve("c");ok {t.Fatal("admitted during shutdown")}
	if _,ok:=r.TryOperation("c");ok {t.Fatal("operation admitted during shutdown")}
	if stats:=r.Stats();stats.Stopping!=2 {t.Fatalf("unexpected stats: %+v",stats)}
	r.Finish("a",a);r.Finish("b",b)
	if err:=<-done;err!=nil {t.Fatal(err)}
}

func TestDeviceOwnership(t *testing.T) {
 r:=NewRegistry()
 a,_:=r.Reserve("a")
 b,_:=r.Reserve("b")
 if !r.ClaimDevice("a",a,"device") || r.ClaimDevice("b",b,"device") {t.Fatal("duplicate owner")}
 a.Stop()
 if r.ClaimDevice("b",b,"device") {t.Fatal("released before cleanup")}
 r.Finish("a",a)
 if !r.ClaimDevice("b",b,"device") || r.ClaimDevice("a",a,"device") {t.Fatal("ownership transfer failed")}
}
