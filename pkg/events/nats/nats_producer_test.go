package nats_producer

import "testing"

func TestEmptyURLDoesNotConnect(t *testing.T) {
 p:=NewNatsProducer(" ",false,nil,nil).(*natsProducer)
 if p.conn!=nil {t.Fatal("unexpected implicit broker connection")}
}
