package poll_handler

import (
	"context"
	"net/http/httptest"
	"testing"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	poll_service "github.com/evolution-foundation/evolution-go/pkg/poll/service"
	"github.com/gin-gonic/gin"
)

type operationReader struct {
	poll_service.PollService
	instance string
	op *poll_service.PollOperation
}

func (s *operationReader) GetPollOperation(_ context.Context, instance,key string)(*poll_service.PollOperation,error) {
	s.instance=instance
	return s.op,nil
}

func TestGetPollOperationScopeAndStatus(t *testing.T) {
	for _,tc:=range []struct{state string;status int}{{"accepted",200},{"dispatching",202},{"",404}} {
		reader:=&operationReader{}
		if tc.state!="" { reader.op=&poll_service.PollOperation{State:tc.state} }
		h:=NewPollHandler(reader,nil)
		rec:=httptest.NewRecorder()
		c,_:=gin.CreateTestContext(rec)
		c.Request=httptest.NewRequest("GET","/polls/operations?idempotencyKey=event-1&instanceId=other",nil)
		c.Set("instance",&instance_model.Instance{Id:"authenticated"})
		h.GetPollOperation(c)
		if rec.Code!=tc.status || reader.instance!="authenticated" { t.Fatalf("status=%d scope=%q",rec.Code,reader.instance) }
	}
}
