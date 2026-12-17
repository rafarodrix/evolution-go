package send_service

import "testing"

func TestInteractiveListIDs(t *testing.T) {
	data:=&ListStruct{Sections:[]Section{{Rows:[]Row{{RowId:"row_1_0"},{}}},{Rows:[]Row{{}}}}}
	ids,err:=interactiveListIDs(data)
	if err!=nil { t.Fatal(err) }
	if ids[0][0]!="row_1_0" || ids[1][0]==ids[0][0] || ids[0][1]==ids[1][0] { t.Fatal(ids) }
	data.Sections[1].Rows[0].RowId="row_1_0"
	if _,err:=interactiveListIDs(data);err==nil { t.Fatal("duplicate accepted") }
}

func TestInteractiveButtonIDs(t *testing.T) {
	data:=&ButtonStruct{Buttons:[]Button{{Type:"reply",Id:"yes",DisplayText:"Sim"},{Type:"reply",Id:"yes",DisplayText:"Não"}}}
	if err:=validateInteractiveButtons(data);err==nil { t.Fatal("duplicate accepted") }
	data.Buttons[1].Id="no"
	if err:=validateInteractiveButtons(data);err!=nil { t.Fatal(err) }
	data.Buttons[1].Type="unknown"
	if err:=validateInteractiveButtons(data);err==nil { t.Fatal("unknown accepted") }
}
