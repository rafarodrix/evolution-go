package send_service

import (
	"fmt"
	"strings"
)

func validateInteractiveButtons(data *ButtonStruct) error {
	if data==nil || len(data.Buttons)==0 { return fmt.Errorf("at least one button is required") }
	seen:=map[string]bool{}
	for _,button:=range data.Buttons {
		switch button.Type {
		case "reply":
			if strings.TrimSpace(button.Id)=="" || strings.TrimSpace(button.DisplayText)=="" { return fmt.Errorf("reply requires id and display text") }
			if seen[button.Id] { return fmt.Errorf("duplicate reply id") }
			seen[button.Id]=true
		case "copy","url","call","pix":
		default: return fmt.Errorf("unsupported button type")
		}
	}
	return nil
}

// Preserve explicit identifiers. Assign deterministic unique IDs across sections.
func interactiveListIDs(data *ListStruct)([][]string,error) {
	if data==nil || len(data.Sections)==0 { return nil,fmt.Errorf("at least one list section is required") }
	seen:=map[string]bool{}
	for _,section:=range data.Sections {
		if len(section.Rows)==0 { return nil,fmt.Errorf("empty list section") }
		for _,row:=range section.Rows {
			if row.RowId=="" { continue }
			if strings.TrimSpace(row.RowId)=="" || seen[row.RowId] { return nil,fmt.Errorf("invalid or duplicate list row id") }
			seen[row.RowId]=true
		}
	}
	result:=make([][]string,len(data.Sections))
	for i,section:=range data.Sections {
		result[i]=make([]string,len(section.Rows))
		for j,row:=range section.Rows {
			id:=row.RowId
			if id=="" {
				id=fmt.Sprintf("row_%d_%d",i,j)
				for seen[id] { id+="_" }
				seen[id]=true
			}
			result[i][j]=id
		}
	}
	return result,nil
}
