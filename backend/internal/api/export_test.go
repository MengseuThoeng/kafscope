package api

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
)

func text(s string) kafka.Data { return kafka.Data{Bytes: []byte(s), Text: true, Size: len(s)} }

func TestExportFormats(t *testing.T) {
	at := time.UnixMilli(1500)
	messages := []kafka.Message{
		{Partition: 1, Offset: 7, Time: at, Key: text("42"), Value: text(`{"id": 9007199254740993, "html": "<b>"}`), Headers: []kafka.Header{
			{Key: "source", Value: text("web")}, {Key: "bin", Value: kafka.Data{Bytes: []byte{0xff}}}, {Key: "none"},
		}},
		{Offset: 8, Time: at, Key: kafka.Data{Bytes: []byte{0xff, 0}}},
		{Offset: 9, Time: at, Value: text("=1+1,\n\"សួស្តី\"")},
		{Offset: 10, Time: at, Key: text("-5"), Value: text("[not json")},
	}
	var out bytes.Buffer
	if err := writeExportJSON(&out, messages); err != nil {
		t.Fatal(err)
	}
	if !json.Valid(out.Bytes()) {
		t.Fatalf("not JSON: %s", out.String())
	}
	for _, want := range []string{
		`{"partition":1,"offset":7,"timestamp":"1970-01-01T00:00:01.500Z","key":"42","value":{"id":9007199254740993,"html":"<b>"},` +
			`"headers":[{"key":"source","value":"web"},{"key":"bin","value":null,"valueBase64":"/w=="},{"key":"none","value":null}]}`,
		`"key":null,"keyBase64":"/wA=","value":null,"headers":[]`,
		`"value":"[not json"`,
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("missing %s in\n%s", want, out.String())
		}
	}
	out.Reset()
	if err := writeExportJSON(&out, nil); err != nil || out.String() != "[]\n" {
		t.Errorf("got %q, %v", out.String(), err)
	}

	out.Reset()
	if err := writeExportCSV(&out, messages); err != nil {
		t.Fatal(err)
	}
	raw, ok := strings.CutPrefix(out.String(), "\ufeff")
	rows, err := csv.NewReader(strings.NewReader(raw)).ReadAll()
	if !ok || err != nil || len(rows) != 5 {
		t.Fatalf("got %q, %v", out.String(), err)
	}
	if rows[1][2] != "1970-01-01T00:00:01.500Z" || !strings.HasPrefix(rows[1][5], `[{"key":"source","value":"web"}`) {
		t.Errorf("got %q", rows[1])
	}
	if rows[2][3] != "base64:/wA=" || rows[3][4] != "'=1+1,\n\"សួស្តី\"" || rows[4][3] != "-5" {
		t.Errorf("got %q", rows)
	}
}
