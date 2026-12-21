package api

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
)

func TestMessageJSON(t *testing.T) {
	got, err := json.Marshal(toMessage(kafka.Message{
		Partition: 2, Offset: 7, Time: time.UnixMilli(1500),
		Key:     kafka.Data{Bytes: []byte{0xff, 0}, Size: 2},
		Value:   kafka.Data{Bytes: []byte("ab"), Text: true, Size: 9},
		Headers: []kafka.Header{{Key: "empty", Value: kafka.Data{Bytes: []byte{}, Text: true}}, {Key: "null"}},
	}))
	want := `{"partition":2,"offset":7,"timestamp":1500,"key":{"base64":"/wA=","size":2,"truncated":false},` +
		`"value":{"text":"ab","size":9,"truncated":true},"headers":[` +
		`{"key":"empty","value":{"text":"","size":0,"truncated":false}},{"key":"null","value":null}]}`
	if err != nil || string(got) != want {
		t.Errorf("got %s, %v", got, err)
	}
	if got, _ := json.Marshal(toMessage(kafka.Message{})); string(got) != `{"partition":0,"offset":0,"timestamp":-62135596800000,"key":null,"value":null,"headers":[]}` {
		t.Errorf("got %s", got)
	}
}
