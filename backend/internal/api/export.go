package api

import (
	"bufio"
	"encoding/base64"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
	"github.com/MengseuThoeng/kafscope/backend/internal/service"
)

const exportTime = "2006-01-02T15:04:05.000Z"

// exportMessage is one message in a JSON export. Binary data is in the Base64
// fields instead.
type exportMessage struct {
	Partition   int32          `json:"partition"`
	Offset      int64          `json:"offset"`
	Timestamp   string         `json:"timestamp"`
	Key         any            `json:"key"`
	KeyBase64   []byte         `json:"keyBase64,omitempty"`
	Value       any            `json:"value"`
	ValueBase64 []byte         `json:"valueBase64,omitempty"`
	Headers     []exportHeader `json:"headers"`
}

type exportHeader struct {
	Key         string  `json:"key"`
	Value       *string `json:"value"`
	ValueBase64 []byte  `json:"valueBase64,omitempty"`
}

// exportValue returns JSON objects and lists as they are, so that they are easy
// to work with. Everything else stays text: 42 and "42" could not be told apart.
func exportValue(d kafka.Data) (value any, binary []byte) {
	d = readable(d)
	switch {
	case d.Bytes == nil:
		return nil, nil
	case !d.Text:
		return nil, d.Bytes
	}
	if text := strings.TrimSpace(string(d.Bytes)); text != "" && (text[0] == '{' || text[0] == '[') && json.Valid(d.Bytes) {
		return json.RawMessage(d.Bytes), nil
	}
	return string(d.Bytes), nil
}

// readable replaces data that has a schema with its decoded form.
func readable(d kafka.Data) kafka.Data {
	if d.Decoded != nil && d.Decoded.Problem == "" {
		return kafka.Data{Bytes: d.Decoded.Text, Text: true, Size: d.Decoded.Size}
	}
	return d
}

func exportHeaders(m kafka.Message) []exportHeader {
	out := make([]exportHeader, len(m.Headers))
	for i, h := range m.Headers {
		out[i].Key = h.Key
		if text := string(h.Value.Bytes); h.Value.Bytes != nil && h.Value.Text {
			out[i].Value = &text
		} else {
			out[i].ValueBase64 = h.Value.Bytes
		}
	}
	return out
}

func writeExportJSON(w io.Writer, messages []kafka.Message) error {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	between := "[\n"
	for _, m := range messages {
		if _, err := io.WriteString(w, between); err != nil {
			return err
		}
		between = ","
		out := exportMessage{
			Partition: m.Partition, Offset: m.Offset, Timestamp: m.Time.UTC().Format(exportTime), Headers: exportHeaders(m),
		}
		out.Key, out.KeyBase64 = exportValue(m.Key)
		out.Value, out.ValueBase64 = exportValue(m.Value)
		if err := enc.Encode(out); err != nil {
			return err
		}
	}
	if len(messages) == 0 {
		_, err := io.WriteString(w, "[]\n")
		return err
	}
	_, err := io.WriteString(w, "]\n")
	return err
}

func writeExportCSV(w io.Writer, messages []kafka.Message) error {
	// Without this mark Excel shows anything but English letters wrong.
	if _, err := io.WriteString(w, "\ufeff"); err != nil {
		return err
	}
	out := csv.NewWriter(w)
	_ = out.Write([]string{"partition", "offset", "timestamp", "key", "value", "headers"})
	for _, m := range messages {
		headers := ""
		if len(m.Headers) > 0 {
			raw, err := json.Marshal(exportHeaders(m))
			if err != nil {
				return err
			}
			headers = string(raw)
		}
		_ = out.Write([]string{
			strconv.Itoa(int(m.Partition)), strconv.FormatInt(m.Offset, 10), m.Time.UTC().Format(exportTime),
			csvCell(m.Key), csvCell(m.Value), headers,
		})
	}
	out.Flush()
	return out.Error()
}

// csvCell writes binary data as base64:... . Anyone who can write to a topic
// decides what is in here, and spreadsheets run cells that start like a
// formula, so those get a ' in front.
func csvCell(d kafka.Data) string {
	d = readable(d)
	if d.Bytes != nil && !d.Text {
		return "base64:" + base64.StdEncoding.EncodeToString(d.Bytes)
	}
	text := string(d.Bytes)
	if text != "" && strings.ContainsRune("=+-@\t\r", rune(text[0])) {
		if _, err := strconv.ParseFloat(text, 64); err != nil {
			return "'" + text
		}
	}
	return text
}

var notFileName = regexp.MustCompile(`[^A-Za-z0-9._-]+`)

// GET .../messages/export takes the parameters of the message list and format,
// json or csv. The Kafscope- headers say how much was read and why it stopped.
func exportRoutes(r chi.Router, s *service.Messages) {
	r.Get("/{id}/topics/{topic}/messages/export", func(w http.ResponseWriter, r *http.Request) {
		params, topic := r.URL.Query(), chi.URLParam(r, "topic")
		format := params.Get("format")
		write, contentType := writeExportJSON, "application/json; charset=utf-8"
		switch format {
		case "json":
		case "csv":
			write, contentType = writeExportCSV, "text/csv; charset=utf-8"
		default:
			fail(w, r, &service.Error{Code: service.CodeInvalid, Field: "format", Message: "Use json or csv."})
			return
		}
		q, err := messageQuery(params)
		if err != nil {
			fail(w, r, err)
			return
		}
		err = s.Export(r.Context(), chi.URLParam(r, "id"), topic, q, func(found kafka.BrowseResult) {
			name := notFileName.ReplaceAllString(topic, "_") + time.Now().UTC().Format("-20060102-150405.") + format
			h := w.Header()
			h.Set("Content-Type", contentType)
			h.Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", name))
			h.Set("Cache-Control", "no-store")
			h.Set("Kafscope-Messages", strconv.Itoa(len(found.Messages)))
			h.Set("Kafscope-Scanned", strconv.Itoa(found.Scanned))
			h.Set("Kafscope-Stopped", string(found.Stopped))
			h.Set("Kafscope-Unavailable", strconv.Itoa(len(found.Unavailable)))
			out := bufio.NewWriter(w)
			err := write(out, found.Messages)
			if err == nil {
				err = out.Flush()
			}
			if err != nil && r.Context().Err() == nil {
				slog.Error("export failed", "topic", topic, "error", err)
				// Too late for an error message, so break the download off.
				panic(http.ErrAbortHandler)
			}
		})
		if err != nil {
			fail(w, r, err)
		}
	})
}
