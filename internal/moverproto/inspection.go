package moverproto

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
)

// RuntimeInfo is emitted by the binary that actually ran, even on an offline node.
func RuntimeInfo() []byte {
	data, _ := json.Marshal(map[string]string{ProtocolLabel: ProtocolVersion, TransportLabel: TransportMTLS})
	return data
}

func ValidateRuntime(message string) error {
	var info map[string]string
	if err := json.Unmarshal([]byte(message), &info); err != nil {
		return fmt.Errorf("mover 未返回有效协议版本: %w", err)
	}
	return ValidateImage(info)
}

// Keep each gzip fragment below the CRI log line limit. A missing prefix,
// truncated final record or corrupt stream must never grant free-space credit.
const inventoryPrefix = "KM_INVENTORY:"
const inventoryChunk = 9 << 10

func WriteInventory(out io.Writer, summary any) error {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if err := json.NewEncoder(gz).Encode(summary); err != nil {
		return err
	}
	if err := gz.Close(); err != nil {
		return err
	}
	for i := 0; buf.Len() > 0; i++ {
		if _, err := fmt.Fprintf(out, "%s%d:%s\n", inventoryPrefix, i, base64.StdEncoding.EncodeToString(buf.Next(inventoryChunk))); err != nil {
			return err
		}
	}
	return nil
}

func ReadInventory(logs io.Reader) (string, error) {
	var compressed bytes.Buffer
	lines := bufio.NewScanner(logs)
	i := 0
	for lines.Scan() {
		line := lines.Text()
		if stamp, rest, ok := strings.Cut(line, " "); ok {
			if _, err := time.Parse(time.RFC3339Nano, stamp); err == nil {
				line = rest
			}
		}
		encoded, ok := strings.CutPrefix(line, fmt.Sprintf("%s%d:", inventoryPrefix, i))
		if !ok {
			return "", errors.New("卷清单日志不完整或顺序错误")
		}
		data, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			return "", err
		}
		compressed.Write(data)
		i++
	}
	if err := lines.Err(); err != nil {
		return "", err
	}
	gz, err := gzip.NewReader(&compressed)
	if err != nil {
		return "", err
	}
	defer gz.Close()
	var raw strings.Builder
	if _, err := io.Copy(&raw, gz); err != nil {
		return "", err
	}
	return raw.String(), nil
}
