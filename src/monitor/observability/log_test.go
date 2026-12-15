/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */
package observability

import (
	"context"
	"os"
	"strings"
	"testing"
)

func TestParseLevel(t *testing.T) {
	tests := []struct {
		input    string
		expected level
	}{
		{"debug", DebugLevel},
		{"DEBUG", DebugLevel},
		{"info", InfoLevel},
		{"INFO", InfoLevel},
		{"warn", WarnLevel},
		{"WARN", WarnLevel},
		{"error", ErrorLevel},
		{"ERROR", ErrorLevel},
		{"unknown", InfoLevel},
		{"", InfoLevel},
	}

	for _, tt := range tests {
		result := parseLevel(tt.input)
		if result != tt.expected {
			t.Errorf("parseLevel(%q) = %d, want %d", tt.input, result, tt.expected)
		}
	}
}

func TestFileLoggerUsesZap(t *testing.T) {
	path := t.TempDir() + "/monitor.log"
	NewFileLogger(path, "info")
	Info(context.Background(), "zap smoke test", 42)
	Debug(context.Background(), "debug should be filtered")
	if err := Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile() error = %v", err)
	}
	output := string(data)
	if !strings.Contains(output, "INFO") || !strings.Contains(output, "zap smoke test 42") {
		t.Fatalf("unexpected Zap output: %q", output)
	}
	if !strings.Contains(output, "log_test.go") {
		t.Fatalf("Zap caller does not point to the call site: %q", output)
	}
	if strings.Contains(output, "debug should be filtered") {
		t.Fatalf("debug message was not filtered: %q", output)
	}
}

func TestSetLogLevelPreservesLoggerAndRejectsInvalidUpdate(t *testing.T) {
	path := t.TempDir() + "/monitor.log"
	NewFileLogger(path, "info")
	defer Close()
	before := currentLogger()
	if err := SetLogLevel("warn"); err != nil {
		t.Fatal(err)
	}
	if err := SetLogLevel("invalid"); err == nil {
		t.Fatal("accepted an invalid level")
	}
	if before != currentLogger() {
		t.Fatal("replaced the active logger")
	}
	Info(context.Background(), "hidden after configuration")
	Warn(context.Background(), "visible after configuration")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if output := string(data); strings.Contains(output, "hidden after configuration") ||
		!strings.Contains(output, "visible after configuration") {
		t.Fatalf("unexpected log output: %s", output)
	}
}
