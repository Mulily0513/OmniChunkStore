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
	"fmt"
	"io"
	"os"
	"strings"
	"sync"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

type level int

// Error level.
const (
	ErrorLevel level = 0 // Errors should be properly handled
	WarnLevel  level = 1 // Errors could be ignored; messages might need noticed
	InfoLevel  level = 2 // Informational messages
	DebugLevel level = 3 // Debug only.
)

func parseLevel(levelString string) level {
	switch strings.ToLower(levelString) {
	case "debug":
		return DebugLevel
	case "info":
		return InfoLevel
	case "warn":
		return WarnLevel
	case "error":
		return ErrorLevel
	default:
		return InfoLevel
	}
}

// Logger Wrapper.
type Logger struct {
	out       io.WriteCloser
	logger    *zap.Logger
	threshold zap.AtomicLevel
}

var logger *Logger

var loggerMu sync.RWMutex

// NewFileLogger create a new file logger.
func NewFileLogger(path string, logLevel string) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0666)
	if err != nil {
		panic("Failed to open log file " + path)
	}

	encoderConfig := zapcore.EncoderConfig{
		TimeKey:        "time",
		LevelKey:       "level",
		NameKey:        "logger",
		CallerKey:      "caller",
		MessageKey:     "msg",
		EncodeLevel:    zapcore.CapitalLevelEncoder,
		EncodeTime:     zapcore.ISO8601TimeEncoder,
		EncodeDuration: zapcore.StringDurationEncoder,
		EncodeCaller:   zapcore.ShortCallerEncoder,
	}

	threshold := zap.NewAtomicLevelAt(toZapLevel(parseLevel(logLevel)))
	core := zapcore.NewCore(
		zapcore.NewConsoleEncoder(encoderConfig),
		zapcore.AddSync(f),
		threshold,
	)
	baseLogger := zap.New(
		core,
		zap.AddCaller(),
		// Skip the variadic wrapper and the internal log helper so the
		// caller points at the original monitor call site.
		zap.AddCallerSkip(2),
		// Do not emit stack traces for ordinary error entries. Zap v1.24
		// does not provide zap.WithoutStacktrace; setting the threshold above
		// Fatal keeps the existing monitor behavior on this pinned version.
		zap.AddStacktrace(zapcore.FatalLevel+1),
	)

	loggerMu.Lock()
	oldLogger := logger
	logger = &Logger{
		out:       f,
		logger:    baseLogger,
		threshold: threshold,
	}
	loggerMu.Unlock()

	if oldLogger != nil {
		_ = oldLogger.close()
	}
}

// SetLogLevel changes the active logger's atomic threshold in place.
func SetLogLevel(value string) error {
	switch value {
	case "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("unsupported Monitor log level %q", value)
	}
	l := currentLogger()
	if l == nil {
		return fmt.Errorf("Monitor logger is not initialized")
	}
	l.threshold.SetLevel(toZapLevel(parseLevel(value)))
	return nil
}

func toZapLevel(logLevel level) zapcore.Level {
	switch logLevel {
	case DebugLevel:
		return zap.DebugLevel
	case WarnLevel:
		return zap.WarnLevel
	case ErrorLevel:
		return zap.ErrorLevel
	default:
		return zap.InfoLevel
	}
}

// Debug for debugging only and should not be enabled in field. It may generate a lot of log.
func Debug(ctx context.Context, args ...interface{}) {
	if l := currentLogger(); l != nil {
		l.log(ctx, zap.DebugLevel, args...)
	}
}

// Info for lowest level trace.
func Info(ctx context.Context, args ...interface{}) {
	if l := currentLogger(); l != nil {
		l.log(ctx, zap.InfoLevel, args...)
	}
}

// Warn for something wrong.
func Warn(ctx context.Context, args ...interface{}) {
	if l := currentLogger(); l != nil {
		l.log(ctx, zap.WarnLevel, args...)
	}
}

// Error for serious error.
func Error(ctx context.Context, args ...interface{}) {
	if l := currentLogger(); l != nil {
		l.log(ctx, zap.ErrorLevel, args...)
	}
}

func currentLogger() *Logger {
	loggerMu.RLock()
	defer loggerMu.RUnlock()
	return logger
}

func (l *Logger) log(ctx context.Context, logLevel zapcore.Level, args ...interface{}) {
	if l == nil || l.logger == nil {
		return
	}

	// Keep the old variadic message behavior: callers pass message fragments,
	// not printf arguments. Zap handles level filtering and synchronization.
	message := strings.TrimSuffix(fmt.Sprintln(args...), "\n")
	l.logger.Check(logLevel, message).Write()
}

// Close the file.
func Close() error {
	loggerMu.Lock()
	l := logger
	logger = nil
	loggerMu.Unlock()
	if l == nil {
		return nil
	}
	return l.close()
}

func (l *Logger) close() error {
	if l == nil {
		return nil
	}
	_ = l.logger.Sync()
	return l.out.Close()
}
