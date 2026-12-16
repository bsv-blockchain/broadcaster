package svnode

import (
	"testing"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

type countingStringer struct{ n *int }

func (c countingStringer) String() string { *c.n++; return "x" }

// The legacy peer logs every disconnect; at production levels those calls
// must not pay for formatting.
func TestULogger_FormatsOnlyWhenEnabled(t *testing.T) {
	core, logs := observer.New(zapcore.WarnLevel)
	l := newULogger(zap.New(core))
	var n int
	s := countingStringer{n: &n}

	l.Debugf("%v", s)
	l.Infof("%v", s)
	l.Warnf("%v", s)
	l.Errorf("%v", s)
	if n != 0 {
		t.Fatalf("formatted %d disabled messages", n)
	}

	l.Fatalf("err %v", s) // demoted to Warn, which is enabled
	if n != 1 || logs.Len() != 1 || logs.All()[0].Message != "err x" || logs.All()[0].Level != zapcore.WarnLevel {
		t.Fatalf("n=%d logs=%v", n, logs.All())
	}
}
