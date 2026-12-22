package errors

import (
	"testing"
)

// TestGoAway checks the Is of a GoAway's Error (its IsFunc, which replaces the default Category/Type comparison): it
// must still match its own Category and Type, also match a stream reset (a GoAway resets every stream), and nothing
// else. The root package's callers branch on these: errors.Is(err, ErrStreamReset) for every stream of a session that
// went away, and errors.Is(err, ErrRemoteGoAway) / errors.Is(err, ErrSessionShutdown) to tell who ended it.
func TestGoAway(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	closed := func(ty Type) error { return E(ctx, CatClosed, ty, New("target")) }
	tests := []struct {
		name   string
		remote bool
		target error
		want   bool
	}{
		{name: "Success: a remote GoAway matches RemoteGoAway", remote: true, target: closed(TypeRemoteGoAway), want: true},
		{name: "Success: a remote GoAway matches StreamReset", remote: true, target: closed(TypeStreamReset), want: true},
		{name: "Success: a remote GoAway does not match SessionShutdown", remote: true, target: closed(TypeSessionShutdown)},
		{name: "Success: a local GoAway matches SessionShutdown", target: closed(TypeSessionShutdown), want: true},
		{name: "Success: a local GoAway matches StreamReset", target: closed(TypeStreamReset), want: true},
		{name: "Success: a local GoAway does not match RemoteGoAway", target: closed(TypeRemoteGoAway)},
		{name: "Success: a GoAway does not match another Closed type", target: closed(TypeStreamClosed)},
		{name: "Success: a GoAway does not match the StreamReset type under another Category", target: E(ctx, CatTimeout, TypeStreamReset, New("target"))},
		{name: "Success: a GoAway does not match an error that is not an Error", target: New("target")},
	}
	for _, test := range tests {
		err := GoAway(ctx, test.remote, New("go away"))
		if got := Is(err, test.target); got != test.want {
			t.Errorf("TestGoAway(%s): Is(err, target) == %t, want %t", test.name, got, test.want)
		}
	}
}
