package yamux

import (
	"testing"
	"time"

	"github.com/kylelemons/godebug/pretty"
)

// allowResult is one return of logGate.allow.
type allowResult struct {
	OK         bool
	Suppressed uint64
}

func TestAllow(t *testing.T) {
	t.Parallel()

	base := time.Unix(1700000000, 0)

	tests := []struct {
		name string
		// calls are the times of successive allow calls on one fresh gate, as offsets from base.
		calls []time.Duration
		want  []allowResult
	}{
		{
			name:  "Success: the first line passes on a zero gate",
			calls: []time.Duration{0},
			want:  []allowResult{{OK: true}},
		},
		{
			name:  "Success: lines within the interval are suppressed",
			calls: []time.Duration{0, 10 * time.Millisecond, logInterval - time.Nanosecond},
			want:  []allowResult{{OK: true}, {}, {}},
		},
		{
			name:  "Success: the first line after the interval passes and reports the lines suppressed before it",
			calls: []time.Duration{0, 10 * time.Millisecond, 20 * time.Millisecond, logInterval},
			want:  []allowResult{{OK: true}, {}, {}, {OK: true, Suppressed: 2}},
		},
		{
			name:  "Success: the interval runs from the last line that passed and the count starts over",
			calls: []time.Duration{0, 5 * time.Millisecond, logInterval + 500*time.Millisecond, logInterval + 600*time.Millisecond, 2*logInterval + 500*time.Millisecond},
			want:  []allowResult{{OK: true}, {}, {OK: true, Suppressed: 1}, {}, {OK: true, Suppressed: 1}},
		},
		{
			name:  "Success: a line stamped before the last one that passed is suppressed",
			calls: []time.Duration{logInterval, 0},
			want:  []allowResult{{OK: true}, {}},
		},
	}

	for _, test := range tests {
		var g logGate
		var got []allowResult
		for _, d := range test.calls {
			ok, suppressed := g.allow(base.Add(d))
			got = append(got, allowResult{OK: ok, Suppressed: suppressed})
		}
		if diff := pretty.Compare(test.want, got); diff != "" {
			t.Errorf("TestAllow(%s): -want +got:\n%s", test.name, diff)
		}
	}
}

func TestMessage(t *testing.T) {
	t.Parallel()

	base := time.Unix(1700000000, 0)

	tests := []struct {
		name string
		// held is how many lines the gate suppressed before the call under test.
		held   int
		at     time.Duration
		want   string
		wantOK bool
	}{
		{
			name:   "Success: a line with nothing suppressed before it is unchanged",
			at:     0,
			want:   "msg",
			wantOK: true,
		},
		{
			name:   "Success: a line after suppressed lines carries their count",
			held:   3,
			at:     logInterval,
			want:   "msg (3 similar suppressed)",
			wantOK: true,
		},
		{
			name: "Success: a suppressed line returns no message",
			held: 3,
			at:   time.Millisecond,
		},
	}

	for _, test := range tests {
		var g logGate
		if test.held > 0 {
			g.allow(base)
			for i := 0; i < test.held; i++ {
				g.allow(base)
			}
		}
		got, ok := g.message(base.Add(test.at), "msg")
		if ok != test.wantOK || got != test.want {
			t.Errorf("TestMessage(%s): got (%q, %v), want (%q, %v)", test.name, got, ok, test.want, test.wantOK)
		}
	}
}
