package main

import (
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestACPQuotaTrackerFiresAfterRetries(t *testing.T) {
	tracker := newACPQuotaTracker()
	defer tracker.dispose()

	tracker.noteStderrLine(`Error 429, Message: quota exceeded, Status: RESOURCE_EXHAUSTED`)
	tracker.noteStderrLine(`Encountered retryable api error. retrying in 4s`)
	tracker.noteStderrLine(`Error 429, Message: quota exceeded, Status: RESOURCE_EXHAUSTED`)
	tracker.noteStderrLine(`Encountered retryable api error. retrying in 4s`)
	select {
	case <-tracker.fired:
		t.Fatal("fired before the retry threshold")
	default:
	}
	tracker.noteStderrLine(`Error 429, Message: quota exceeded, Status: RESOURCE_EXHAUSTED`)
	tracker.noteStderrLine(`Encountered retryable api error. retrying in 4s`)
	select {
	case msg := <-tracker.fired:
		if !strings.Contains(strings.ToLower(msg), "quota") || !strings.Contains(msg, "RESOURCE_EXHAUSTED") {
			t.Fatalf("unexpected watchdog message: %s", msg)
		}
	case <-time.After(time.Second):
		t.Fatal("expected the tracker to fire after three retries")
	}
}

func TestACPQuotaTrackerFiresOnLongDelay(t *testing.T) {
	tracker := newACPQuotaTracker()
	defer tracker.dispose()

	tracker.noteStderrLine(`Error 429, Message: quota exceeded, Status: RESOURCE_EXHAUSTED`)
	tracker.noteStderrLine(`Encountered retryable api error. retrying in 20s`)
	select {
	case <-tracker.fired:
	case <-time.After(time.Second):
		t.Fatal("expected a long announced delay to fire immediately")
	}
}

func TestACPQuotaTrackerIgnoresNonQuotaErrors(t *testing.T) {
	tracker := newACPQuotaTracker()
	defer tracker.dispose()

	tracker.noteStderrLine(`Error 503, Message: backend unavailable, Status: UNAVAILABLE`)
	tracker.noteStderrLine(`Encountered retryable api error. retrying in 4s`)
	select {
	case <-tracker.fired:
		t.Fatal("non-429 retries must not fire the quota tracker")
	case <-time.After(50 * time.Millisecond):
	}
}

func TestACPQuotaTrackerProgressResets(t *testing.T) {
	tracker := newACPQuotaTracker()
	defer tracker.dispose()

	tracker.noteStderrLine(`Error 429, Message: quota exceeded, Status: RESOURCE_EXHAUSTED`)
	tracker.noteStderrLine(`Encountered retryable api error. retrying in 4s`)
	tracker.noteStderrLine(`Error 429, Message: quota exceeded, Status: RESOURCE_EXHAUSTED`)
	tracker.noteStderrLine(`Encountered retryable api error. retrying in 4s`)
	tracker.noteProgress()
	tracker.noteStderrLine(`Encountered retryable api error. retrying in 4s`)
	select {
	case <-tracker.fired:
		t.Fatal("progress should clear the exhausted state")
	case <-time.After(50 * time.Millisecond):
	}
}

func TestACPQuotaTrackerTimerAndDispose(t *testing.T) {
	oldGrace := acpQuotaGracePeriod
	acpQuotaGracePeriod = 20 * time.Millisecond
	defer func() { acpQuotaGracePeriod = oldGrace }()

	t.Run("fires after grace", func(t *testing.T) {
		tracker := newACPQuotaTracker()
		defer tracker.dispose()
		tracker.noteStderrLine(`Error 429, Message: quota exceeded, Status: RESOURCE_EXHAUSTED`)
		tracker.noteStderrLine(`Encountered retryable api error. retrying in 10ms`)
		select {
		case <-tracker.fired:
		case <-time.After(time.Second):
			t.Fatal("expected the watchdog timer to fire")
		}
	})

	t.Run("dispose stops timer", func(t *testing.T) {
		tracker := newACPQuotaTracker()
		tracker.noteStderrLine(`Error 429, Message: quota exceeded, Status: RESOURCE_EXHAUSTED`)
		tracker.noteStderrLine(`Encountered retryable api error. retrying in 10ms`)
		tracker.dispose()
		select {
		case <-tracker.fired:
			t.Fatal("disposed tracker must not fire")
		case <-time.After(100 * time.Millisecond):
		}
	})
}

func TestTailBufferFeedsLines(t *testing.T) {
	var mu sync.Mutex
	var lines []string
	buf := &tailBuffer{max: 8}
	buf.setOnLine(func(line string) {
		mu.Lock()
		lines = append(lines, line)
		mu.Unlock()
	})
	if _, err := buf.Write([]byte("foo\nbar")); err != nil {
		t.Fatal(err)
	}
	if _, err := buf.Write([]byte("baz\r\n")); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(lines) != 2 || lines[0] != "foo" || lines[1] != "barbaz" {
		t.Fatalf("lines = %#v, want [foo barbaz]", lines)
	}
}

func TestACPQuotaNotice(t *testing.T) {
	const head = "Usage Limit Reached\n\nYou have reached your current quota for this period."
	cases := []struct {
		name      string
		text      string
		want      bool
		wantReset time.Duration
	}{
		{"bare", head, true, 0},
		{"relative", head + " Your limit will reset in 2 hours 5 minutes.", true, 2*time.Hour + 5*time.Minute},
		{"relative comma", head + " Your limit will reset in 1 day, 2 hours.", true, 26 * time.Hour},
		{"absolute", head + " Your limit will reset on Dec 7, 2099 10:00 UTC.", true, 0},
		{"with trailing newline", head + "\n", true, 0},
		{"after newline", "prefix\n" + head, true, 0},
		{"not at line start", "prefix" + head, false, 0},
		{"extra text", head + " Thanks", false, 0},
		{"old warning banner", "\u26a0 Usage Limit Reached\n\nYou have reached your current quota.", false, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, reset := agyQuotaNotice(tc.text)
			if got != tc.want {
				t.Fatalf("matched = %v, want %v", got, tc.want)
			}
			if tc.name == "absolute" {
				if reset <= 0 {
					t.Fatalf("absolute reset duration = %v, want > 0", reset)
				}
				return
			}
			if reset != tc.wantReset {
				t.Fatalf("reset = %v, want %v", reset, tc.wantReset)
			}
		})
	}
}

func TestACPQuotaNoticeBecomesRetryableError(t *testing.T) {
	const head = "Usage Limit Reached\n\nYou have reached your current quota for this period."
	_, err := acpTurnResult("session", head+" Your limit will reset in 2 hours 5 minutes.", agyUsage{})
	if err == nil {
		t.Fatal("expected a quota error")
	}
	var pe *pluginError
	if !errors.As(err, &pe) {
		t.Fatalf("error type = %T, want *pluginError", err)
	}
	if pe.Code != "agy_rate_limit" || pe.HTTPStatus != http.StatusTooManyRequests || !pe.Retryable {
		t.Fatalf("unexpected error: %+v", pe)
	}
	if pe.RetryAfterSeconds != int((2*time.Hour + 5*time.Minute).Seconds()) {
		t.Fatalf("retry after = %d, want %d", pe.RetryAfterSeconds, int((2*time.Hour + 5*time.Minute).Seconds()))
	}
}

func TestACPQuotaNoticeIgnoresModelOutput(t *testing.T) {
	const head = "Usage Limit Reached\n\nYou have reached your current quota for this period."
	text := head + " Your limit will reset in 2 hours 5 minutes."
	res, err := acpTurnResult("session", text, agyUsage{TotalTokens: 10, OutputTokens: 10})
	if err != nil {
		t.Fatalf("model output must not be treated as an account quota notice: %v", err)
	}
	if res.Response != text {
		t.Fatalf("response = %q, want the original text", res.Response)
	}
}
