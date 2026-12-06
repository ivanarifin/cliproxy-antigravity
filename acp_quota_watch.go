package main

import (
	"fmt"
	"regexp"
	"sync"
	"time"
)

// agy retries a model-path 429 forever, logging only to stderr: no ACP update
// and no reply. These constants mirror the Pi provider's quota tracker.
const (
	acpQuotaMaxRetries   = 2
	acpQuotaMaxDelay     = 15 * time.Second
	acpQuotaDefaultRetry = 10 * time.Second
)

var acpQuotaGracePeriod = 30 * time.Second

var (
	acpStderrAPIErrorRE  = regexp.MustCompile(`(?i)\bError \d{3}, Message: `)
	acpStderrExhaustedRE = regexp.MustCompile(`(?i)\bError 429, Message: .*, Status: RESOURCE_EXHAUSTED\b`)
	acpStderrRetryRE     = regexp.MustCompile(`(?i)\bEncountered retryable api error[.,] retrying in(?: ((?:\d+(?:\.\d+)?(?:h|ms|m|s|us|µs|ns))+))?`)
)

// acpQuotaTracker observes stderr for one in-flight prompt. Any ACP update
// resets it because that means the model started making progress.
type acpQuotaTracker struct {
	mu        sync.Mutex
	exhausted bool
	retries   int
	waited    time.Duration
	nextDelay time.Duration
	timer     *time.Timer
	done      bool
	fired     chan string
}

func newACPQuotaTracker() *acpQuotaTracker {
	return &acpQuotaTracker{fired: make(chan string, 1)}
}

func (t *acpQuotaTracker) noteStderrLine(line string) {
	t.mu.Lock()
	if t.done {
		t.mu.Unlock()
		return
	}

	// The retry notice must be handled before the generic "Error 123" marker:
	// the notice itself contains the words "retryable api error" and would
	// otherwise clear the exhausted state.
	if m := acpStderrRetryRE.FindStringSubmatch(line); m != nil {
		if !t.exhausted {
			t.mu.Unlock()
			return
		}
		t.exhausted = false
		t.retries++
		delay := acpQuotaDefaultRetry
		if m[1] != "" {
			if parsed, err := time.ParseDuration(m[1]); err == nil && parsed >= 0 {
				delay = parsed
			}
		}
		t.waited += delay
		t.nextDelay = delay
		if t.retries > acpQuotaMaxRetries || t.waited > acpQuotaMaxDelay {
			msg := t.fireLocked()
			t.mu.Unlock()
			t.emit(msg)
			return
		}
		if t.timer != nil {
			t.timer.Stop()
		}
		t.timer = time.AfterFunc(delay+acpQuotaGracePeriod, t.fireNow)
		t.mu.Unlock()
		return
	}

	if acpStderrAPIErrorRE.MatchString(line) {
		t.exhausted = acpStderrExhaustedRE.MatchString(line)
	}
	t.mu.Unlock()
}

func (t *acpQuotaTracker) noteProgress() {
	t.mu.Lock()
	if t.done {
		t.mu.Unlock()
		return
	}
	t.exhausted = false
	t.retries = 0
	t.waited = 0
	t.nextDelay = 0
	if t.timer != nil {
		t.timer.Stop()
		t.timer = nil
	}
	t.mu.Unlock()
}

func (t *acpQuotaTracker) dispose() {
	t.mu.Lock()
	t.done = true
	if t.timer != nil {
		t.timer.Stop()
		t.timer = nil
	}
	t.mu.Unlock()
}

func (t *acpQuotaTracker) fireNow() {
	t.mu.Lock()
	if t.done {
		t.mu.Unlock()
		return
	}
	msg := t.fireLocked()
	t.mu.Unlock()
	t.emit(msg)
}

func (t *acpQuotaTracker) fireLocked() string {
	t.done = true
	if t.timer != nil {
		t.timer.Stop()
		t.timer = nil
	}
	return fmt.Sprintf(
		"Antigravity quota exceeded: the model path returned HTTP 429 RESOURCE_EXHAUSTED and agy kept retrying (%d retries, last announced delay %s, total announced delay %s) without sending model progress",
		t.retries, t.nextDelay, t.waited,
	)
}

func (t *acpQuotaTracker) emit(msg string) {
	select {
	case t.fired <- msg:
	default:
	}
}

// trackQuota registers a tracker for one turn. stderr lines are process-wide,
// so every active turn sees every line; progress notifications reset the
// tracker that actually belongs to the streaming session.
func (c *acpClient) trackQuota() *acpQuotaTracker {
	tracker := newACPQuotaTracker()
	c.quotaMu.Lock()
	c.quotaTrackers[tracker] = struct{}{}
	c.quotaMu.Unlock()
	return tracker
}

func (c *acpClient) untrackQuota(tracker *acpQuotaTracker) {
	tracker.dispose()
	c.quotaMu.Lock()
	delete(c.quotaTrackers, tracker)
	c.quotaMu.Unlock()
}

func (c *acpClient) noteStderrLine(line string) {
	c.quotaMu.Lock()
	trackers := make([]*acpQuotaTracker, 0, len(c.quotaTrackers))
	for tracker := range c.quotaTrackers {
		trackers = append(trackers, tracker)
	}
	c.quotaMu.Unlock()
	for _, tracker := range trackers {
		tracker.noteStderrLine(line)
	}
}
