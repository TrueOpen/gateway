package main

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
)

// The kernel starts from the hardware clock, which counts whole seconds, so without this file every
// machine is up to half a second off, each by a different amount. The time comes from the metadata
// server, which answers inside the host: no packet leaves it, and no other source is asked.
//
// The clock is set once, before nexus starts. After that it is only slewed, by at most 0.5 ms a
// second, and never jumps: nexus compares it with deadlines and expiry times of orders under way.
// Nothing here decides whether orders are taken. Without an answer the machine keeps its own time.
const (
	clockServer   = "169.254.169.254:123"
	clockInterval = time.Minute
	clockStart    = 10 * time.Second       // at most this long is spent before nexus starts
	clockWarn     = time.Second            // an offset from here on is reported as an alert
	clockSilent   = 10 * time.Minute       // as is a server that did not answer for this long
	clockDistrust = time.Hour              // a difference from here on is not believed, and the clock is left alone
	clockMaxTrip  = 200 * time.Millisecond // a slower answer is too vague: it can be wrong by half of this
	ntpUnixOffset = 2208988800             // seconds from 1900, where NTP counts from, to 1970
)

// clockOffset is the last measured difference in microseconds: positive is a slow clock.
var clockOffset atomic.Pointer[int64]

// clockOffsetMS is for the heartbeat.
func clockOffsetMS() string {
	if o := clockOffset.Load(); o != nil {
		return fmt.Sprintf("%.1f", float64(*o)/1000)
	}
	return "unknown"
}

type clockKeeper struct {
	query func(time.Duration) (time.Duration, error) // how far the clock is behind the server
	step  func(time.Duration) error
	slew  func(time.Duration) error
	now   func() time.Time // for durations only
	sleep func(time.Duration)
	logf  func(format string, args ...any)

	answered time.Time // the last usable answer, or the start
	alert    string    // the alert last logged
}

func newClockKeeper() *clockKeeper {
	return &clockKeeper{
		query: func(timeout time.Duration) (time.Duration, error) { return queryClock(clockServer, timeout) },
		step:  stepClock, slew: slewClock, now: time.Now, sleep: time.Sleep, logf: logf,
	}
}

// start sets the clock. It is called before nexus runs and before anything reads the time.
func (c *clockKeeper) start() {
	c.answered = c.now()
	begin := c.now()
	var err error
	for c.now().Sub(begin) < clockStart-time.Second {
		var offset time.Duration
		if offset, err = c.measure(); err == nil {
			if err = c.step(offset); err == nil {
				c.answered = c.now() // step moved the wall clock
				c.record(0)
				if offset.Abs() >= clockWarn {
					c.logf("clock ALERT: set, but it was %s behind: compare it with the newest block before opening the intake", offset.Round(time.Millisecond))
				} else {
					c.logf("clock set, it was %s behind", offset.Round(time.Microsecond))
				}
				return
			}
		}
		if errors.Is(err, errClockDistrust) {
			break
		}
		c.sleep(time.Second)
	}
	c.logf("clock not set, the machine keeps its own time: %v", err)
}

// follow never returns.
func (c *clockKeeper) follow() {
	for {
		c.sleep(clockInterval)
		guarded("clock", c.update)
	}
}

func (c *clockKeeper) update() {
	offset, err := c.measure()
	switch {
	case errors.Is(err, errClockDistrust):
		c.raise("distrust", "clock ALERT: not corrected: %v", err)
		return
	case err != nil:
		if silent := c.now().Sub(c.answered); silent >= clockSilent {
			c.raise("silent", "clock ALERT: no time for %s, the machine keeps its own: %v", silent.Round(time.Minute), err)
		}
		return
	}
	c.answered = c.now()
	c.record(offset)
	if err := c.slew(offset); err != nil {
		c.raise("slew", "clock ALERT: not corrected: %v", err)
		return
	}
	if offset.Abs() >= clockWarn {
		c.raise("offset", "clock ALERT: %s behind, corrected by at most 0.5 ms a second", offset.Round(time.Millisecond))
		return
	}
	if c.alert != "" {
		c.alert = ""
		c.logf("clock fine again, %s behind", offset.Round(time.Microsecond))
	}
}

var errClockDistrust = errors.New("the metadata server's time is too far from this machine's")

func (c *clockKeeper) measure() (time.Duration, error) {
	offset, err := c.query(time.Second)
	if err != nil {
		return 0, err
	}
	if offset.Abs() >= clockDistrust {
		return 0, fmt.Errorf("%w: %s", errClockDistrust, offset.Round(time.Second))
	}
	return offset, nil
}

func (c *clockKeeper) record(offset time.Duration) {
	us := offset.Microseconds()
	clockOffset.Store(&us)
}

// raise logs an alert once, until it is over or another one takes its place.
func (c *clockKeeper) raise(alert, format string, args ...any) {
	if c.alert == alert {
		return
	}
	c.alert = alert
	if alert == "distrust" || alert == "silent" {
		clockOffset.Store(nil)
	}
	c.logf(format, args...)
}

// queryClock asks an NTP server once and returns how far this machine's clock is behind it.
func queryClock(addr string, timeout time.Duration) (time.Duration, error) {
	conn, err := net.DialTimeout("udp4", addr, timeout)
	if err != nil {
		return 0, errors.New("the metadata server does not answer")
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(timeout))
	// The transmit time of the request is random: the answer must repeat it, and it tells nobody the time here.
	request := make([]byte, 48)
	request[0] = 4<<3 | 3 // version 4, client
	if _, err := rand.Read(request[40:]); err != nil {
		return 0, err
	}
	sent := time.Now()
	if _, err := conn.Write(request); err != nil {
		return 0, errors.New("the metadata server does not answer")
	}
	answer := make([]byte, 128)
	n, err := conn.Read(answer)
	received := time.Now()
	if err != nil {
		return 0, errors.New("the metadata server does not answer")
	}
	return clockAnswer(request, answer[:n], sent, received)
}

func clockAnswer(request, answer []byte, sent, received time.Time) (time.Duration, error) {
	if len(answer) < 48 || answer[0]&7 != 4 || answer[0]>>6 == 3 || answer[1] == 0 || answer[1] > 15 || string(answer[24:32]) != string(request[40:48]) {
		return 0, errors.New("the metadata server's time answer is not usable")
	}
	arrived, left := ntpTime(answer[32:40]), ntpTime(answer[40:48])
	trip := received.Sub(sent)
	if held := left.Sub(arrived); held < 0 || held > trip || trip > clockMaxTrip {
		return 0, errors.New("the metadata server's time answer is not usable")
	}
	// Half way between the two local times is when the server read its clock.
	return arrived.Add(left.Sub(arrived) / 2).Sub(sent.Round(0).Add(trip / 2)), nil
}

func ntpTime(b []byte) time.Time {
	sec, frac := int64(binary.BigEndian.Uint32(b)), int64(binary.BigEndian.Uint32(b[4:]))
	if sec < 1<<31 {
		sec += 1 << 32 // the count starts again in 2036
	}
	return time.Unix(sec-ntpUnixOffset, frac*int64(time.Second)>>32)
}

func stepClock(offset time.Duration) error {
	tv := unix.NsecToTimeval(time.Now().Add(offset).UnixNano())
	return unix.Settimeofday(&tv)
}

// slewClock replaces what is left of the previous correction. The kernel applies at most 500
// microseconds a second.
func slewClock(offset time.Duration) error {
	const adjOffsetSingleshot = 0x8001
	_, err := unix.Adjtimex(&unix.Timex{Modes: adjOffsetSingleshot, Offset: offset.Microseconds()})
	return err
}
