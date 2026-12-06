// Copyright 2026 The gVisor Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tcp

import (
	"testing"
	"time"

	"github.com/metacubex/gvisor/pkg/buffer"
	"github.com/metacubex/gvisor/pkg/tcpip"
	"github.com/metacubex/gvisor/pkg/tcpip/faketime"
	"github.com/metacubex/gvisor/pkg/tcpip/header"
	"github.com/metacubex/gvisor/pkg/tcpip/seqnum"
	"github.com/metacubex/gvisor/pkg/tcpip/stack"
)

const testClockResolution = 500 * time.Microsecond

type quantizedClock struct {
	*faketime.ManualClock
	resolution time.Duration
}

func (c *quantizedClock) NowMonotonic() tcpip.MonotonicTime {
	now := c.ManualClock.NowMonotonic().Sub(tcpip.MonotonicTime{})
	return tcpip.MonotonicTime{}.Add(now.Truncate(c.resolution))
}

type rackTestContext struct {
	clock tcpip.Clock
	snd   sender
	segs  []*segment
}

func newRACKTestContext(clock tcpip.Clock, resolution time.Duration) *rackTestContext {
	ctx := &rackTestContext{clock: clock}
	st := stack.New(stack.Options{Clock: clock, ClockResolution: resolution})
	ctx.snd.ep = &Endpoint{
		stack:      st,
		scoreboard: NewSACKScoreboard(1, 0),
	}
	ctx.snd.writeList.set = make(map[*segment]struct{})
	ctx.snd.reorderTimer.init(clock, func() {})
	ctx.snd.rc.init(&ctx.snd, 0)
	return ctx
}

func (ctx *rackTestContext) addSegment(seq seqnum.Value, xmitTime tcpip.MonotonicTime) *segment {
	seg := newOutgoingSegment(
		stack.TransportEndpointID{},
		ctx.clock,
		buffer.MakeWithView(buffer.NewViewSize(1)),
		0,
	)
	seg.sequenceNumber = seq
	seg.xmitCount = 1
	seg.xmitTime = xmitTime
	ctx.snd.writeList.PushBack(seg)
	ctx.segs = append(ctx.segs, seg)
	return seg
}

func (ctx *rackTestContext) cleanup() {
	ctx.snd.reorderTimer.cleanup()
	for _, seg := range ctx.segs {
		seg.DecRef()
	}
}

func TestRACKQuantizedClockPreventsPrematureLossAndSchedulesRecheck(t *testing.T) {
	clock := &quantizedClock{
		ManualClock: faketime.NewManualClock(),
		resolution:  testClockResolution,
	}
	ctx := newRACKTestContext(clock, testClockResolution)
	defer ctx.cleanup()

	// Send the older packet just before a quantization boundary.
	clock.Advance(testClockResolution - time.Microsecond)
	older := ctx.addSegment(0, clock.NowMonotonic())

	// Send the newer packet just after the boundary, then receive its ACK
	// within the same clock bucket.
	clock.Advance(2 * time.Microsecond)
	newer := ctx.addSegment(1, clock.NowMonotonic())
	clock.Advance(49 * time.Microsecond)
	ack := newOutgoingSegment(stack.TransportEndpointID{}, clock, buffer.Buffer{}, 0)
	defer ack.DecRef()

	ctx.snd.rc.update(newer, ack)
	if got := ctx.snd.rc.RTT; got != 0 {
		t.Fatalf("RACK RTT = %v, want 0", got)
	}
	wantXmitTime := (tcpip.MonotonicTime{}).Add(testClockResolution)
	if got := ctx.snd.rc.XmitTime; got != wantXmitTime {
		t.Fatalf("RACK transmit time = %v, want %v", got, wantXmitTime)
	}
	if got := ctx.snd.rc.EndSequence; got != 2 {
		t.Fatalf("RACK end sequence = %d, want 2", got)
	}

	var timerFired bool
	ctx.snd.reorderTimer.cleanup()
	ctx.snd.reorderTimer.init(clock, func() { timerFired = true })
	if got := ctx.snd.rc.detectLoss(ack.rcvdTime); got != 0 {
		t.Fatalf("detectLoss at ACK got %d losses, want 0", got)
	}
	if older.lost {
		t.Fatal("older packet marked lost from quantization alone")
	}
	wantTimerTarget := (tcpip.MonotonicTime{}).Add(2 * testClockResolution)
	if got := ctx.snd.reorderTimer.target; got != wantTimerTarget {
		t.Fatalf("reorder timer target = %v, want %v", got, wantTimerTarget)
	}

	clock.Advance(testClockResolution - time.Nanosecond)
	if timerFired {
		t.Fatal("reorder timer fired before its target")
	}
	clock.Advance(time.Nanosecond)
	if !timerFired {
		t.Fatal("reorder timer did not fire at its target")
	}
	if older.lost {
		t.Fatal("timer callback marked packet lost before endpoint processing")
	}

	// Delay endpoint processing by another tick. The production expiry path
	// evaluates loss at the timer target, where the packet is now beyond the
	// uncertainty boundary, rather than adding callback delay to its age.
	clock.Advance(testClockResolution)
	ctx.snd.FastRecovery.Active = true
	ctx.snd.SndNxt = 1
	ctx.snd.SndCwnd = 0
	if err := ctx.snd.rc.reorderTimerExpired(); err != nil {
		t.Fatalf("reorderTimerExpired failed: %v", err)
	}
	if !older.lost {
		t.Fatal("reorderTimerExpired did not mark older packet lost at timer target")
	}
}

func TestRACKClockResolutionPreventsPrematureLoss(t *testing.T) {
	for _, test := range []struct {
		name       string
		resolution time.Duration
		wantLost   bool
	}{
		{name: "unspecified resolution", wantLost: true},
		{name: "quantization allowance", resolution: testClockResolution},
	} {
		t.Run(test.name, func(t *testing.T) {
			clock := faketime.NewManualClock()
			ctx := newRACKTestContext(clock, test.resolution)
			defer ctx.cleanup()
			ctx.snd.rc.XmitTime = tcpip.MonotonicTime{}.Add(testClockResolution)
			ctx.snd.rc.EndSequence = 2
			seg := ctx.addSegment(0, tcpip.MonotonicTime{})

			gotLost := ctx.snd.rc.detectLoss(tcpip.MonotonicTime{}.Add(testClockResolution)) != 0
			if gotLost != test.wantLost || seg.lost != test.wantLost {
				t.Errorf("detectLoss=%t, segment lost=%t; want %t", gotLost, seg.lost, test.wantLost)
			}
		})
	}
}

func TestRACKClockResolutionLossBoundaryIsExclusive(t *testing.T) {
	clock := faketime.NewManualClock()
	ctx := newRACKTestContext(clock, testClockResolution)
	defer ctx.cleanup()
	ctx.snd.rc.XmitTime = tcpip.MonotonicTime{}.Add(time.Nanosecond)
	ctx.snd.rc.EndSequence = 2
	seg := ctx.addSegment(0, tcpip.MonotonicTime{})

	if got := ctx.snd.rc.detectLoss(tcpip.MonotonicTime{}.Add(testClockResolution)); got != 0 {
		t.Fatalf("detectLoss at uncertainty boundary got %d losses, want 0", got)
	}
	if seg.lost {
		t.Fatal("segment marked lost at uncertainty boundary")
	}
	if !ctx.snd.reorderTimer.enabled() {
		t.Fatal("reorder timer not enabled at uncertainty boundary")
	}
	if got := ctx.snd.rc.detectLoss(tcpip.MonotonicTime{}.Add(2 * testClockResolution)); got != 1 {
		t.Fatalf("detectLoss after uncertainty boundary got %d losses, want 1", got)
	}
}

// TestRACKReorderTimerDeclaresLossOnFirstExpiry verifies that a reorder timer
// armed on a quantized clock expires exactly once, at the loss deadline
// including timestamp uncertainty, and that its first expiry declares loss.
func TestRACKReorderTimerDeclaresLossOnFirstExpiry(t *testing.T) {
	clock := faketime.NewManualClock()
	ctx := newRACKTestContext(clock, testClockResolution)
	defer ctx.cleanup()

	ctx.snd.rc.XmitTime = tcpip.MonotonicTime{}.Add(testClockResolution)
	ctx.snd.rc.EndSequence = 2
	older := ctx.addSegment(0, tcpip.MonotonicTime{})

	var timerFired bool
	ctx.snd.reorderTimer.cleanup()
	ctx.snd.reorderTimer.init(clock, func() { timerFired = true })

	if got := ctx.snd.rc.detectLoss(tcpip.MonotonicTime{}); got != 0 {
		t.Fatalf("detectLoss got %d losses, want 0", got)
	}
	if older.lost {
		t.Fatal("segment marked lost before the uncertainty boundary elapsed")
	}
	if !ctx.snd.reorderTimer.enabled() {
		t.Fatal("reorder timer not armed")
	}
	if got, want := ctx.snd.reorderTimer.target, (tcpip.MonotonicTime{}).Add(2*testClockResolution); got != want {
		t.Fatalf("reorder timer target = %v, want %v", got, want)
	}

	clock.Advance(2 * testClockResolution)
	if !timerFired {
		t.Fatal("reorder timer did not fire at its target")
	}
	ctx.snd.FastRecovery.Active = true
	ctx.snd.SndNxt = 1
	ctx.snd.SndCwnd = 0
	if err := ctx.snd.rc.reorderTimerExpired(); err != nil {
		t.Fatalf("reorderTimerExpired failed: %v", err)
	}
	if !older.lost {
		t.Fatal("reorderTimerExpired did not declare loss on the first timer expiry")
	}
}

// TestRACKInitialDeliverySequence starts transmissions at the clock origin.
// An unset delivery timestamp must not compare their sequence numbers with zero.
func TestRACKInitialDeliverySequence(t *testing.T) {
	for _, test := range []struct {
		name string
		iss  seqnum.Value
	}{
		{name: "low_isn", iss: 1234},
		{name: "high_isn", iss: 1 << 31},
		{name: "sequence_wrap", iss: ^seqnum.Value(0) - 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			clock := faketime.NewManualClock()
			ctx := newRACKTestContext(clock, 0)
			defer ctx.cleanup()
			ctx.snd.ep.mu.Lock()
			defer ctx.snd.ep.mu.Unlock()
			ctx.snd.rc.init(&ctx.snd, test.iss)
			ctx.addSegment(test.iss.Add(1), clock.NowMonotonic())
			later := ctx.addSegment(test.iss.Add(2), clock.NowMonotonic())

			clock.Advance(time.Millisecond)
			if got, want := ctx.snd.rc.detectLoss(clock.NowMonotonic()), 0; got != want {
				t.Errorf("losses before any delivery = %d, want %d", got, want)
			}

			ack := newOutgoingSegment(stack.TransportEndpointID{}, clock, buffer.Buffer{}, 0)
			defer ack.DecRef()
			ctx.snd.rc.update(later, ack)
			if got, want := ctx.snd.rc.EndSequence, test.iss.Add(3); got != want {
				t.Errorf("first delivery end = %d, want %d", got, want)
			}
		})
	}
}

func TestRACKInitialDSACKWindow(t *testing.T) {
	for _, test := range []struct {
		name string
		iss  seqnum.Value
	}{
		{name: "low_isn", iss: 1234},
		{name: "high_isn", iss: 1 << 31},
		{name: "sequence_wrap", iss: ^seqnum.Value(0) - 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := newRACKTestContext(faketime.NewManualClock(), 0)
			defer ctx.cleanup()
			ctx.snd.ep.mu.Lock()
			defer ctx.snd.ep.mu.Unlock()
			ctx.snd.rc.init(&ctx.snd, test.iss)
			ctx.snd.SndUna = test.iss.Add(1)
			ctx.snd.SndNxt = test.iss.Add(4)
			ctx.snd.rc.minRTT = 100 * time.Millisecond
			ctx.snd.rtt.Lock()
			ctx.snd.rtt.TCPRTTState.SRTT = 100 * time.Millisecond
			ctx.snd.rtt.Unlock()

			// The first DSACK must expand the reordering window regardless
			// of where the connection starts in sequence space, and clear DSACKSeen.
			ctx.snd.rc.DSACKSeen = true
			ctx.snd.rc.updateRACKReorderWindow()
			if ctx.snd.rc.DSACKSeen {
				t.Error("DSACKSeen remained true after expanding reorder window")
			}
			if got, want := ctx.snd.rc.ReoWnd, 50*time.Millisecond; got != want {
				t.Errorf("first DSACK window = %s, want %s", got, want)
			}
			if got, want := ctx.snd.rc.RTTSeq, ctx.snd.SndNxt; got != want {
				t.Errorf("DSACK round boundary = %d, want %d", got, want)
			}

			// Another DSACK in the same round cannot expand it again and must clear DSACKSeen.
			ctx.snd.rc.DSACKSeen = true
			ctx.snd.rc.updateRACKReorderWindow()
			if ctx.snd.rc.DSACKSeen {
				t.Error("DSACKSeen remained true when suppressed by RTTSeq")
			}
			if got, want := ctx.snd.rc.ReoWnd, 50*time.Millisecond; got != want {
				t.Errorf("same-round DSACK window = %s, want %s", got, want)
			}

			// Calling updateRACKReorderWindow again after advancing SndUna without a new DSACK
			// must NOT expand the window (verifies DSACKSeen was truly cleared on the struct).
			ctx.snd.SndUna = ctx.snd.SndNxt
			ctx.snd.rc.updateRACKReorderWindow()
			if got, want := ctx.snd.rc.ReoWnd, 50*time.Millisecond; got != want {
				t.Errorf("stale DSACK window after round advance = %s, want %s", got, want)
			}

			// A fresh DSACK after acknowledging the round boundary expands it once more.
			ctx.snd.rc.DSACKSeen = true
			ctx.snd.rc.updateRACKReorderWindow()
			if ctx.snd.rc.DSACKSeen {
				t.Error("DSACKSeen remained true after next-round expansion")
			}
			if got, want := ctx.snd.rc.ReoWnd, 75*time.Millisecond; got != want {
				t.Errorf("next-round DSACK window = %s, want %s", got, want)
			}
		})
	}
}

func TestRACKRetransmissionTimestampWrap(t *testing.T) {
	const wrap = 1 << 32 * time.Millisecond
	const rtt = 5 * time.Millisecond
	for _, test := range []struct {
		name       string
		retransmit time.Duration
		echo       time.Duration
		wantRTT    time.Duration
	}{
		// An echo from before the wrap belongs to the original transmission.
		{"original", wrap + time.Millisecond, wrap - time.Millisecond, 0},
		// A later echo can acknowledge a retransmission from before the wrap.
		{"retransmission", wrap - time.Millisecond, wrap + time.Millisecond, rtt},
	} {
		t.Run(test.name, func(t *testing.T) {
			clock := faketime.NewManualClock()
			ctx := newRACKTestContext(clock, 0)
			defer ctx.cleanup()
			ctx.snd.ep.mu.Lock()
			defer ctx.snd.ep.mu.Unlock()

			clock.Advance(test.retransmit)
			seg := ctx.addSegment(1, clock.NowMonotonic())
			seg.xmitCount = 2
			clock.Advance(rtt)
			ack := newOutgoingSegment(stack.TransportEndpointID{}, clock, buffer.Buffer{}, 0)
			defer ack.DecRef()
			ack.parsedOptions.TS = true
			ack.parsedOptions.TSEcr = ctx.snd.ep.tsVal(tcpip.MonotonicTime{}.Add(test.echo))
			ctx.snd.rc.update(seg, ack)
			if got, want := ctx.snd.rc.RTT, test.wantRTT; got != want {
				t.Errorf("RACK RTT = %s, want %s", got, want)
			}
		})
	}
}

func TestRACKEqualTransmitTimeOrdersByEndSequence(t *testing.T) {
	clock := faketime.NewManualClock()
	ctx := newRACKTestContext(clock, 0)
	defer ctx.cleanup()
	ctx.snd.rc.EndSequence = 2
	for seq := seqnum.Value(0); seq < 3; seq++ {
		ctx.addSegment(seq, tcpip.MonotonicTime{})
	}

	if got := ctx.snd.rc.detectLoss(tcpip.MonotonicTime{}); got != 1 {
		t.Fatalf("detectLoss got %d losses, want 1", got)
	}
	for seg := ctx.snd.writeList.Front(); seg != nil; seg = seg.Next() {
		wantLost := seg.sequenceNumber == 0
		if seg.lost != wantLost {
			t.Errorf("segment ending at %d lost=%t, want %t", seg.sequenceNumber.Add(1), seg.lost, wantLost)
		}
	}
}

func TestRACKEqualTransmitTimeDoesNotArmReorderTimerForLaterSegments(t *testing.T) {
	clock := faketime.NewManualClock()
	ctx := newRACKTestContext(clock, 0)
	defer ctx.cleanup()
	t0 := clock.NowMonotonic()
	ctx.snd.rc.XmitTime = t0
	ctx.snd.rc.EndSequence = 1001
	ctx.snd.rc.RTT = 42 * time.Millisecond
	ctx.snd.rc.ReoWnd = 10 * time.Millisecond

	// Later segment sent in the same coarse Windows clock tick (seq >= rc.EndSequence).
	later := ctx.addSegment(1001, t0)

	if got := ctx.snd.rc.detectLoss(t0.Add(42 * time.Millisecond)); got != 0 {
		t.Fatalf("detectLoss got %d losses for later segment, want 0", got)
	}
	if later.lost {
		t.Fatal("later segment with equal xmitTime was falsely marked lost")
	}
	if ctx.snd.reorderTimer.enabled() {
		t.Fatal("reorder timer was spuriously armed for later segment with equal xmitTime")
	}
}

func TestRACKDetectLossSteadyStateDoesNotAllocate(t *testing.T) {
	clock := faketime.NewManualClock()
	ctx := newRACKTestContext(clock, testClockResolution)
	defer ctx.cleanup()
	ctx.snd.rc.XmitTime = tcpip.MonotonicTime{}.Add(testClockResolution)
	ctx.snd.rc.EndSequence = 2
	ctx.addSegment(0, tcpip.MonotonicTime{})

	// Exclude the existing timer facility's one-time initialization.
	ctx.snd.reorderTimer.enable(testClockResolution)
	allocs := testing.AllocsPerRun(1000, func() {
		if got := ctx.snd.rc.detectLoss(tcpip.MonotonicTime{}.Add(testClockResolution)); got != 0 {
			panic("detectLoss unexpectedly reported loss")
		}
	})
	if allocs != 0 {
		t.Errorf("detectLoss allocated %v objects per call, want 0", allocs)
	}
}

func TestRACKZeroClockResolutionPreservesLossBoundary(t *testing.T) {
	clock := faketime.NewManualClock()
	ctx := newRACKTestContext(clock, 0)
	defer ctx.cleanup()
	ctx.snd.rc.XmitTime = tcpip.MonotonicTime{}.Add(time.Nanosecond)
	ctx.snd.rc.EndSequence = 2
	ctx.addSegment(0, tcpip.MonotonicTime{})

	if got := ctx.snd.rc.detectLoss(tcpip.MonotonicTime{}); got != 1 {
		t.Fatalf("detectLoss at zero-resolution boundary got %d losses, want 1", got)
	}
}

func TestRACKReoWndIncrCappedAtRecoveryThreshold(t *testing.T) {
	ctx := newRACKTestContext(faketime.NewManualClock(), 0)
	defer ctx.cleanup()
	ctx.snd.ep.mu.Lock()
	defer ctx.snd.ep.mu.Unlock()
	ctx.snd.rc.init(&ctx.snd, 100)
	ctx.snd.rc.minRTT = 40 * time.Millisecond
	ctx.snd.rtt.Lock()
	ctx.snd.rtt.TCPRTTState.SRTT = 200 * time.Millisecond
	ctx.snd.rtt.Unlock()

	una := seqnum.Value(101)
	for round := 0; round < 300; round++ {
		ctx.snd.SndUna = una
		ctx.snd.SndNxt = una.Add(10)
		ctx.snd.rc.DSACKSeen = true
		ctx.snd.rc.updateRACKReorderWindow()
		una = ctx.snd.SndNxt
	}
	if got, want := ctx.snd.rc.ReoWndIncr, uint8(tcpRACKRecoveryThreshold); got != want {
		t.Fatalf("ReoWndIncr after 300 DSACK rounds = %d, want %d", got, want)
	}
	if ctx.snd.rc.ReoWnd <= 0 {
		t.Fatalf("ReoWnd collapsed to %v after repeated DSACK rounds", ctx.snd.rc.ReoWnd)
	}
}

func TestRACKUpdateIgnoresNegativeRTT(t *testing.T) {
	clock := faketime.NewManualClock()
	ctx := newRACKTestContext(clock, 0)
	defer ctx.cleanup()
	ctx.snd.ep.mu.Lock()
	defer ctx.snd.ep.mu.Unlock()

	clock.Advance(10 * time.Millisecond)
	ack := newOutgoingSegment(stack.TransportEndpointID{}, clock, buffer.Buffer{}, 0)
	defer ack.DecRef()
	// Segment transmitted after ack.rcvdTime (e.g., queued pre-emptive ACK).
	seg := ctx.addSegment(1, clock.NowMonotonic().Add(5*time.Millisecond))

	ctx.snd.rc.RTT = 20 * time.Millisecond
	ctx.snd.rc.minRTT = 20 * time.Millisecond
	ctx.snd.rc.update(seg, ack)
	if got, want := ctx.snd.rc.RTT, 20*time.Millisecond; got != want {
		t.Fatalf("RACK RTT = %v, want unchanged %v", got, want)
	}
	if got, want := ctx.snd.rc.minRTT, 20*time.Millisecond; got != want {
		t.Fatalf("RACK minRTT = %v, want unchanged %v", got, want)
	}
}

func TestWalkSACKMultipleBlocksAscending(t *testing.T) {
	clock := faketime.NewManualClock()
	ctx := newRACKTestContext(clock, 0)
	defer ctx.cleanup()
	ctx.snd.ep.mu.Lock()
	defer ctx.snd.ep.mu.Unlock()

	ctx.snd.MaxPayloadSize = 1
	ctx.snd.SndUna = 100
	ctx.snd.rc.init(&ctx.snd, 99)

	seg1 := ctx.addSegment(100, clock.NowMonotonic())
	seg2 := ctx.addSegment(101, clock.NowMonotonic())
	seg3 := ctx.addSegment(102, clock.NowMonotonic())
	seg4 := ctx.addSegment(103, clock.NowMonotonic())
	// Pretend seg4 was previously SACKed so FACK is 104, triggering reorder on seg2.
	ctx.snd.rc.FACK = 104

	clock.Advance(10 * time.Millisecond)
	rcvd := newOutgoingSegment(stack.TransportEndpointID{}, clock, buffer.Buffer{}, 0)
	defer rcvd.DecRef()
	rcvd.ackNumber = 100
	// Two non-DSACK SACK blocks in descending wire order (lower block newly arrived,
	// higher block carried over) — walkSACK must process BOTH blocks.
	rcvd.parsedOptions.SACKBlocks = []header.SACKBlock{
		{Start: 103, End: 104},
		{Start: 101, End: 102},
	}

	ctx.snd.walkSACK(rcvd)
	if seg1.acked || seg3.acked {
		t.Fatalf("un-SACKed segments marked acked: seg1=%t seg3=%t", seg1.acked, seg3.acked)
	}
	if !seg2.acked || !seg4.acked {
		t.Fatalf("SACKed segments missed by walkSACK: seg2.acked=%t seg4.acked=%t", seg2.acked, seg4.acked)
	}
	if got, want := ctx.snd.SackedOut, 2; got != want {
		t.Fatalf("SackedOut = %d, want %d", got, want)
	}
	if !ctx.snd.rc.Reord {
		t.Fatal("walkSACK failed to detect reordering on lower SACK block below FACK")
	}
}

func TestRACKExitRecoveryNotTriggeredInOpenState(t *testing.T) {
	ctx := newRACKTestContext(faketime.NewManualClock(), 0)
	defer ctx.cleanup()
	ctx.snd.ep.mu.Lock()
	defer ctx.snd.ep.mu.Unlock()

	ctx.snd.state = tcpip.Open
	ctx.snd.FastRecovery.Last = 100
	ctx.snd.SndUna = 200
	ctx.snd.rc.ReoWndIncr = 3
	ctx.snd.rc.ReoWndPersist = 16
	ctx.snd.rc.minRTT = 40 * time.Millisecond
	ctx.snd.rtt.Lock()
	ctx.snd.rtt.TCPRTTState.SRTT = 100 * time.Millisecond
	ctx.snd.rtt.Unlock()

	// Emulate the Open-state guard from sender.handleRcvdSegment.
	for i := 0; i < 32; i++ {
		if ctx.snd.FastRecovery.Last.LessThan(ctx.snd.SndUna) {
			wasInRecovery := ctx.snd.inRecovery()
			ctx.snd.state = tcpip.Open
			if wasInRecovery {
				ctx.snd.rc.exitRecovery()
			}
		}
		ctx.snd.rc.updateRACKReorderWindow()
	}
	if got, want := ctx.snd.rc.ReoWndIncr, uint8(3); got != want {
		t.Fatalf("ReoWndIncr collapsed in Open state: got %d, want %d", got, want)
	}
	if got, want := ctx.snd.rc.ReoWndPersist, int8(16); got != want {
		t.Fatalf("ReoWndPersist decremented in Open state: got %d, want %d", got, want)
	}

	// Now verify exiting SACKRecovery DOES decrement ReoWndPersist once.
	ctx.snd.state = tcpip.SACKRecovery
	wasInRecovery := ctx.snd.inRecovery()
	ctx.snd.state = tcpip.Open
	if wasInRecovery {
		ctx.snd.rc.exitRecovery()
	}
	ctx.snd.rc.updateRACKReorderWindow()
	if got, want := ctx.snd.rc.ReoWndPersist, int8(15); got != want {
		t.Fatalf("ReoWndPersist after recovery exit = %d, want %d", got, want)
	}
}
