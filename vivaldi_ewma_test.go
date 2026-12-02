// Copyright (c) 2026 Brandon Miller-Mumford.
// Licensed under the MIT License; see LICENSE.

package whisper

import (
	"math"
	"reflect"
	"testing"

	"github.com/ORBTR/aether/metrics"
)

// The smoothed prediction is aether's metrics.EWMA at vivaldiEWMAAlpha: a
// peer's first Observe takes its prediction outright, each later one moves the
// value vivaldiEWMAAlpha of the way to the new prediction, and a coordinate
// RecordGossip stored before any Observe primes nothing.
func TestVivaldiPredictionIsTheMetricsEWMA(t *testing.T) {
	if got, want := reflect.TypeOf(peerCoordEntry{}.smoothed), reflect.TypeOf(metrics.EWMA{}); got != want {
		t.Fatalf("the smoothed prediction is a %v, want %v", got, want)
	}
	v := NewVivaldiCoords()
	c1 := Coord{X: 40, Y: 0, Height: 1}
	c2 := Coord{X: 0, Y: 90, Height: 2}
	// A zero RTT leaves the self coordinate where it is, so each prediction
	// is the distance from one fixed self coordinate.
	self, _ := v.Self()
	p1, p2 := Distance(self, c1), Distance(self, c2)

	// The prediction is compared within 1e-9 ms, because the compiler may fuse the
	// distance's multiply-adds in Observe and not here, which moves the last bit.
	v.Observe("p", 0, c1, 1)
	if got, _ := v.PredictRTT("p"); math.Abs(got-p1) > 1e-9 {
		t.Fatalf("after the first sample: %v, want the sample %v outright", got, p1)
	}
	v.Observe("p", 0, c2, 1)
	want := p1 + vivaldiEWMAAlpha*(p2-p1)
	if got, _ := v.PredictRTT("p"); math.Abs(got-want) > 1e-9 {
		t.Fatalf("after the second sample: %v, want %v (%v of the way from %v to %v)", got, want, vivaldiEWMAAlpha, p1, p2)
	}

	v.RecordGossip("q", c1, 1)
	if _, ok := v.PredictRTT("q"); ok {
		t.Fatalf("a coordinate stored by RecordGossip alone gave a prediction")
	}
	v.Observe("q", 0, c2, 1)
	if got, _ := v.PredictRTT("q"); math.Abs(got-p2) > 1e-9 {
		t.Fatalf("the first Observe after RecordGossip: %v, want the sample %v outright", got, p2)
	}
}
