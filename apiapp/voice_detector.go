package server

import (
	"encoding/binary"
	"math"
)

const micSize = 640 // 20 ms / 16 kHz / mono / signed PCM16LE
type voiceDetector struct {
	// Last 400 ms of downlink, resampled to microphone rate. Native AEC is
	// primary. Ignore highly correlated residuals, never gate on playback alone.
	reference             [20][320]float64
	next, age             int
	noise                 float64
	pre                   []byte
	pcm                   []byte
	voiced, quiet, frames int
}

func sample(p []byte, i int) float64 { return float64(int16(binary.LittleEndian.Uint16(p[i*2:]))) }
func (d *voiceDetector) remember(p []byte) {
	d.age = 0
	buf := &d.reference[d.next]
	clear(buf[:])
	for i := 0; i < 320 && i*3+1 < len(p); i++ {
		buf[i] = sample(p, i*3/2)
	}
	d.next = (d.next + 1) % len(d.reference)
}

func (d *voiceDetector) speech(p []byte) bool {
	var power float64
	var samples [320]float64
	for i := range samples {
		x := sample(p, i)
		samples[i] = x
		power += x * x
	}
	rms := math.Sqrt(power / 320)
	if rms < math.Max(380, 3*d.noise) {
		d.noise = math.Min(500, d.noise*.95+.05*rms)
		return false
	}
	for j := range d.reference {
		var dot, ref float64
		for i, x := range samples {
			y := d.reference[j][i]
			dot += x * y
			ref += y * y
		}
		if ref > 0 && dot*dot > .82*power*ref {
			return false
		}
	}
	return true
}

type voiceEdge int

const (
	noEdge voiceEdge = iota
	candidate
	resume
	confirmed
	preview
	endpoint
)

// Two voiced frames pause, a sustained onset confirms the interruption.
// A candidate that dies out resumes the exact same playback. Keep pre-roll so
// consonants survive the attack threshold. Never split a long phrase into actions.
func (d *voiceDetector) push(p []byte) (voiceEdge, []byte) {
	if d.age == len(d.reference) {
		clear(d.reference[:])
	}
	d.age++
	active := d.speech(p)
	if d.voiced == 0 && !active {
		d.pre = append(d.pre, p...)
		if len(d.pre) > 5*micSize {
			d.pre = d.pre[micSize:]
		}
		return noEdge, nil
	}
	if d.voiced == 0 {
		d.pcm = d.pre
		d.pre = nil
	}
	d.frames++
	if d.frames <= 1500 {
		d.pcm = append(d.pcm, p...)
	}
	if active {
		d.voiced++
		d.quiet = 0
	} else {
		d.quiet++
	}
	switch {
	case active && d.voiced == 2:
		return candidate, nil
	case active && d.voiced == 9:
		return confirmed, nil
	case d.voiced < 9 && d.quiet >= 5:
		wasPaused := d.voiced >= 2
		d.reset()
		if wasPaused {
			return resume, nil
		}
	case d.quiet >= 22:
		pcm := d.pcm
		if d.frames > 1500 {
			pcm = nil
		}
		d.reset()
		return endpoint, pcm
	case d.frames%75 == 0 && d.frames <= 1500 && d.voiced >= 9:
		return preview, d.pcm
	}
	return noEdge, nil
}

func (d *voiceDetector) reset() { d.pcm = nil; d.pre = nil; d.voiced = 0; d.quiet = 0; d.frames = 0 }
