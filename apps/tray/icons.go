package tray

import "math"

// IconKind identifies the deterministic tray badge palette and glyph.
type IconKind string

const (
	IconGreen IconKind = "GREEN" // READY (connected, accepting work)
	IconBlue  IconKind = "BLUE"  // BUSY (running job or active managed services)
	IconAmber IconKind = "AMBER" // PAUSED_LOCAL / BLOCKED_* / DISCONNECTED
	IconRed   IconKind = "RED"   // STOPPED_EMERGENCY / REVOKED / UNSAFE / POLICY_ERROR
	IconGray  IconKind = "GRAY"  // WORKER OFFLINE / STOPPED
)

type rgba struct{ r, g, b, a uint8 }

func iconPalette(kind IconKind) (fill, border, glyph rgba) {
	switch kind {
	case IconGreen:
		return rgba{22, 163, 74, 255}, rgba{20, 83, 45, 255}, rgba{255, 255, 255, 255}
	case IconBlue:
		return rgba{37, 99, 235, 255}, rgba{30, 58, 138, 255}, rgba{255, 255, 255, 255}
	case IconAmber:
		return rgba{217, 119, 6, 255}, rgba{120, 53, 15, 255}, rgba{255, 255, 255, 255}
	case IconRed:
		return rgba{220, 38, 38, 255}, rgba{127, 29, 29, 255}, rgba{255, 255, 255, 255}
	default:
		return rgba{100, 116, 139, 255}, rgba{51, 65, 85, 255}, rgba{226, 232, 240, 255}
	}
}

// RenderIconBGRA generates a deterministic top-down 32bpp BGRA pixel buffer and
// matching 1bpp AND mask suitable for Win32 CreateDIBSection / CreateIconIndirect.
func RenderIconBGRA(kind IconKind, size int) (bgra []byte, mask []byte) {
	if size < 16 {
		size = 16
	}
	fill, border, glyph := iconPalette(kind)
	bgra = make([]byte, size*size*4)
	maskStride := ((size + 31) / 32) * 4
	mask = make([]byte, maskStride*size)

	cx := float64(size-1) / 2.0
	cy := float64(size-1) / 2.0
	radius := float64(size)/2.0 - 1.5
	inner := radius - 1.8

	for y := 0; y < size; y++ {
		for x := 0; x < size; x++ {
			dx := float64(x) - cx
			dy := float64(y) - cy
			dist := math.Hypot(dx, dy)
			idx := (y*size + x) * 4

			if dist > radius+0.7 {
				// Transparent pixel: set AND mask bit to 1.
				mask[y*maskStride+(x/8)] |= 0x80 >> uint(x%8)
				continue
			}

			c := fill
			alpha := 1.0
			if dist > radius-0.5 {
				alpha = (radius + 0.7 - dist) / 1.2
				if alpha < 0 {
					alpha = 0
				}
				if alpha > 1 {
					alpha = 1
				}
				c = border
			} else if dist > inner {
				c = border
			}

			// Draw a crisp state-distinct inner glyph for contrast and colorblind clarity.
			nx := dx / radius
			ny := dy / radius
			if inGlyph(kind, nx, ny) {
				c = glyph
			}

			bgra[idx+0] = c.b
			bgra[idx+1] = c.g
			bgra[idx+2] = c.r
			bgra[idx+3] = uint8(float64(c.a) * alpha)
		}
	}
	return bgra, mask
}

func inGlyph(kind IconKind, nx, ny float64) bool {
	switch kind {
	case IconGreen:
		// Solid inner circle dot.
		return math.Hypot(nx, ny) <= 0.30
	case IconBlue:
		// Play triangle pointing right.
		return nx >= -0.25 && nx <= 0.38 && math.Abs(ny) <= (0.38-nx)*0.65
	case IconAmber:
		// Pause double vertical bars.
		return math.Abs(ny) <= 0.35 && ((nx >= -0.30 && nx <= -0.09) || (nx >= 0.09 && nx <= 0.30))
	case IconRed:
		// Emergency stop square.
		return math.Abs(nx) <= 0.30 && math.Abs(ny) <= 0.30
	default:
		// Offline hollow ring.
		r := math.Hypot(nx, ny)
		return r >= 0.22 && r <= 0.38
	}
}
