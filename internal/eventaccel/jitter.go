package eventaccel

// clampFraction keeps a value of a jitter source in [0, 1].
func clampFraction(value float64) float64 {
	return min(max(value, 0), 1)
}
