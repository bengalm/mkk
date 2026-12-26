package indicator

import "testing"

func TestSuperTrendFollowsSteadyTrend(t *testing.T) {
	for _, step := range []float64{-0.5, 0.5} {
		var h, l, c []float64
		for i := 0; i < 100; i++ {
			// Reverse halfway so the indicator has to flip
			p := 200 + step*float64(i)
			if i < 50 {
				p = 200 + step*float64(100-i) - step*50
			}
			h, l, c = append(h, p+1), append(l, p-1), append(c, p)
		}
		_, dir := SuperTrend(h, l, c, 10, 3)
		want := 1
		if step < 0 {
			want = -1
		}
		if got := dir[len(dir)-1]; got != want {
			t.Errorf("step %v: direction %d, want %d", step, got, want)
		}
	}
}
