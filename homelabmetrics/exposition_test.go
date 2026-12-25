package homelabmetrics

import (
	"bytes"
	"testing"
)

func TestExpositionFormat(t *testing.T) {
	h := newHistogram([]float64{1, 5})
	for _, v := range []float64{0.5, 1, 3, 7} {
		h.observe(v)
	}
	fams := []family{
		{name: "x_total", help: "a \\ help\nline", kind: "counter", samples: []sample{
			{labels: []label{{"k", `a"b\c` + "\nd"}}, value: 2},
			{labels: []label{{"k", "z"}, {"j", "y"}}, value: 0.25},
		}},
		{name: "x_gauge", help: "plain", kind: "gauge", samples: []sample{{value: 3}}},
		{name: "x_seconds", help: "hist", kind: "histogram", hist: h},
	}
	var b bytes.Buffer
	if err := writeFamilies(&b, fams); err != nil {
		t.Fatal(err)
	}
	want := `# HELP x_total a \\ help\nline
# TYPE x_total counter
x_total{k="a\"b\\c\nd"} 2
x_total{k="z",j="y"} 0.25
# HELP x_gauge plain
# TYPE x_gauge gauge
x_gauge 3
# HELP x_seconds hist
# TYPE x_seconds histogram
x_seconds_bucket{le="1"} 2
x_seconds_bucket{le="5"} 3
x_seconds_bucket{le="+Inf"} 4
x_seconds_sum 11.5
x_seconds_count 4
`
	if got := b.String(); got != want {
		t.Fatalf("exposition:\n%s\nwant:\n%s", got, want)
	}
}
