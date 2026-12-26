// Package homelabmetrics exports ARTEX's counts in the Prometheus text
// exposition format on a listener of its own. Every label value comes from a
// closed set defined in this package; anything else is counted as "other", so
// no finding text, target, host, URL or model output can reach the output.
package homelabmetrics

import (
	"bufio"
	"io"
	"math"
	"strconv"
	"strings"
)

type label struct{ name, value string }

type sample struct {
	labels []label
	value  float64
}

type histogram struct {
	bounds []float64
	counts []uint64
	sum    float64
}

type family struct {
	name, help, kind string
	samples          []sample
	hist             *histogram
}

func newHistogram(bounds []float64) *histogram {
	return &histogram{bounds: bounds, counts: make([]uint64, len(bounds)+1)}
}

func (h *histogram) observe(v float64) {
	i := 0
	for i < len(h.bounds) && v > h.bounds[i] {
		i++
	}
	h.counts[i]++
	h.sum += v
}

func (h *histogram) clone() *histogram {
	c := &histogram{bounds: h.bounds, counts: append([]uint64(nil), h.counts...), sum: h.sum}
	return c
}

func formatFloat(v float64) string {
	switch {
	case math.IsInf(v, 1):
		return "+Inf"
	case math.IsInf(v, -1):
		return "-Inf"
	case math.IsNaN(v):
		return "NaN"
	}
	return strconv.FormatFloat(v, 'g', -1, 64)
}

var helpEscaper = strings.NewReplacer(`\`, `\\`, "\n", `\n`)
var labelEscaper = strings.NewReplacer(`\`, `\\`, "\n", `\n`, `"`, `\"`)

func writeLabels(b *bufio.Writer, labels []label) {
	if len(labels) == 0 {
		return
	}
	b.WriteByte('{')
	for i, l := range labels {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(l.name)
		b.WriteString(`="`)
		b.WriteString(labelEscaper.Replace(l.value))
		b.WriteByte('"')
	}
	b.WriteByte('}')
}

func writeSample(b *bufio.Writer, name string, labels []label, value string) {
	b.WriteString(name)
	writeLabels(b, labels)
	b.WriteByte(' ')
	b.WriteString(value)
	b.WriteByte('\n')
}

func writeFamilies(w io.Writer, fams []family) error {
	b := bufio.NewWriter(w)
	for _, f := range fams {
		b.WriteString("# HELP " + f.name + " " + helpEscaper.Replace(f.help) + "\n")
		b.WriteString("# TYPE " + f.name + " " + f.kind + "\n")
		if f.hist != nil {
			var cum uint64
			for i, c := range f.hist.counts {
				cum += c
				le := math.Inf(1)
				if i < len(f.hist.bounds) {
					le = f.hist.bounds[i]
				}
				writeSample(b, f.name+"_bucket", []label{{"le", formatFloat(le)}}, strconv.FormatUint(cum, 10))
			}
			writeSample(b, f.name+"_sum", nil, formatFloat(f.hist.sum))
			writeSample(b, f.name+"_count", nil, strconv.FormatUint(cum, 10))
			continue
		}
		for _, s := range f.samples {
			writeSample(b, f.name, s.labels, formatFloat(s.value))
		}
	}
	return b.Flush()
}
