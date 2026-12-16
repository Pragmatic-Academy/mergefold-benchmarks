package main

import (
	"math"
	"reflect"
	"regexp"
	"sort"
	"strings"
)

type dist struct {
	N    int     `json:"n"`
	Mean float64 `json:"mean"`
	P50  float64 `json:"p50"`
	P90  float64 `json:"p90"`
	P99  float64 `json:"p99"`
	Max  float64 `json:"max"`
	Min  float64 `json:"min"`
}

// pct is the nearest-rank percentile of a sorted slice.
func pct(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return math.NaN()
	}
	i := int(math.Ceil(p/100*float64(len(sorted)))) - 1
	if i < 0 {
		i = 0
	}
	if i >= len(sorted) {
		i = len(sorted) - 1
	}
	return sorted[i]
}

func distOf(v []float64) *dist {
	s := make([]float64, 0, len(v))
	for _, x := range v {
		if !math.IsNaN(x) {
			s = append(s, x)
		}
	}
	if len(s) == 0 {
		return nil
	}
	sort.Float64s(s)
	sum := 0.0
	for _, x := range s {
		sum += x
	}
	return &dist{N: len(s), Mean: r2(sum / float64(len(s))), P50: r2(pct(s, 50)), P90: r2(pct(s, 90)),
		P99: r2(pct(s, 99)), Max: r2(s[len(s)-1]), Min: r2(s[0])}
}

func mean(v []float64) float64 {
	if len(v) == 0 {
		return math.NaN()
	}
	s := 0.0
	for _, x := range v {
		s += x
	}
	return s / float64(len(v))
}

func r1(x float64) float64 { return math.Round(x*10) / 10 }
func r2(x float64) float64 { return math.Round(x*100) / 100 }
func r3(x float64) float64 { return math.Round(x*1000) / 1000 }

// ms converts a nanosecond difference to milliseconds.
func ms(ns int64) float64 { return float64(ns) / 1e6 }

var labelRE = regexp.MustCompile(`(\w+)="((?:[^"\\]|\\.)*)"`)

// splitSeries splits "<svc>|name{k="v",...}" into its parts.
func splitSeries(key string) (svc, name string, labels map[string]string) {
	svc, rest, _ := strings.Cut(key, "|")
	name = rest
	labels = map[string]string{}
	if i := strings.IndexByte(rest, '{'); i >= 0 {
		name = rest[:i]
		for _, m := range labelRE.FindAllStringSubmatch(rest[i:], -1) {
			labels[m[1]] = m[2]
		}
	}
	return svc, name, labels
}

// scrubNaN replaces NaN and infinite numbers, which JSON can't carry, with
// zero in structs and slices and with null in maps of any.
func scrubNaN(v reflect.Value) {
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if !v.IsNil() {
			scrubNaN(v.Elem())
		}
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() {
				scrubNaN(v.Field(i))
			}
		}
	case reflect.Slice, reflect.Array:
		for i := 0; i < v.Len(); i++ {
			scrubNaN(v.Index(i))
		}
	case reflect.Map:
		for _, k := range v.MapKeys() {
			e := v.MapIndex(k)
			if f, ok := e.Interface().(float64); ok && (math.IsNaN(f) || math.IsInf(f, 0)) {
				v.SetMapIndex(k, reflect.Zero(v.Type().Elem()))
				continue
			}
			if e.Kind() == reflect.Float64 && (math.IsNaN(e.Float()) || math.IsInf(e.Float(), 0)) {
				v.SetMapIndex(k, reflect.Zero(v.Type().Elem()))
				continue
			}
			scrubNaN(e)
		}
	case reflect.Float64:
		if v.CanSet() && (math.IsNaN(v.Float()) || math.IsInf(v.Float(), 0)) {
			v.SetFloat(0)
		}
	}
}
