package main

import "slices"

// spread is the middle and the ends of the values of all rounds.
type spread struct{ median, lowest, highest float64 }

func spreadOf(values []float64) spread {
	return spread{median: median(values), lowest: slices.Min(values), highest: slices.Max(values)}
}

// median returns the value in the middle, or the mean of the two that are there.
func median(values []float64) float64 {
	sorted := slices.Sorted(slices.Values(values))
	middle := len(sorted) / 2
	if len(sorted)%2 == 1 {
		return sorted[middle]
	}
	return (sorted[middle-1] + sorted[middle]) / 2
}

// percentile returns the smallest value that at least p of a hundred values do not exceed.
func percentile(values []int64, p int) int64 {
	sorted := slices.Sorted(slices.Values(values))
	rank := (p*len(sorted) + 99) / 100
	return sorted[rank-1]
}
