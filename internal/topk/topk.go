// Package topk returns the k largest counts from a map (e.g. top referrers).
package topk

import (
	"container/heap"
	"sort"
)

// Item is a name with a count.
type Item struct {
	Name  string `json:"name"`
	Count int64  `json:"count"`
}

// minHeap keeps the SMALLEST of the current top-k at the root, so a new item
// only has to beat that one to get in (same trick as Project 1's TopK, but
// here we want the LARGEST counts, so the heap is a MIN-heap).
type minHeap []Item

func (h minHeap) Len() int { return len(h) }
func (h minHeap) Less(i, j int) bool {
	if h[i].Count != h[j].Count {
		return h[i].Count < h[j].Count
	}
	return h[i].Name > h[j].Name // tie-break so results are deterministic
}
func (h minHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *minHeap) Push(x any)   { *h = append(*h, x.(Item)) }
func (h *minHeap) Pop() any {
	old := *h
	it := old[len(old)-1]
	*h = old[:len(old)-1]
	return it
}

// Top returns the k entries with the highest counts, highest first.
// O(n log k) time, O(k) extra memory.
func Top(counts map[string]int64, k int) []Item {
	h := make(minHeap, 0, k)
	for name, c := range counts {
		it := Item{Name: name, Count: c}
		if h.Len() < k {
			heap.Push(&h, it)
		} else if c > h[0].Count || (c == h[0].Count && name < h[0].Name) { // beats the weakest of the top-k?
			h[0] = it
			heap.Fix(&h, 0)
		}
	}
	out := []Item(h)
	sort.Slice(out, func(i, j int) bool { return minHeap(out).Less(j, i) }) // descending
	return out
}
