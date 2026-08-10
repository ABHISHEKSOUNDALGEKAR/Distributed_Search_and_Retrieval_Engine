// Package bm25 implements the Okapi BM25 ranking function used to score
// documents against a query within a single shard.
package bm25

import "math"

// Default BM25 free parameters. k1 controls term-frequency saturation;
// b controls how strongly document length is normalized against the
// collection average. These are the standard values used by Lucene/ES.
const (
	K1 = 1.2
	B  = 0.75
)

// Score computes the BM25 contribution of a single query term.
//
//	tf         - how many times the term appears in this document
//	docLen     - length of this document, in tokens
//	avgDocLen  - average document length across the shard
//	docFreq    - number of documents in the shard containing the term
//	totalDocs  - total number of documents in the shard
func Score(tf int, docLen int, avgDocLen float64, docFreq int, totalDocs int) float64 {
	if totalDocs == 0 || docFreq == 0 || tf == 0 {
		return 0
	}
	idf := math.Log(1 + (float64(totalDocs)-float64(docFreq)+0.5)/(float64(docFreq)+0.5))
	if avgDocLen == 0 {
		avgDocLen = 1
	}
	norm := 1 - B + B*(float64(docLen)/avgDocLen)
	return idf * (float64(tf) * (K1 + 1)) / (float64(tf) + K1*norm)
}
