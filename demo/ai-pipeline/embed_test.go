package main

import (
	"math"
	"testing"
)

func TestHashEmbedderDeterminismAndNorm(t *testing.T) {
	emb := NewHashEmbedder(64)
	v1 := emb.Embed("distributed commit log replication")
	v2 := emb.Embed("distributed commit log replication")
	if len(v1) != 64 {
		t.Fatalf("expected 64 dims, got %d", len(v1))
	}
	var normSq float64
	for i := range v1 {
		if v1[i] != v2[i] {
			t.Fatalf("non-deterministic output at dim %d: %v vs %v", i, v1[i], v2[i])
		}
		normSq += float64(v1[i]) * float64(v1[i])
	}
	if math.Abs(math.Sqrt(normSq)-1.0) > 1e-5 {
		t.Fatalf("expected unit norm, got %f", math.Sqrt(normSq))
	}
}

func TestHashEmbedderCosineRanking(t *testing.T) {
	emb := NewHashEmbedder(64)
	q := emb.Embed("commit log replication leader epoch")
	relevant := emb.Embed("Brook replicates partition commit logs across followers using leader epochs and high watermarks")
	unrelated := emb.Embed("Sourdough bread baking requires flour water salt fermentation and a hot oven")

	sRel := CosineSimilarity(q, relevant)
	sUnrel := CosineSimilarity(q, unrelated)
	if sRel <= sUnrel {
		t.Fatalf("expected relevant score (%f) > unrelated score (%f)", sRel, sUnrel)
	}
}
