package main

import (
	"hash/fnv"
	"math"
	"strings"
	"unicode"
)

// Embedder converts text into a fixed-length L2-normalized vector.
// Swap HashEmbedder for an OpenAI/Ollama/ONNX implementation without touching pipeline code.
type Embedder interface {
	Dims() int
	Embed(text string) []float32
}

// HashEmbedder is a zero-dependency, deterministic feature-hashing embedder
// combining lowercased word tokens and character trigrams, L2-normalized for cosine similarity.
type HashEmbedder struct {
	dims int
}

// NewHashEmbedder constructs a HashEmbedder with the given dimensionality (defaults to 64).
func NewHashEmbedder(dims int) *HashEmbedder {
	if dims <= 0 {
		dims = 64
	}
	return &HashEmbedder{dims: dims}
}

func (e *HashEmbedder) Dims() int { return e.dims }

func (e *HashEmbedder) Embed(text string) []float32 {
	vec := make([]float32, e.dims)
	tokens := tokenize(text)
	for _, tok := range tokens {
		addFeature(vec, "w:"+tok, 2.0)
		// Character trigrams capture morphology and partial word matches.
		if len(tok) >= 3 {
			for i := 0; i <= len(tok)-3; i++ {
				addFeature(vec, "g:"+tok[i:i+3], 0.5)
			}
		}
	}
	normalize(vec)
	return vec
}

func tokenize(text string) []string {
	lower := strings.ToLower(text)
	return strings.FieldsFunc(lower, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
}

func addFeature(vec []float32, feature string, weight float32) {
	h := fnv.New64a()
	_, _ = h.Write([]byte(feature))
	sum := h.Sum64()
	idx := int(sum % uint64(len(vec)))
	sign := float32(1.0)
	if (sum>>63)&1 == 1 {
		sign = -1.0
	}
	vec[idx] += sign * weight
}

func normalize(vec []float32) {
	var sq float64
	for _, v := range vec {
		sq += float64(v) * float64(v)
	}
	if sq == 0 {
		return
	}
	inv := float32(1.0 / math.Sqrt(sq))
	for i := range vec {
		vec[i] *= inv
	}
}

// CosineSimilarity computes the dot product of two equal-length unit-normalized vectors.
func CosineSimilarity(a, b []float32) float64 {
	if len(a) == 0 || len(a) != len(b) {
		return 0
	}
	var dot, normA, normB float64
	for i := range a {
		dot += float64(a[i]) * float64(b[i])
		normA += float64(a[i]) * float64(a[i])
		normB += float64(b[i]) * float64(b[i])
	}
	if normA == 0 || normB == 0 {
		return 0
	}
	return dot / (math.Sqrt(normA) * math.Sqrt(normB))
}
