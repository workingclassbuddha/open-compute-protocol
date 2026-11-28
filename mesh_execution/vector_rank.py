"""Bounded cosine ranking for embedding pipelines."""

from math import isfinite, sqrt

VECTOR_RANK = "ai.vector_rank"
MAX_DIMENSIONS = 256
MAX_CANDIDATES = 32


def _vector(value, dimensions=None):
    if (
        not isinstance(value, list)
        or not 1 <= len(value) <= MAX_DIMENSIONS
        or (dimensions is not None and len(value) != dimensions)
        or any(type(item) not in (int, float) or not -1_000_000 <= item <= 1_000_000 for item in value)
    ):
        raise ValueError("Vectors must contain 1–256 finite numbers of matching length.")
    return value


def validate_vectors(query, candidates):
    query = _vector(query)
    if not isinstance(candidates, list) or not 1 <= len(candidates) <= MAX_CANDIDATES:
        raise ValueError("Provide between 1 and 32 candidate vectors.")
    return {"query": query, "candidates": [_vector(item, len(query)) for item in candidates]}


def rank_vectors(query, candidates):
    def norm(vector):
        return sqrt(sum(value * value for value in vector))

    query_norm = norm(query)
    ranking = []
    for index, vector in enumerate(candidates):
        denominator = query_norm * norm(vector)
        score = sum(left * right for left, right in zip(query, vector)) / denominator if denominator else 0
        ranking.append({"index": index, "score": max(-1, min(1, score))})
    return sorted(ranking, key=lambda item: (-item["score"], item["index"]))


def validate_ranking(value, size):
    if not isinstance(value, list) or len(value) != size:
        raise ValueError("The receiver returned an invalid ranking.")
    indices = set()
    previous = None
    for entry in value:
        if not isinstance(entry, dict):
            raise ValueError("The receiver returned an invalid ranking.")
        index, score = entry.get("index"), entry.get("score")
        if (
            type(index) is not int
            or not 0 <= index < size
            or index in indices
            or type(score) not in (int, float)
            or not -1 <= score <= 1
            or not isfinite(score)
        ):
            raise ValueError("The receiver returned an invalid ranking.")
        key = (-score, index)
        if previous is not None and key < previous:
            raise ValueError("The receiver returned an unsorted ranking.")
        previous = key
        indices.add(index)
    return [{"index": entry["index"], "score": entry["score"]} for entry in value]
