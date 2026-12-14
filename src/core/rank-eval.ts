import type { SearchHit } from "./types.js";

export interface RankEvaluationRating {
  _index: string;
  _id: string;
  rating: number;
}

export type RankEvaluationMetricName =
  | "precision"
  | "recall"
  | "mean_reciprocal_rank"
  | "dcg"
  | "expected_reciprocal_rank";

function ratingKey(index: string, id: string): string {
  return `${index}\u0000${id}`;
}

function discountedGain(rating: number, rank: number): number {
  return (2 ** rating - 1) / Math.log2(rank + 1);
}

export interface RankEvaluationResult {
  metric_score: number;
  metric_details: Record<string, unknown>;
  hits: Array<{ hit: Record<string, unknown>; rating: number | null }>;
  unrated_docs: Array<{ _index: string; _id: string }>;
}

export function evaluateRankMetric(
  name: RankEvaluationMetricName,
  metric: Record<string, unknown>,
  hits: SearchHit[],
  ratings: RankEvaluationRating[],
): RankEvaluationResult {
  const byDocument = new Map(ratings.map((rating) => [ratingKey(rating._index, rating._id), rating.rating]));
  const judgedRatings = hits.map((hit) => byDocument.get(ratingKey(hit._index, hit._id)));
  const unratedDocs = hits.flatMap((hit) => byDocument.has(ratingKey(hit._index, hit._id))
    ? []
    : [{ _index: hit._index, _id: hit._id }]);
  const evaluatedHits = hits.map((hit) => ({
    hit: {
      _index: hit._index,
      _id: hit._id,
      _score: hit._score,
      ...(hit._source === undefined ? {} : { _source: hit._source }),
    },
    rating: byDocument.get(ratingKey(hit._index, hit._id)) ?? null,
  }));
  const relevantThreshold = Number(metric.relevant_rating_threshold ?? 1);
  const relevantRetrieved = judgedRatings.filter((rating) => rating !== undefined && rating >= relevantThreshold).length;
  let metricScore = 0;
  let metricDetails: Record<string, unknown>;

  if (name === "precision") {
    const docsRetrieved = metric.ignore_unlabeled === true
      ? judgedRatings.filter((rating) => rating !== undefined).length
      : hits.length;
    metricScore = docsRetrieved === 0 ? 0 : relevantRetrieved / docsRetrieved;
    metricDetails = { relevant_docs_retrieved: relevantRetrieved, docs_retrieved: docsRetrieved };
  } else if (name === "recall") {
    const relevantTotal = ratings.filter((rating) => rating.rating >= relevantThreshold).length;
    metricScore = relevantTotal === 0 ? 0 : relevantRetrieved / relevantTotal;
    metricDetails = { relevant_docs_retrieved: relevantRetrieved, relevant_docs: relevantTotal };
  } else if (name === "mean_reciprocal_rank") {
    const firstRelevant = judgedRatings.findIndex((rating) => rating !== undefined && rating >= relevantThreshold);
    const firstRelevantRank = firstRelevant < 0 ? -1 : firstRelevant + 1;
    metricScore = firstRelevantRank < 0 ? 0 : 1 / firstRelevantRank;
    metricDetails = { first_relevant: firstRelevantRank };
  } else if (name === "dcg") {
    const unknownDocRating = metric.unknown_doc_rating;
    let rank = 1;
    let dcg = 0;
    for (const rating of judgedRatings) {
      const value = rating ?? (typeof unknownDocRating === "number" ? unknownDocRating : undefined);
      if (value !== undefined) dcg += discountedGain(value, rank);
      rank += 1;
    }

    let idealDcg = 0;
    if (metric.normalize === true) {
      const idealRatings = ratings.map((rating) => rating.rating).sort((left, right) => right - left);
      idealDcg = idealRatings.slice(0, Number(metric.k ?? 10)).reduce((sum, rating, index) => sum + discountedGain(rating, index + 1), 0);
      metricScore = idealDcg === 0 ? 0 : dcg / idealDcg;
    } else {
      metricScore = dcg;
    }
    metricDetails = {
      dcg,
      ...(idealDcg === 0 ? {} : { ideal_dcg: idealDcg, normalized_dcg: dcg / idealDcg }),
      unrated_docs: unratedDocs.length,
    };
  } else {
    const maximumRelevance = Number(metric.maximum_relevance);
    const unknownDocRating = metric.unknown_doc_rating;
    let continuationProbability = 1;
    let rank = 1;
    for (const rating of judgedRatings) {
      const value = rating ?? (typeof unknownDocRating === "number" ? unknownDocRating : undefined);
      if (value !== undefined) {
        const probabilityOfRelevance = (2 ** value - 1) / (2 ** maximumRelevance);
        metricScore += continuationProbability * probabilityOfRelevance / rank;
        continuationProbability *= 1 - probabilityOfRelevance;
      }
      rank += 1;
    }
    metricDetails = { unrated_docs: unratedDocs.length };
  }

  return {
    metric_score: metricScore,
    metric_details: { [name]: metricDetails },
    hits: evaluatedHits,
    unrated_docs: unratedDocs,
  };
}

export function combineRankEvaluationScores(scores: number[]): number {
  return scores.length === 0 ? 0 : scores.reduce((sum, score) => sum + score, 0) / scores.length;
}
