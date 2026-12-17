import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";
import { shardForDocument } from "../dist/core/routing.js";
import { listenElasticsearchServer } from "../dist/index.js";

async function closeServer(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

test("pipeline and weighted-average aggregations compute scripts, filter buckets, and reduce metric outputs", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-pipeline-aggregations-"));
  let engine;
  let server;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "pipeline-aggregations-test", undefined, join(dataPath, "config"));
    await engine.createIndex("sales", {
      settings: { number_of_shards: 2, number_of_replicas: 0 },
      mappings: {
        properties: {
          date: { type: "date" },
          level: { type: "integer" },
          amount: { type: "double" },
        },
      },
    });
    const metadata = engine.getIndex("sales");
    const idsByShard = [0, 1].map((shardId) => {
      let candidate = 0;
      return () => {
        while (shardForDocument(metadata, `sale-${candidate}`) !== shardId) candidate += 1;
        const id = `sale-${candidate}`;
        candidate += 1;
        return id;
      };
    });
    const documents = [
      [0, { date: "2025-01-01T00:00:00Z", level: 1, amount: 10 }],
      [0, { date: "2025-01-15T00:00:00Z", level: 1, amount: 5 }],
      [1, { date: "2025-02-01T00:00:00Z", level: 3, amount: 20 }],
      [1, { date: "2025-03-01T00:00:00Z", level: 3, amount: 15 }],
    ];
    for (const [shardId, source] of documents) await engine.indexDocument("sales", idsByShard[shardId](), source);
    await engine.putStoredScript("scale-sales", {
      lang: "painless",
      source: "params.sales * params.factor",
    });

    const request = {
      size: 0,
      aggs: {
        monthly: {
          date_histogram: { field: "date", calendar_interval: "month" },
          aggs: {
            sales: { sum: { field: "amount" } },
            weighted_sales: {
              weighted_avg: { value: { field: "amount" }, weight: { field: "level" } },
            },
            sales_per_day: {
              bucket_script: {
                buckets_path: { sales: "sales", days: "_count" },
                script: "params.sales / params.days",
              },
            },
            sales_change: { derivative: { buckets_path: "sales", format: "0.00" } },
            sales_change_per_day: { derivative: { buckets_path: "sales", unit: "day", format: "0.00" } },
            second_order_sales_change: { derivative: { buckets_path: "sales_change" } },
          },
        },
        selected_monthly: {
          date_histogram: { field: "date", calendar_interval: "month" },
          aggs: {
            sales: { sum: { field: "amount" } },
            scaled_sales: {
              bucket_script: {
                buckets_path: { sales: "sales" },
                script: { id: "scale-sales", params: { factor: 3 } },
                format: "0.00",
              },
            },
            high_sales: {
              bucket_selector: {
                buckets_path: { sales: "sales" },
                script: "params.sales >= 20",
              },
            },
          },
        },
        sorted_monthly: {
          date_histogram: { field: "date", calendar_interval: "month" },
          aggs: {
            sales: { sum: { field: "amount" } },
            sort_buckets: {
              bucket_sort: {
                sort: [{ sales: { order: "desc" } }, { _key: "asc" }],
                from: 1,
                size: 1,
              },
            },
          },
        },
        filtered_sorted_monthly: {
          date_histogram: { field: "date", calendar_interval: "month" },
          aggs: {
            sales: { sum: { field: "amount" } },
            exclude_peak: {
              bucket_selector: {
                buckets_path: { sales: "sales" },
                script: "params.sales < 20",
              },
            },
            sort_buckets: {
              bucket_sort: {
                sort: [{ sales: { order: "desc" } }, { _key: "asc" }],
                size: 1,
              },
            },
          },
        },
        sorted_named_levels: {
          filters: {
            filters: {
              lower: { term: { level: 1 } },
              upper: { term: { level: 3 } },
            },
          },
          aggs: {
            sales: { sum: { field: "amount" } },
            sort_buckets: { bucket_sort: { sort: [{ sales: "desc" }], size: 1 } },
          },
        },
        weighted_sales: {
          weighted_avg: {
            value: { field: "amount" },
            weight: { field: "level" },
            format: "0.00",
          },
        },
        scripted_weighted_sales: {
          weighted_avg: {
            value: { script: "doc['amount'].value * 2" },
            weight: { field: "level" },
          },
        },
        missing_weighted_sales: {
          weighted_avg: {
            value: { field: "missing_amount", missing: 10 },
            weight: { field: "level" },
          },
        },
        sum_monthly: { sum_bucket: { buckets_path: "monthly>sales" } },
        average_monthly: { avg_bucket: { buckets_path: "monthly>sales" } },
        selected_sales_total: { sum_bucket: { buckets_path: "selected_monthly>sales" } },
        sorted_sales_total: { sum_bucket: { buckets_path: "sorted_monthly>sales" } },
        filtered_sorted_sales_total: { sum_bucket: { buckets_path: "filtered_sorted_monthly>sales" } },
        sorted_named_sales_total: { sum_bucket: { buckets_path: "sorted_named_levels>sales" } },
        minimum_monthly: { min_bucket: { buckets_path: "monthly>sales" } },
        maximum_monthly: { max_bucket: { buckets_path: "monthly>sales" } },
        summary_monthly: { stats_bucket: { buckets_path: "monthly>sales", format: "0.00" } },
        extended_monthly: { extended_stats_bucket: { buckets_path: "monthly>sales", sigma: 1, format: "0.00" } },
        percentiles_monthly: { percentiles_bucket: { buckets_path: "monthly>sales", percents: [0, 50, 75, 100], keyed: false, format: "0.00" } },
        formatted_sum: { sum_bucket: { buckets_path: "monthly>sales", format: "0.00" } },
        level_buckets: {
          histogram: { field: "level", interval: 1 },
          aggs: {
            sales: { sum: { field: "amount" } },
            sales_plus_five: {
              bucket_script: {
                buckets_path: { sales: "sales" },
                script: "params.sales + 5",
                gap_policy: "insert_zeros",
              },
            },
            cumulative_sales: {
              cumulative_sum: { buckets_path: "sales", format: "0.00" },
            },
            sales_change: {
              serial_diff: { buckets_path: "sales", gap_policy: "insert_zeros", format: "0.00" },
            },
            two_period_sales_change: {
              serial_diff: { buckets_path: "sales", gap_policy: "insert_zeros", lag: 2 },
            },
          },
        },
        average_levels_skipping_gaps: { avg_bucket: { buckets_path: "level_buckets>sales", gap_policy: "skip" } },
        average_levels_inserting_zeros: { avg_bucket: { buckets_path: "level_buckets>sales", gap_policy: "insert_zeros" } },
        sum_cumulative_sales: { sum_bucket: { buckets_path: "level_buckets>cumulative_sales.value", gap_policy: "keep_values" } },
        sparse_monthly: {
          filter: { range: { amount: { lt: 20 } } },
          aggs: {
            monthly: {
              date_histogram: { field: "date", calendar_interval: "month" },
              aggs: {
                sales: { sum: { field: "amount" } },
                cumulative_sales: { cumulative_sum: { buckets_path: "sales" } },
                sales_change: { derivative: { buckets_path: "sales" } },
                sales_change_with_zero: { derivative: { buckets_path: "sales", gap_policy: "insert_zeros" } },
              },
            },
          },
        },
      },
    };
    const result = engine.search("sales", request);
    assert.deepEqual(result.aggregations.monthly.buckets.map((bucket) => bucket.sales_per_day.value), [7.5, 20, 15]);
    assert.deepEqual(result.aggregations.monthly.buckets.map((bucket) => bucket.weighted_sales.value), [7.5, 20, 15]);
    assert.equal(Object.hasOwn(result.aggregations.monthly.buckets[0], "sales_change"), false);
    assert.deepEqual(result.aggregations.monthly.buckets.slice(1).map((bucket) => bucket.sales_change), [
      { value: 5, value_as_string: "5.00" },
      { value: -5, value_as_string: "-5.00" },
    ]);
    assert.equal(result.aggregations.monthly.buckets[1].sales_change_per_day.normalized_value, 5 / 31);
    assert.equal(result.aggregations.monthly.buckets[1].sales_change_per_day.normalized_value_as_string, "0.16");
    assert.equal(result.aggregations.monthly.buckets[2].sales_change_per_day.normalized_value, -5 / 28);
    assert.deepEqual(result.aggregations.monthly.buckets[2].second_order_sales_change, { value: -10 });
    assert.equal(result.aggregations.selected_monthly.buckets.length, 1);
    assert.equal(result.aggregations.selected_sales_total.value, 20);
    assert.equal(result.aggregations.selected_monthly.buckets[0].key_as_string, "2025-02-01T00:00:00.000Z");
    assert.deepEqual(result.aggregations.selected_monthly.buckets[0].scaled_sales, { value: 60, value_as_string: "60.00" });
    assert.equal(Object.hasOwn(result.aggregations.selected_monthly.buckets[0], "high_sales"), false);
    assert.equal(result.aggregations.sorted_monthly.buckets.length, 1);
    assert.equal(result.aggregations.sorted_monthly.buckets[0].key_as_string, "2025-01-01T00:00:00.000Z");
    assert.equal(result.aggregations.sorted_sales_total.value, 15);
    assert.equal(result.aggregations.filtered_sorted_monthly.buckets.length, 1);
    assert.equal(result.aggregations.filtered_sorted_monthly.buckets[0].key_as_string, "2025-01-01T00:00:00.000Z");
    assert.equal(Object.hasOwn(result.aggregations.filtered_sorted_monthly.buckets[0], "exclude_peak"), false);
    assert.equal(result.aggregations.filtered_sorted_sales_total.value, 15);
    assert.deepEqual(Object.keys(result.aggregations.sorted_named_levels.buckets), ["upper"]);
    assert.equal(result.aggregations.sorted_named_sales_total.value, 35);
    assert.deepEqual(result.aggregations.weighted_sales, { value: 15, value_as_string: "15.00" });
    assert.equal(result.aggregations.scripted_weighted_sales.value, 30);
    assert.equal(result.aggregations.missing_weighted_sales.value, 10);
    assert.deepEqual(result.aggregations.level_buckets.buckets.map((bucket) => bucket.sales_plus_five.value), [20, 5, 40]);
    assert.deepEqual(result.aggregations.level_buckets.buckets.map((bucket) => bucket.cumulative_sales), [
      { value: 15, value_as_string: "15.00" },
      { value: 15, value_as_string: "15.00" },
      { value: 50, value_as_string: "50.00" },
    ]);
    assert.equal(Object.hasOwn(result.aggregations.level_buckets.buckets[0], "sales_change"), false);
    assert.deepEqual(result.aggregations.level_buckets.buckets.slice(1).map((bucket) => bucket.sales_change), [
      { value: -15, value_as_string: "-15.00" },
      { value: 35, value_as_string: "35.00" },
    ]);
    assert.equal(Object.hasOwn(result.aggregations.level_buckets.buckets[1], "two_period_sales_change"), false);
    assert.equal(result.aggregations.level_buckets.buckets[2].two_period_sales_change.value, 20);
    assert.equal(result.aggregations.sum_cumulative_sales.value, 80);
    assert.deepEqual(result.aggregations.sparse_monthly.monthly.buckets.map((bucket) => bucket.doc_count), [2, 0, 1]);
    assert.deepEqual(result.aggregations.sparse_monthly.monthly.buckets.map((bucket) => bucket.cumulative_sales.value), [15, 15, 30]);
    assert.equal(Object.hasOwn(result.aggregations.sparse_monthly.monthly.buckets[2], "sales_change"), false);
    assert.deepEqual(result.aggregations.sparse_monthly.monthly.buckets.map((bucket) => bucket.sales_change_with_zero?.value), [undefined, -15, 15]);
    assert.equal(result.aggregations.sum_monthly.value, 50);
    assert.equal(result.aggregations.average_monthly.value, 50 / 3);
    assert.equal(result.aggregations.minimum_monthly.value, 15);
    assert.equal(result.aggregations.maximum_monthly.value, 20);
    assert.deepEqual(result.aggregations.summary_monthly, {
      count: 3, min: 15, max: 20, avg: 50 / 3, sum: 50,
      min_as_string: "15.00", max_as_string: "20.00", avg_as_string: "16.67", sum_as_string: "50.00",
    });
    assert.equal(result.aggregations.extended_monthly.count, 3);
    assert.equal(result.aggregations.extended_monthly.avg_as_string, "16.67");
    assert.equal(result.aggregations.extended_monthly.std_deviation_bounds.upper, 50 / 3 + Math.sqrt(50 / 9));
    assert.deepEqual(result.aggregations.percentiles_monthly.values, [
      { key: 0, value: 15, value_as_string: "15.00" },
      { key: 50, value: 15, value_as_string: "15.00" },
      { key: 75, value: 20, value_as_string: "20.00" },
      { key: 100, value: 20, value_as_string: "20.00" },
    ]);
    assert.deepEqual(result.aggregations.formatted_sum, { value: 50, value_as_string: "50.00" });
    assert.equal(result.aggregations.average_levels_skipping_gaps.value, 25);
    assert.equal(result.aggregations.average_levels_inserting_zeros.value, 50 / 3);
    assert.throws(() => engine.search("sales", {
      size: 0,
      aggs: { invalid: { sum_bucket: { buckets_path: "not_found>sales" } } },
    }), (error) => error.statusCode === 400 && /not_found/u.test(error.message));
    assert.throws(() => engine.search("sales", {
      size: 0,
      aggs: {
        invalid: {
          bucket_script: {
            buckets_path: { sales: "sales" },
            script: "params.sales",
          },
        },
      },
    }), (error) => error.statusCode === 400 && /inside a multi-bucket aggregation/u.test(error.message));
    assert.throws(() => engine.search("sales", {
      size: 0,
      aggs: {
        invalid: {
          weighted_avg: {
            value: { field: "date" },
            weight: { field: "level" },
          },
        },
      },
    }), (error) => error.statusCode === 400 && /must be numeric/u.test(error.message));
    assert.throws(() => engine.search("sales", {
      size: 0,
      aggs: {
        invalid: {
          terms: { field: "level" },
          aggs: {
            sales: { sum: { field: "amount" } },
            running_sales: { cumulative_sum: { buckets_path: "sales" } },
          },
        },
      },
    }), (error) => error.statusCode === 400 && /histogram or date_histogram/u.test(error.message));
    assert.throws(() => engine.search("sales", {
      size: 0,
      aggs: {
        invalid: {
          terms: { field: "level" },
          aggs: {
            sales: { sum: { field: "amount" } },
            sales_change: { derivative: { buckets_path: "sales" } },
          },
        },
      },
    }), (error) => error.statusCode === 400 && /histogram or date_histogram/u.test(error.message));
    assert.throws(() => engine.search("sales", {
      size: 0,
      aggs: {
        invalid: {
          date_histogram: { field: "date", calendar_interval: "month", min_doc_count: 1 },
          aggs: {
            sales: { sum: { field: "amount" } },
            sales_change: { derivative: { buckets_path: "sales" } },
          },
        },
      },
    }), (error) => error.statusCode === 400 && /min_doc_count/u.test(error.message));
    assert.throws(() => engine.search("sales", {
      size: 0,
      aggs: {
        invalid: {
          date_histogram: { field: "date", calendar_interval: "month" },
          aggs: {
            sales: { sum: { field: "amount" } },
            sales_change: { derivative: { buckets_path: ["sales", "sales"] } },
          },
        },
      },
    }), (error) => error.statusCode === 400 && /one non-empty.*buckets_path/u.test(error.message));
    assert.throws(() => engine.search("sales", {
      size: 0,
      aggs: {
        monthly: {
          date_histogram: { field: "date", calendar_interval: "month" },
          aggs: {
            sales: { sum: { field: "amount" } },
            sales_change: { derivative: { buckets_path: "not_found" } },
          },
        },
      },
    }), (error) => error.statusCode === 400 && /not_found/u.test(error.message));
    assert.throws(() => engine.search("sales", {
      size: 0,
      aggs: {
        monthly: {
          date_histogram: { field: "date", calendar_interval: "month" },
          aggs: {
            sales: { sum: { field: "amount" } },
            sales_change: { derivative: { buckets_path: "sales", unit: "fortnight" } },
          },
        },
      },
    }), (error) => error.statusCode === 400 && /unit/u.test(error.message));
    assert.throws(() => engine.search("sales", {
      size: 0,
      aggs: {
        invalid: {
          terms: { field: "level" },
          aggs: {
            sales: { sum: { field: "amount" } },
            sales_change: { serial_diff: { buckets_path: "sales" } },
          },
        },
      },
    }), (error) => error.statusCode === 400 && /histogram or date_histogram/u.test(error.message));

    await engine.close();
    engine = undefined;
    server = await listenElasticsearchServer({
      dataPath,
      clusterName: "pipeline-aggregations-test",
      host: "127.0.0.1",
      port: 0,
      transportHost: "127.0.0.1",
      transportPort: 0,
      securityEnabled: false,
      httpTls: false,
      transportTls: false,
    });
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const response = await fetch(`http://127.0.0.1:${address.port}/sales/_search`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        size: 0,
        aggs: {
          monthly: {
            date_histogram: { field: "date", calendar_interval: "month" },
            aggs: {
              sales: { sum: { field: "amount" } },
              weighted_sales: {
                weighted_avg: { value: { field: "amount" }, weight: { field: "level" } },
              },
              sales_per_day: {
                bucket_script: {
                  buckets_path: { sales: "sales", days: "_count" },
                  script: "params.sales / params.days",
                },
              },
              sales_change: { derivative: { buckets_path: "sales", format: "0.00" } },
              sales_change_per_day: { derivative: { buckets_path: "sales", unit: "day", format: "0.00" } },
              second_order_sales_change: { derivative: { buckets_path: "sales_change" } },
            },
          },
          selected_monthly: {
            date_histogram: { field: "date", calendar_interval: "month" },
            aggs: {
              sales: { sum: { field: "amount" } },
              scaled_sales: {
                bucket_script: {
                  buckets_path: { sales: "sales" },
                  script: { id: "scale-sales", params: { factor: 3 } },
                },
              },
              high_sales: {
                bucket_selector: {
                  buckets_path: { sales: "sales" },
                  script: "params.sales >= 20",
                },
              },
            },
          },
          sorted_monthly: {
            date_histogram: { field: "date", calendar_interval: "month" },
            aggs: {
              sales: { sum: { field: "amount" } },
              sort_buckets: {
                bucket_sort: {
                  sort: [{ sales: { order: "desc" } }, { _key: "asc" }],
                  from: 1,
                  size: 1,
                },
              },
            },
          },
          filtered_sorted_monthly: {
            date_histogram: { field: "date", calendar_interval: "month" },
            aggs: {
              sales: { sum: { field: "amount" } },
              exclude_peak: {
                bucket_selector: {
                  buckets_path: { sales: "sales" },
                  script: "params.sales < 20",
                },
              },
              sort_buckets: {
                bucket_sort: {
                  sort: [{ sales: { order: "desc" } }, { _key: "asc" }],
                  size: 1,
                },
              },
            },
          },
          sorted_named_levels: {
            filters: {
              filters: {
                lower: { term: { level: 1 } },
                upper: { term: { level: 3 } },
              },
            },
            aggs: {
              sales: { sum: { field: "amount" } },
              sort_buckets: { bucket_sort: { sort: [{ sales: "desc" }], size: 1 } },
            },
          },
          weighted_sales: {
            weighted_avg: {
              value: { field: "amount" },
              weight: { field: "level" },
              format: "0.00",
            },
          },
          scripted_weighted_sales: {
            weighted_avg: {
              value: { script: "doc['amount'].value * 2" },
              weight: { field: "level" },
            },
          },
          missing_weighted_sales: {
            weighted_avg: {
              value: { field: "missing_amount", missing: 10 },
              weight: { field: "level" },
            },
          },
          level_buckets: {
            histogram: { field: "level", interval: 1 },
            aggs: {
              sales: { sum: { field: "amount" } },
              cumulative_sales: { cumulative_sum: { buckets_path: "sales", format: "0.00" } },
              sales_change: { serial_diff: { buckets_path: "sales", gap_policy: "insert_zeros", format: "0.00" } },
              two_period_sales_change: { serial_diff: { buckets_path: "sales", gap_policy: "insert_zeros", lag: 2 } },
            },
          },
          sum_monthly: { sum_bucket: { buckets_path: "monthly>sales" } },
          average_monthly: { avg_bucket: { buckets_path: "monthly>sales" } },
          selected_sales_total: { sum_bucket: { buckets_path: "selected_monthly>sales" } },
          sorted_sales_total: { sum_bucket: { buckets_path: "sorted_monthly>sales" } },
          filtered_sorted_sales_total: { sum_bucket: { buckets_path: "filtered_sorted_monthly>sales" } },
          sorted_named_sales_total: { sum_bucket: { buckets_path: "sorted_named_levels>sales" } },
          sum_cumulative_sales: { sum_bucket: { buckets_path: "level_buckets>cumulative_sales.value", gap_policy: "keep_values" } },
          sparse_monthly: {
            filter: { range: { amount: { lt: 20 } } },
            aggs: {
              monthly: {
                date_histogram: { field: "date", calendar_interval: "month" },
                aggs: {
                  sales: { sum: { field: "amount" } },
                  cumulative_sales: { cumulative_sum: { buckets_path: "sales" } },
                  sales_change: { derivative: { buckets_path: "sales" } },
                  sales_change_with_zero: { derivative: { buckets_path: "sales", gap_policy: "insert_zeros" } },
                },
              },
            },
          },
        },
      }),
    });
    const responseBody = await response.json();
    assert.equal(response.status, 200, JSON.stringify(responseBody));
    assert.equal(responseBody.aggregations.monthly.buckets.length, 3);
    assert.equal(responseBody.aggregations.sum_monthly.value, 50);
    assert.equal(responseBody.aggregations.average_monthly.value, 50 / 3);
    assert.deepEqual(responseBody.aggregations.monthly.buckets.map((bucket) => bucket.sales_per_day.value), [7.5, 20, 15]);
    assert.deepEqual(responseBody.aggregations.monthly.buckets.slice(1).map((bucket) => bucket.sales_change.value), [5, -5]);
    assert.equal(responseBody.aggregations.monthly.buckets[1].sales_change_per_day.normalized_value, 5 / 31);
    assert.equal(responseBody.aggregations.monthly.buckets[2].second_order_sales_change.value, -10);
    assert.deepEqual(responseBody.aggregations.monthly.buckets.map((bucket) => bucket.weighted_sales.value), [7.5, 20, 15]);
    assert.equal(responseBody.aggregations.selected_monthly.buckets.length, 1);
    assert.equal(responseBody.aggregations.selected_sales_total.value, 20);
    assert.equal(responseBody.aggregations.selected_monthly.buckets[0].scaled_sales.value, 60);
    assert.equal(Object.hasOwn(responseBody.aggregations.selected_monthly.buckets[0], "high_sales"), false);
    assert.equal(responseBody.aggregations.sorted_monthly.buckets.length, 1);
    assert.equal(responseBody.aggregations.sorted_monthly.buckets[0].key_as_string, "2025-01-01T00:00:00.000Z");
    assert.equal(responseBody.aggregations.sorted_sales_total.value, 15);
    assert.equal(responseBody.aggregations.filtered_sorted_monthly.buckets.length, 1);
    assert.equal(responseBody.aggregations.filtered_sorted_monthly.buckets[0].key_as_string, "2025-01-01T00:00:00.000Z");
    assert.equal(Object.hasOwn(responseBody.aggregations.filtered_sorted_monthly.buckets[0], "exclude_peak"), false);
    assert.equal(responseBody.aggregations.filtered_sorted_sales_total.value, 15);
    assert.deepEqual(Object.keys(responseBody.aggregations.sorted_named_levels.buckets), ["upper"]);
    assert.equal(responseBody.aggregations.sorted_named_sales_total.value, 35);
    assert.deepEqual(responseBody.aggregations.weighted_sales, { value: 15, value_as_string: "15.00" });
    assert.equal(responseBody.aggregations.scripted_weighted_sales.value, 30);
    assert.equal(responseBody.aggregations.missing_weighted_sales.value, 10);
    assert.deepEqual(responseBody.aggregations.level_buckets.buckets.map((bucket) => bucket.cumulative_sales), [
      { value: 15, value_as_string: "15.00" },
      { value: 15, value_as_string: "15.00" },
      { value: 50, value_as_string: "50.00" },
    ]);
    assert.equal(Object.hasOwn(responseBody.aggregations.level_buckets.buckets[0], "sales_change"), false);
    assert.deepEqual(responseBody.aggregations.level_buckets.buckets.slice(1).map((bucket) => bucket.sales_change), [
      { value: -15, value_as_string: "-15.00" },
      { value: 35, value_as_string: "35.00" },
    ]);
    assert.equal(Object.hasOwn(responseBody.aggregations.level_buckets.buckets[1], "two_period_sales_change"), false);
    assert.equal(responseBody.aggregations.level_buckets.buckets[2].two_period_sales_change.value, 20);
    assert.equal(responseBody.aggregations.sum_cumulative_sales.value, 80);
    assert.deepEqual(responseBody.aggregations.sparse_monthly.monthly.buckets.map((bucket) => bucket.doc_count), [2, 0, 1]);
    assert.deepEqual(responseBody.aggregations.sparse_monthly.monthly.buckets.map((bucket) => bucket.cumulative_sales.value), [15, 15, 30]);
    assert.equal(Object.hasOwn(responseBody.aggregations.sparse_monthly.monthly.buckets[2], "sales_change"), false);
    assert.deepEqual(responseBody.aggregations.sparse_monthly.monthly.buckets.map((bucket) => bucket.sales_change_with_zero?.value), [undefined, -15, 15]);
  } finally {
    if (server) await closeServer(server);
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});
