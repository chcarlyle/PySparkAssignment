# IDS 706 Assignment 11
### Data
This is a data set of flights from 2024, specifically focused on delays. The data set is about 7 million rows and 1.31GB
Obtained from Kaggle: https://www.kaggle.com/datasets/hrishitpatil/flight-data-2024

### Pipeline Description
The pipeline ingests the flights table, prunes to the needed columns, and applies early filters (cancelled = 0, origin = 'JFK', distance > 0). It derives features with withColumn (departure hour from crs_dep_time, a 15-minute delay flag, and a human-readable route), then repartitions by day_of_week and dep_hour to align data with the grouping keys. A single complex aggregation computes volume and quality KPIs per day_of_week × dep_hour—including mean/STD of arrival delay, percentile_approx (p90) for tail risk, delay rate (>15 min), and on-time rate—followed by a sort on the worst-case metrics. Results are written to Parquet, partitioned by day_of_week for efficient downstream reads, and the main DataFrame is registered as a temp view so the same logic can also be run in SQL.


### Performance Analysis
The pipeline is optimized around three core principles: push less data, shuffle less data, and reuse work. It applies filters (cancelled = 0, origin = 'JFK', and distance > 0) at the top of the execution plan, which allows Spark’s Catalyst optimizer to push those predicates directly into the scan phase and prune unnecessary columns. This ensures that only the needed data is read and transformed, minimizing the volume of records moving through the DAG. The heaviest computation occurs in the GROUP BY aggregations within the SQL queries; by aligning partitioning keys (day_of_week, dep_hour) with the grouping logic, the pipeline reduces shuffle overhead and data skew. Sorting is deferred until after aggregation, which prevents large-scale sorts on raw data and improves runtime efficiency.

Spark further optimizes execution by combining multiple computations into a single wide transformation—calculating avg, stddev, percentile_approx, and custom delay rates in one pass instead of multiple scans. Derivations using withColumn are applied before aggregation, so no additional stages are required to compute features later. When both SQL queries reuse the same flights_jfk view, caching this filtered DataFrame or table prevents repeated I/O and recomputation, letting Spark serve later queries from memory instead of re-scanning the source. This is visible in the Spark UI as significantly lower shuffle read times and fewer task re-executions during repeated actions.

Finally, results are written as Parquet, partitioned by day_of_week, enabling partition pruning and predicate pushdown for future queries (for example, analyzing only weekend flights). Any residual bottlenecks are primarily from shuffle operations in the wide aggregations, particularly when certain time periods or routes dominate. Adaptive Query Execution (AQE), enabled by default in Databricks, mitigates this by coalescing small partitions and rebalancing skewed tasks. The result is an efficient, modular pipeline that balances clarity, performance, and reuse for both DataFrame and SQL-based analysis.


### Findings
The analysis revealed that flight delays at JFK vary strongly by departure hour and day of week—early morning and late-night flights tend to perform better, while peak midday hours have higher p90 delay values. The logistic regression model achieved an AUC of 0.93, demonstrating strong predictive performance in classifying flights likely to be delayed more than 15 minutes. This suggests that features like dep_delay, distance, and dep_hour are highly informative for predicting late arrivals. Overall, the combined descriptive and predictive approach provides both operational insights (when delays are most likely) and a data-driven model capable of anticipating future disruptions.


### Screenshots
#### Pipeline Explain
![Query_Explanation](pipeline_explain.png)
#### Output from pipeline showing execution
![PipelineExecution](pipelineout.png)
#### SQL Query Pipeline 1
![Query1](SQLQuery1.png)
#### SQL Query Pipeline 2
![Query2](SQLQuery2.png)