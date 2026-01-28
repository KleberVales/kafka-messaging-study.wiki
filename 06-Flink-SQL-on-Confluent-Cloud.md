# building real-time stream processing applications with SQL

Flink SQL in Confluent Cloud allows you to create real-time stream processing applications using only SQL queries, without needing to write Java or Scala code. This democratizes access to streaming, making it simpler for data analysts and engineers who already have SQL proficiency.

### Key concepts

- Streams as Tables

   - In Flink SQL, event streams are treated as dynamic tables.

   - Each new event is interpreted as a continuously arriving row.

- Continuous Queries

   - Unlike traditional SQL (which returns a static result), queries in Flink SQL are continuous.

   - The result is updated in real time as new events arrive.

- Integration with Kafka

   - Flink SQL in Confluent Cloud consumes data directly from Kafka topics.

   - Results can be sent to other topics or external systems.

### Steps to build applications

- Define data sources (Source Tables)

   - Create tables linked to Kafka topics.

   - Example:
```sql

CREATE TABLE orders (
  order_id STRING,
  customer_id STRING,
  amount DOUBLE,
  ts TIMESTAMP(3),
  WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'orders',
  'format' = 'json',
  'properties.bootstrap.servers' = 'broker:9092'
);

```

- Apply transformations with SQL

   - Use SELECT, WHERE, GROUP BY, JOIN to filter, enrich, and aggregate data.

   - Example: Calculate total sales per customer in real time:
```sql

SELECT customer_id, SUM(amount) AS total_sales
FROM orders
GROUP BY customer_id;


```

- Define destinations (Sink Tables)

   - Specify where the results will be sent (Kafka, S3, Elasticsearch, etc.).

   - Example:
```sql

CREATE TABLE sales_summary (
  customer_id STRING,
  total_sales DOUBLE
) WITH (
  'connector' = 'kafka',
  'topic' = 'sales_summary',
  'format' = 'json',
  'properties.bootstrap.servers' = 'broker:9092'
);


```

# Including Filtering

Flink SQL allows you to apply real-time filters to data streams arriving from Kafka topics. This is essential for selecting only relevant events, reducing noise, and optimizing downstream processing.


### Key concepts

Continuous filtering: Unlike traditional SQL queries, the filter in Flink SQL is applied continuously across the stream.

WHERE clause: Used to define conditions that determine which events should be processed or discarded.

Efficiency: Applying filters early in the pipeline reduces processing and storage load.


### Practical example of filtering

Suppose we have a table linked to a Kafka topic of requests:

```sql

CREATE TABLE orders (
  order_id STRING,
  customer_id STRING,
  amount DOUBLE,
  ts TIMESTAMP(3),
  WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'orders',
  'format' = 'json',
  'properties.bootstrap.servers' = 'broker:9092'
);


```

Now, we can apply a filter to select only orders above 100 monetary units:

```sql

SELECT order_id, customer_id, amount
FROM orders
WHERE amount > 100;


```

# Transforming

In Flink SQL, transformation means applying operations to incoming events in real time, modifying, reorganizing, or enriching the data so that it is ready for analysis or integration with other systems. It is an essential step in converting raw data into useful information.

### Key concepts

Continuous transformations: Unlike traditional SQL, queries in Flink SQL are continuous and apply transformations in real time.

Common operations: SELECT, CASE, CAST, string functions, mathematical functions, and time functions.

Streams as dynamic tables: Each event is treated as a row that can be transformed instantly.

### Practical examples of transformation

- Data normalization

   - Converting values ​​to a standard format.

```sql

SELECT order_id, UPPER(customer_id) AS customer_id, amount
FROM orders;


```

- Creating new derived fields

   - Calculating metrics or categorizing events.

```sql

SELECT order_id, amount,
       CASE WHEN amount > 100 THEN 'VIP' ELSE 'Regular' END AS customer_type
FROM orders;

```

- Type conversion (casting)

   - Adjust data types for compatibility.

```sql

SELECT order_id, CAST(amount AS DECIMAL(10,2)) AS amount
FROM orders;

```

- Time manipulation

   - Extracting parts of timestamps for temporal analysis.

```sql

SELECT order_id, EXTRACT(HOUR FROM ts) AS order_hour
FROM orders;

```

# Aggregating

Aggregation in Flink SQL means combining multiple real-time events to produce summarized results, such as counts, sums, averages, or derived metrics. It is one of the most powerful features for transforming raw data into actionable insights.

### Key concepts

Continuous queries: aggregations are applied in real time, updating results as new events arrive.

Grouping by key (GROUP BY): allows calculating metrics by categories (e.g., customer, region, product).

Aggregation functions: include COUNT, SUM, AVG, MIN, MAX, and custom functions.

Windowing: aggregations can be applied to time windows (e.g., by minute, hour, day).


### Practical examples of aggregation

Order count per customer
```sql

SELECT customer_id, COUNT(*) AS total_orders
FROM orders
GROUP BY customer_id;

```

Total sales values ​​by region

```sql

SELECT region, SUM(amount) AS total_sales
FROM orders
GROUP BY region;

```

Average order value per minute (with time window)

```sql

SELECT TUMBLE_START(ts, INTERVAL '1' MINUTE) AS window_start,
       AVG(amount) AS avg_order_value
FROM orders
GROUP BY TUMBLE(ts, INTERVAL '1' MINUTE);

```

# Joining

Joins in Flink SQL allow you to combine data from different streams or KTables in real time. This operation is essential for enriching events, correlating information, and generating more complete insights from multiple data sources.

### Supported Join Types

- Inner Join

   - Returns only records that have a match in both tables/streams.

   - Example: joining orders with existing customers.

- Left/Right Outer Join

   - Returns all records from one table, even if there is no match in the other.

   - Example: listing all customers, even those without orders.

- Full Outer Join

   - Returns all records from both tables, with or without a match.

- Temporal Joins

   - Allows correlating events based on time, using windows.

   - Example: correlating ad clicks with purchases made within 10 minutes.











