> **Reference only.** This is the upstream assignment brief. It describes course requirements, not the verified status of this repository. See [README.md](../README.md) and [module4_demo_runbook.md](module4_demo_runbook.md) for what is currently implemented and verified.

# Guidelines for Milestone Project

## I. Objectives and General Requirements

The milestone project requires students to build a complete big data processing system, applying learned knowledge to solve a real-world problem. Students must implement one of two architectural models: **Lambda Architecture** or **Kappa Architecture**, and build an **end-to-end data pipeline** (ingestion → processing → storage → visualization).

### Technical Requirements

| Component | Technology |
| --- | --- |
| Data processing | Apache Spark (PySpark or Scala) |
| Distributed storage | HDFS or equivalent |
| Message queue | Apache Kafka, RabbitMQ, etc. |
| Database | NoSQL |
| Deployment | Kubernetes or Cloud (Docker alone is not encouraged) |

### Data Processing Requirements with Spark

Students must demonstrate **intermediate-level Spark skills** through diverse transformations and actions. If using an equivalent framework instead of Spark, the architecture must be clearly explained and compared (strengths and weaknesses) to Spark.

#### 1. Complex Aggregations

- Window functions and advanced aggregation functions
- Pivot and unpivot operations
- Custom aggregation functions

#### 2. Advanced Transformations

- Multiple stages of transformations
- Chaining complex operations
- Custom UDFs for business logic

#### 3. Join Operations

- Broadcast joins (unbalanced datasets)
- Sort-merge joins (large-scale data)
- Multiple-join optimization

#### 4. Performance Optimization

- Partition pruning and bucketing
- Caching and persistence strategies
- Query optimization and execution plans

#### 5. Streaming Processing

- Structured Streaming, various output modes
- Watermarking and late data handling
- State management; exactly-once guarantees

#### 6. Advanced Analytics

- Machine learning (Spark MLlib)
- Graph processing (GraphFrames)
- Statistical computations, time series analysis

## II. Report Requirements

### 1. Problem Definition

- Selected problem
- Analysis of suitability for big data
- Scope and limitations

### 2. Architecture and Design

- Overall architecture (Lambda/Kappa)
- Components and their roles
- Data flow and component interaction diagrams

### 3. Implementation Details

- Source code with documentation
- Environment-specific configuration
- Deployment strategy and monitoring setup

### 4. Lessons Learned

Use the following structure for each lesson:

#### Lesson X: [Lesson Title]

##### Problem Description

- Context and background
- Challenges encountered
- System impact

##### Approaches Tried

- Approach 1 / Approach 2 / ...
- Trade-offs of each approach

##### Final Solution

- Detailed solution, implementation, metrics and results

##### Key Takeaways

- Technical insights, best practices, recommendations

**Categories of lessons to be covered:**

- **Data Ingestion** — Multiple diverse sources; data quality; late-arriving data; duplicates and versioning
- **Data Processing with Spark** — Job optimization; memory management; partition tuning; cost-based optimization
- **Stream Processing** — Exactly-once; windowing; state management; recovery
- **Data Storage** — Storage formats; partitioning; compression; hot/cold data
- **System Integration** — Service discovery; error handling; circuit breaker; load balancing
- **Performance Optimization** — Caching; query optimization; resource allocation; bottlenecks
- **Monitoring & Debugging** — Metrics; alerts; log aggregation; root cause analysis
- **Scaling** — Horizontal vs vertical; auto-scaling; resource planning; cost optimization
- **Data Quality & Testing** — Validation; unit/integration/performance testing
- **Security & Governance** — Access control; encryption; audit logging; compliance
- **Fault Tolerance** — Failure recovery; replication; backup; disaster recovery
