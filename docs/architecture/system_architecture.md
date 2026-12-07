# CommerceLake — System Architecture

## 1. Project Overview

CommerceLake is a cloud lakehouse portfolio project
implementing Medallion Architecture using Databricks,
PySpark, Delta Lake, Python, SQL and Unity Catalog.

The project demonstrates batch ingestion, incremental
processing, data quality, dimensional modeling,
historical tracking, orchestration, optimization,
testing and operational observability.

## 2. End-to-End Architecture

```mermaid
flowchart TD

    A["Synthetic E-commerce Data<br/>Python and Faker"]
    B["Landing Zone<br/>Unity Catalog Volume"]

    A --> B

    subgraph BRONZE["BRONZE — Raw Data"]
        C["Incremental Batch Ingestion"]
        D["Metadata and Audit Logging"]
        E["5 Bronze Delta Tables<br/>25,484 Records"]

        C --> D --> E
    end

    subgraph SILVER["SILVER — Refined Data"]
        F["Schema Enforcement"]
        G["Cleaning and Normalization"]
        H["Deterministic Deduplication"]
        I["Data Quality Gate"]
        J["Delta MERGE"]
        K["5 Silver Delta Tables<br/>25,484 Records"]

        F --> G --> H --> I
        I -->|Accepted| J --> K
    end

    subgraph QUARANTINE["QUARANTINE — Framework"]
        Q1["Rejected Records"]
        Q2["Rule Violations"]
        Q3["Reprocessing History"]
    end

    subgraph GOLD["GOLD — Business Data"]
        L["5 Dimensions"]
        M["3 Fact Tables"]
        N["5 Analytics Datasets"]
        O["Business KPIs"]

        L --> M --> N --> O
    end

    subgraph OPERATIONS["Operational Engineering"]
        P1["Databricks Jobs"]
        P2["Checkpointing and Recovery"]
        P3["Audit Logs and Monitoring"]
        P4["Automated Testing"]
        P5["Delta Optimization"]
        P6["Data Lineage"]
    end

    B --> C
    E --> F
    I -.->|Designed rejection route| Q1
    Q1 -.-> Q2
    Q1 -.-> Q3

    K --> L
    K --> M

    P1 -.-> C
    P1 -.-> F
    P1 -.-> L

    P2 -.-> P1
    D --> P3
    P4 -.-> K
    P4 -.-> O
    P5 -.-> E
    P5 -.-> K
    P5 -.-> M
    P6 -.-> O

    classDef source fill:#DBEAFE,stroke:#2563EB,color:#172554
    classDef bronze fill:#F5DEB3,stroke:#A16207,color:#422006
    classDef silver fill:#E2E8F0,stroke:#64748B,color:#0F172A
    classDef gold fill:#FEF3C7,stroke:#D97706,color:#451A03
    classDef reject fill:#FEE2E2,stroke:#DC2626,color:#450A0A
    classDef ops fill:#DCFCE7,stroke:#16A34A,color:#052E16

    class A,B source
    class C,D,E bronze
    class F,G,H,I,J,K silver
    class L,M,N,O gold
    class Q1,Q2,Q3 reject
    class P1,P2,P3,P4,P5,P6 ops
```

The diagrams describe the logical architecture.
Dashed connections include designed or independently
validated capabilities that are not fully activated
in a single production pipeline.

## 3. Gold Dimensional Model

```mermaid
erDiagram

    DIM_CUSTOMER ||--o{ FACT_SALES : customer
    DIM_CUSTOMER ||--o{ FACT_ORDERS : customer
    DIM_CUSTOMER ||--o{ FACT_PAYMENTS : customer

    DIM_PRODUCT ||--o{ FACT_SALES : product

    DIM_DATE ||--o{ FACT_SALES : order_date
    DIM_DATE ||--o{ FACT_ORDERS : order_date
    DIM_DATE ||--o{ FACT_PAYMENTS : order_date
    DIM_DATE ||--o{ FACT_PAYMENTS : payment_date
    DIM_DATE |o--o{ FACT_PAYMENTS : refund_date

    DIM_CHANNEL ||--o{ FACT_SALES : channel
    DIM_CHANNEL ||--o{ FACT_ORDERS : channel
    DIM_CHANNEL ||--o{ FACT_PAYMENTS : channel

    DIM_PAYMENT_METHOD ||--o{ FACT_PAYMENTS : method

    DIM_CUSTOMER {
        string customer_key PK
        string customer_id
        string customer_segment
        string city
        string country
        timestamp effective_from
        timestamp effective_to
        boolean is_current
        int version_number
    }

    DIM_PRODUCT {
        string product_key PK
        string product_id
        string product_name
        string category
        decimal unit_price
        decimal cost_price
        timestamp effective_from
        timestamp effective_to
        boolean is_current
        int version_number
    }

    DIM_DATE {
        int date_key PK
        date full_date
        int month
        int quarter
        int year
    }

    DIM_CHANNEL {
        string channel_key PK
        string sales_channel
    }

    DIM_PAYMENT_METHOD {
        string payment_method_key PK
        string payment_method
    }

    FACT_SALES {
        string order_item_id PK
        string order_id
        string customer_key FK
        string product_key FK
        int order_date_key FK
        string channel_key FK
        int quantity
        decimal net_amount
        decimal total_cost
        decimal profit_amount
    }

    FACT_ORDERS {
        string order_id PK
        string customer_key FK
        int order_date_key FK
        string channel_key FK
        string order_status
        int total_quantity
        decimal net_amount
        decimal profit_amount
    }

    FACT_PAYMENTS {
        string payment_id PK
        string order_id
        string customer_key FK
        int order_date_key FK
        int payment_date_key FK
        int refund_date_key FK
        string channel_key FK
        string payment_method_key FK
        decimal paid_amount
        decimal refund_amount
        decimal net_payment_amount
    }
```

### Fact Table Grain

| Fact Table | Grain | Baseline Records |
|---|---|---:|
| fact_sales | One row per order item | 12,024 |
| fact_orders | One row per order | 6,000 |
| fact_payments | One row per payment | 6,000 |

The model uses conformed dimensions and separate fact
grains. Direct fact-to-fact joins are avoided to
prevent accidental multiplication of measures.

The diagram presents selected columns rather than
the complete physical schemas.

Customer and product dimensions support SCD Type 2
historical versioning.

## 4. Pipeline Orchestration and Recovery

```mermaid
flowchart TD

    A["Databricks Job Trigger"]
    B["Bronze Ingestion"]
    C["Silver Transformation"]
    D["Gold Dimensions"]
    E["Gold Facts"]
    F["Gold Analytics"]
    G["Pipeline Completed"]

    A --> B
    B --> C
    C --> D
    C --> E
    D --> E
    E --> F
    F --> G

    B -.-> H["Checkpoint Registry"]
    C -.-> H
    D -.-> H
    E -.-> H
    F -.-> H

    H --> I{"Checkpoint Status"}

    I -->|Completed and verified| J["Skip Stage"]
    I -->|Failed before write| K["Safe Retry"]
    I -->|Uncertain write| L["Reconciliation Required"]
    I -->|New stage| M["Execute Stage"]

    K --> N["Resume Failed Stage"]

    classDef process fill:#DBEAFE,stroke:#2563EB,color:#172554
    classDef success fill:#DCFCE7,stroke:#16A34A,color:#052E16
    classDef warning fill:#FEF3C7,stroke:#D97706,color:#451A03
    classDef error fill:#FEE2E2,stroke:#DC2626,color:#450A0A

    class A,B,C,D,E,F,H,M,N process
    class G,J success
    class I,K warning
    class L error
```

The orchestration framework was validated through
an actual five-task Databricks job using isolated
synthetic workloads.

A controlled pre-write failure was introduced,
the failed task was retried, and a subsequent
replay skipped all completed stages without
creating additional Delta transactions.

## 5. Storage Architecture

| Namespace | Purpose | Delta Tables |
|---|---|---:|
| landing | Source files in Unity Catalog Volume | 0 |
| bronze | Raw source records | 5 |
| silver | Refined business records | 5 |
| gold | Dimensions, facts and analytics | 13 |
| monitoring | Audit and checkpoint tables | 4 |
| quarantine | Rejection and reprocessing framework | 3 |
| Total | Managed Delta tables | 30 |

## 6. Technology Stack

| Component | Technology |
|---|---|
| Programming | Python |
| Distributed Processing | Apache Spark and PySpark |
| Storage Format | Delta Lake |
| Cloud Lakehouse Platform | Databricks Free Edition |
| Governance | Unity Catalog |
| Source Storage | Unity Catalog Volumes |
| Query Language | SQL |
| Orchestration | Databricks Jobs |
| Testing | Pytest and Databricks notebooks |
| Version Control | Git and GitHub |
| Architecture Documentation | Mermaid |

## 7. Implementation Boundaries

- Synthetic e-commerce data is used.
- AWS S3 is a conceptual extension, not deployed infrastructure.
- Quality enforcement and permanent quarantine writes
  are not activated for production.
- SCD Type 2 updates were validated using isolated targets.
- Incremental end-to-end validation covers the customer entity.
- Full incremental fact and KPI refresh is not established.
- Recovery and replay tests establish sequential idempotency,
  not concurrent safety or exactly-once processing.
- Optimization benchmarks use isolated synthetic workloads.
- This is a production-oriented portfolio implementation,
  not a production-deployed enterprise system.