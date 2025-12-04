### Financial Transactions Data Pipeline (AWS + PySpark + Serverless ETL)



A fully AWS-based, production-style data engineering pipeline that ingests real financial transaction data, processes it using AWS Glue (PySpark), stores curated outputs in S3 (Parquet), and supports SQL analytics using AWS Athena — automatically triggered via AWS Lambda on new data arrival.



This project demonstrates modern data lake architecture, event-driven ETL, distributed data processing, and cloud engineering best practices.



#### Architecture

#### High-Level Diagram





&nbsp;              +-----------------------------+

&nbsp;              |     Kaggle Dataset (CSV)    |

&nbsp;              +-----------------------------+

&nbsp;                          |

&nbsp;                          v

&nbsp;              +-----------------------------+

&nbsp;              |   Amazon S3 (Raw Zone)      |

&nbsp;              +-----------------------------+

&nbsp;                          |

&nbsp;                S3 Event: ObjectCreated

&nbsp;                          |

&nbsp;                          v

&nbsp;              +-----------------------------+

&nbsp;              | AWS Lambda (Trigger Glue)   |

&nbsp;              +-----------------------------+

&nbsp;                          |

&nbsp;                          v

&nbsp;              +-----------------------------+

&nbsp;              |  AWS Glue ETL (PySpark)     |

&nbsp;              | - Clean \& Transform         |

&nbsp;              | - Feature Engineering       |

&nbsp;              | - Fraud Aggregation         |

&nbsp;              +-----------------------------+

&nbsp;                          |

&nbsp;                          v

&nbsp;              +-----------------------------+

&nbsp;              | Amazon S3 (Curated Parquet) |

&nbsp;              +-----------------------------+

&nbsp;                          |

&nbsp;                          v

&nbsp;              +-----------------------------+

&nbsp;              |     Glue Data Catalog       |

&nbsp;              +-----------------------------+

&nbsp;                          |

&nbsp;                          v

&nbsp;              +-----------------------------+

&nbsp;              |      Athena SQL Layer       |

&nbsp;              +-----------------------------+



#### Objectives



* Build an event-driven AWS data pipeline
* Use Glue PySpark for distributed ETL
* Store outputs in optimized Parquet format
* Automate ingestion → transformation → curation
* Query curated datasets using SQL (Athena)
* Follow real-world data lake patterns (raw → curated zones)



#### Tech Stack

* AWS Services
* Amazon S3
* AWS Glue (ETL)
* AWS Lambda
* Glue Data Catalog
* AWS Athena



#### Languages \& Tools

* Python
* PySpark
* SQL
* Parquet
