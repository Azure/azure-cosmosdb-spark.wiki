## Azure DocumentDB Spark Connector User Guide

This project provides a client library that allows Azure DocumentDB to act as an input source or output sink for Spark jobs.  Fast connectivity between Apache Spark and Azure DocumentDB accelerates your ability to solve your fast moving Data Sciences problems where your data can be quickly persisted and retrieved using Azure DocumentDB. With the Spark to DocumentDB connector, you can more easily solve scenarios including (but not limited to) blazing fast IoT scenarios, update-able columns when performing analytics, push-down predicate filtering, and performing advanced analytics to data sciences against your fast changing data against a geo-replicated managed document store with guaranteed SLAs for consistency, availability, low latency, and throughput.

> This package is highly experimental and is provided as a technical preview only.


Officially supported versions:

| ...       | Version |
| --------- | ------- |
| Apache Spark     | 2.0+    |
| Scala     | 2.11    |
| Azure DocumentDB Java SDK | 1.9.6 |
 
This user guide helps you run some simple samples with the python (via `pyDocumentDB`) and scala interface.


There will be two approaches for connectivity between Apache Spark and Azure DocumentDB:
- Using `pyDocumentDB` ([Azure DocumentDB Python SDK](https://github.com/Azure/azure-documentdb-python))
- Create a Java-based Spark-DocumentDB connector based utilizing the [Azure DocumentDB Java SDK](https://github.com/Azure/azure-documentdb-java).

