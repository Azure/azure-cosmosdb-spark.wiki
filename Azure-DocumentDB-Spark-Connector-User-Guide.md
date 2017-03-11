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

## pyDocumentDB
The current [`pyDocumentDB SDK`](https://github.com/Azure/azure-documentdb-python) allows us to connect `Spark` to `DocumentDB` via the following diagram flow.

![Spark to DocumentDB Data Flow via pyDocumentDB](https://raw.githubusercontent.com/Azure/azure-documentdb-spark/master/docs/images/Azure-DocumentDB-Spark_pyDocumentDB.png)

The data flow is as follows:

1. Connection is made from Spark master node to DocumentDB gateway node via `pyDocumentDB`.  Note, user only specifies Spark and DocumentDB connections, the fact that it connects to the respective master and gateway nodes is transparent to the user.
2. Query is made against DocuemntDB (via the gateway node) where the query subsequently runs the query against the collection's partitions in the data nodes.   The response for those queries is sent back to the gateway node and that resultset is returned to Spark master node.
3. Any subsequent queries (e.g. against a Spark DataFrame) is sent to the Spark worker nodes for processing.

The important call out is that communication between Spark and DocumentDB is limited to the Spark master node and DocumentDB gateway nodes.  The queries will go as fast as the transport layer is between these two nodes.

