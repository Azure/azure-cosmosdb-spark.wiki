Below are some examples of how you can do distributed aggregations and analytics using Apache Spark and Azure Cosmos DB together.  Note, Azure Cosmos DB already has support for aggregations (link to blog goes here) so here is how you can take it to the next level with Apache Spark.

Note, these aggregations are in reference to the [Spark to Cosmos DB Connector Notebook](https://github.com/Azure/azure-cosmosdb-spark/blob/master/samples/notebooks/On-Time%20Flight%20Performance%20with%20Spark%20and%20Cosmos%20DB%20-%20Seattle.ipynb)

## Connecting to Flights Sample Data
For these aggregations examples, we are accessing some flight performance data stored in our **DoctorWho** Cosmos DB database.  To connect to it, you will need to utilize the following code snippet below:

```
// Import Spark to Cosmos DB Connector
import com.microsoft.azure.cosmosdb.spark.schema._
import com.microsoft.azure.cosmosdb.spark._
import com.microsoft.azure.cosmosdb.spark.config.Config

// Connect to Cosmos DB Database
val readConfig2 = Config(Map("Endpoint" -> "https://doctorwho.documents.azure.com:443/",
"Masterkey" -> "le1n99i1w5l7uvokJs3RT5ZAH8dc3ql7lx2CG0h0kK4lVWPkQnwpRLyAN0nwS1z4Cyd1lJgvGUfMWR3v8vkXKA==",
"Database" -> "DepartureDelays",
"preferredRegions" -> "Central US;East US 2;",
"Collection" -> "flights_pcoll", 
"SamplingRatio" -> "1.0"))

// Create collection connection 
val coll = spark.sqlContext.read.cosmosDB(readConfig2)
coll.createOrReplaceTempView("c")
```

With this, we will also run a base query which transfer the filtered set of data we want from Cosmos DB to Spark (where the latter can perform distributed aggregates).  In this case, we are asking for flights departing from Seattle (SEA).

```
// Run, get row count, and time query
val originSEA = spark.sql("SELECT c.date, c.delay, c.distance, c.origin, c.destination FROM c WHERE c.origin = 'SEA'")
originSEA.createOrReplaceTempView("originSEA")
```

The results below are from running the queries using Jupyter notebook service.  Note, all of these code snippets are generic and not specific to any service.

## Running LIMIT and COUNT queries
Just like you're used to in SQL / Spark SQL, let's start off with a `LIMIT` query:

<img src="https://github.com/Azure/azure-documentdb-spark/blob/master/docs/images/aggregations/1.%20Spark%20SQL%20Query.png" width=650px>


The next query being a simple and fast `COUNT` query:

<img src="https://github.com/Azure/azure-documentdb-spark/blob/master/docs/images/aggregations/2.%20Count%20Query.png" width=650px>


## GROUP BY query
In this next set, now we can easily run `GROUP BY` queries against our DocumentDB database:

```
select destination, sum(delay) as TotalDelays 
from originSEA 
group by destination 
order by sum(delay) desc limit 10
```
<img src="https://github.com/Azure/azure-documentdb-spark/blob/master/docs/images/aggregations/4.%20Group%20By%20Query%20Graph.png" width=650px>


## DISTINCT, ORDER BY query
And here is a `DISTINCT, ORDER BY` query:

<img src="https://github.com/Azure/azure-documentdb-spark/blob/master/docs/images/aggregations/5.%20Order%20By%20Query.png" width=650px>


## Continuing Flights Data Analysis
Below are some example queries to continue the analysis of our flights data:

### Top 5 Delayed Destinations (Cities) departing from Seattle
```
select destination, sum(delay) 
from originSEA
where delay < 0 
group by destination 
order by sum(delay) limit 5
```
<img src="https://github.com/Azure/azure-documentdb-spark/blob/master/docs/images/aggregations/7.%20Top%205%20Delays%20Seattle%20Graph.png" width=650px>


### Calculate median delays by destination cities departing from Seattle
```
select destination, percentile_approx(delay, 0.5) as median_delay 
from originSEA
where delay < 0 
group by destination 
order by percentile_approx(delay, 0.5)
```

<img src="https://github.com/Azure/azure-documentdb-spark/blob/master/docs/images/aggregations/9.%20Median%20Delay%20Graph.png" width=650px>
