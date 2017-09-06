In this sample, we set up a streaming source of tweets filtered by particular hashtags which is fed to a Cosmos DB collection. Change feed support is set up for this Cosmos DB collection and we showcase how the Spark compute engine can be connected to this change feed. 

![](https://github.com/Azure/azure-cosmosdb-spark/blob/2.2/docs/images/changefeed/Twitter-CosmosDB-ChangeFeed-Spark_2017-08-23_21.50.06.png?raw=true)

The example will allow you to:
1. Feed a streaming source to a Cosmos DB collection
    * Create a VM and use the `Stream feed from Twitter to Cosmos DB` code to populate your Cosmos DB collection with twitter feeds
    * Run the twitter script as a background job
2. Spin up an HDI Spark cluster to read the Cosmos DB Change Feed
    * Spin up an HDI Spark Cluster
    * Read the data from a notebook

## Feeding a streaming source to a Cosmos DB collection

The code and instructions to run the sample script which filters live tweets based on custom hashtags and feeds that stream to Cosmos DB can be found at [Stream feed from Twitter to Cosmos DB](https://github.com/tknandu/TwitterCosmosDBFeed). 

Instructions to spin up a VM on Azure where you can run the script as a background job can be found at [Create a Linux virtual machine with the Azure portal](https://docs.microsoft.com/en-us/azure/virtual-machines/linux/quick-create-portal).


##  Spin up an HDI Spark cluster to read the Cosmos DB Change Feed
To spin up your own HDI Spark cluster and upload the Spark Connector jars (allowing the Spark cluster to connect to Cosmos DB), please refer to the instructions at [Spark to Cosmos DB Connector Setup](https://github.com/Azure/azure-cosmosdb-spark/wiki/Spark-to-Cosmos-DB-Connector-Setup).

You will then log into Jupyter notebook service (as per the previously linked instructions) and upload the [Twitter Source with Apache Spark and Azure Cosmos DB Change Feed notebook](https://github.com/Azure/azure-cosmosdb-spark/blob/master/samples/notebooks/Twitter%20with%20Spark%20and%20Azure%20Cosmos%20DB%20Change%20Feed.ipynb) (here's the [HTML output](https://htmlpreview.github.io/?https://github.com/Azure/azure-cosmosdb-spark/blob/master/samples/notebooks/Twitter%20with%20Spark%20and%20Azure%20Cosmos%20DB%20Change%20Feed.html)) which allows you to watch the Cosmos DB Change Feed via Spark reading Twitter data similar to the series below.

![](https://github.com/Azure/azure-cosmosdb-spark/blob/2.2/docs/images/changefeed/Twitter-CosmosDB-ChangeFeed-Spark_Series.png?raw=true)
 