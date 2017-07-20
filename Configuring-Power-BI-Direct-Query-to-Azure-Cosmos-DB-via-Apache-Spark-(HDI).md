A powerfully fun way to visualize your data in Azure Cosmos DB is to use Power BI.  While there is an ODBC Driver (refer to [Connect to Azure Cosmos DB using BI analytics tools with the ODBC driver](https://docs.microsoft.com/en-us/azure/cosmos-db/odbc-driver)), this method requires you to download all of the data from Azure Cosmos DB into Power BI.  

To workaround this issue, one technique is to use the `azure-cosmosdb-spark` connector which allows you to use Apache Spark as the bridge between Power BI and Azure Cosmos DB.  Power BI has direct query capabilities to Apache Spark and with the `azure-cosmosdb-spark` connector, you can create direct connectivity from Power BI to Azure Cosmos DB.


![Power  BI DQ > Spark > Azure Cosmos DB](https://github.com/Azure/azure-cosmosdb-spark/blob/master/docs/images/powerbi/powerbi-spark-cosmosdb.gif)

Note, these are **alpha** working instructions and we will over time simplify how to do this so it will be easier for you to configure this.
