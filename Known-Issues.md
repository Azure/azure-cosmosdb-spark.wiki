## Known Issues when working with the Spark Connector

- https://github.com/Azure/azure-cosmosdb-spark/issues/93: When using the connector with single collection partition in direct connection mode (the default mode), there is an exception from the CosmosDB Java SDK. This issue has been fixed and will be released in the next SDK release.