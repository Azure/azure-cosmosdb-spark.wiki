## Known Issues when working with the Spark Connector

### Fixed with Java SDK 1.13.0

- https://github.com/Azure/azure-cosmosdb-spark/issues/93: When using the connector with single collection partition in direct connection mode (the default mode), there is an exception from the CosmosDB Java SDK. This issue has been fixed and will be released in the next SDK release.

- https://github.com/Azure/azure-cosmosdb-spark/issues/84: when reading data from a database with a short name, there is an exception of invalid resource Id due to an issue with parsing the ResourceId string. This will be fixed in the next CosmosDB Java SDK release. 