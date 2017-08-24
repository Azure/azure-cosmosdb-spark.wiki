In this sample, we set up a streaming source of tweets filtered by particular hashtags which is fed to a Cosmos DB collection. Change feed support is set up for this Cosmos DB collection and we showcase how the Spark compute engine can be connected to this change feed. 

# Feeding a streaming source to a Cosmos DB collection

The code and instructions to run the sample script which filters live tweets based on custom hashtags and feeds that stream to Cosmos DB can be found at [Stream feed from Twitter to Cosmos DB](https://github.com/tknandu/TwitterCosmosDBFeed). 

Instructions to spin up a VM on Azure where you can run the script as a background job can be found at [Create a Linux virtual machine with the Azure portal](https://docs.microsoft.com/en-us/azure/virtual-machines/linux/quick-create-portal).