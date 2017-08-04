Here are the steps to setup Apache Spark on Azure HDInsight and Azure Cosmos DB to run the Azure-CosmosDB-Spark Connector:

* Create Apache Spark cluster in Azure HDInsight
* Create an Azure Cosmos DB cluster
* Uploading your notebook to Jupyter notebook service in Azure HDInsight
* Running the Azure-CosmosDB-Spark Connector demo end-to-end.

> Note, to help you determine the Cosmos DB capacity you need, here's an unofficial throughput and capacity guestimate guide for Azure Cosmos DB: [Request Units, Storage Utilization, Splits....oh my!](https://gist.github.com/dennyglee/a0f35a6b0129bcb59439555005e1a0eb)

Let's get started!

## Prerequisites
* *An Azure subscription*. Before you begin this tutorial, you must have an Azure subscription. See [Create your free Azure account today](https://azure.microsoft.com/free).
* You are already familiar with the Azure Portal. For more information, please refer to [Microsoft Azure portal overview](https://docs.microsoft.com/en-us/azure/azure-portal-overview).

## Create Apache Spark cluster in Azure HDInsight
To create an Apache Spark cluster in Azure HDInsight, a full set of instructions can be found at [Get started: Create Apache Spark cluster in Azure HDInsight and run interactive queries using Spark SQL](https://docs.microsoft.com/en-us/azure/hdinsight/hdinsight-apache-spark-jupyter-spark-sql).  Below is an abbreviated version of installation.

### Step 1: Create an Azure HDInsight Cluster

* Go to the [Azure Portal](http://portal.azure.com)
* On the left blade, click the **+** > Marketplace > Intelligence + analytics > HDInsight
* This will open up the HDInsight Cluster configuration similar to the screenshot below.

<img src="https://github.com/Azure/azure-documentdb-spark/blob/master/docs/images/setup/1.%20Apache%20Spark%20on%20Azure%20HDInsight.png">

The key components for this cluster configuration are:

* Type in your *cluster name* and *subscription*
* For your *cluster type*, choose *Spark* with version *Spark 2.0.2 (HDI 3.5)*
* By default your cluster login username is *admin* and type in your new *cluster login password*
* For your *SSH username*, you can either the *same password as cluster login* or use a **public key** authentication.  Choose what is appropriate for you; many users will often use public key so they can ssh into their HDInsight cluster.  For more information, please refer to [How to create and use an SSH public and private key pair for Linux VMs in Azure](https://docs.microsoft.com/en-us/azure/virtual-machines/virtual-machines-linux-mac-create-ssh-keys).
* Complete the basic settings configuration by choosing your *resource group* and *location*.  Keep this *location* in mind as you will want to configure Azure Cosmos DB to be in the same region as your Apache Spark on Azure HDInsight cluster.
* Click **Next** to go to your *Storage Settings*

For your storage settings, you can go with the defaults:
* Primary storage type: Azure Storage
* Selection method: My subscription
* All the remaining configurations are optional or filled in by default.
* Click **Next** to go to yoru configuration summary

Once you click **Create**, your Apache Spark on Azure HDInsight cluster will be deployed.


### Step 2: Upload Spark Connector JARs to your HDI cluster's storage account

Now that you have your HDI cluster, the next step will be to make the `azure-cosmosdb-spark` jar available to all the nodes in your cluster.  To do this, you will need to first:

* Build the `azure-cosmosdb-spark` JARs via `maven` (for more information, please refer to the [user guide](https://github.com/Azure/azure-documentdb-spark/wiki/Azure-DocumentDB-Spark-Connector-User-Guide#building-the-azure-documentdb-spark-connector)
* OR download the JARS from the [releases](https://github.com/Azure/azure-documentdb-spark/tree/master/releases) folder

To upload them to your HDI cluster's storage account:

* Go to the your HDI cluster within the Azure Portal
* Scroll to near the bottom of the lefthand blade under **Properties** and click on **Storage Accounts** and you should see something similar to the screenshot below.

<img src="https://github.com/Azure/azure-documentdb-spark/blob/master/docs/images/setup/2.%20Access%20Storage%20Account.png">

* Click on the *storage account* > *Blobs* > *Your blob storage container*
* Navigate to the folder you would like to upload the jars, for example (as per the screenshot below) navigate to the *$container$/example/jars* folder

> Note, we are using the HDI cluster's default storage account instead of some other blob storage account because at this time, Spark on HDI can only reference JARs from its own storage account.


<img src="https://github.com/Azure/azure-documentdb-spark/blob/master/docs/images/setup/3.%20Access%20Storage%20Account%20Example%20Jars%20folder.png">

* Click **Upload** and upload the JARs you had built or downloaded in the previous step.  It should look something similar to the screenshot below.

<img src="https://github.com/Azure/azure-documentdb-spark/blob/master/docs/images/setup/4.%20Upload%20jars.png">

* Once the JARs are finished uploading, your folder should look simliar to the screenshot below.

<img src="https://github.com/Azure/azure-documentdb-spark/blob/master/docs/images/setup/5.%20Jars%20are%20uploaded.png">


## Running the Azure-CosmosDB-Spark Connector demo end-to-end

In the previous step, you had uploaded the `azure-cosmosdb-spark` JARs to be used by your HDI cluster.  To get yourself up and runing faster, we will use the [Jupyter notebook service within Azure HDInsight](https://docs.microsoft.com/en-us/azure/hdinsight/hdinsight-apache-spark-jupyter-notebook-kernels)


### Step 3. Uploading your notebook to Jupyter notebook service in Azure HDInsight

To get fast access to your Jupyter notebook service, you can get to it directly by typing the URL `https://$clustername$.azurehdinsight.net/jupyter/tree` where:

* `$clustername$` is name of Azure HDInsight cluster you had created.
* The login is the one you had specified when you had built your HDInsight cluster back in [Step 1](https://github.com/Azure/azure-documentdb-spark/wiki/Spark-to-DocumentDB-Connector-Setup#step-1-create-an-azure-hdinsight-cluster)

Once you log in, it should look something similar to:

<img src="https://github.com/Azure/azure-documentdb-spark/blob/master/docs/images/setup/6.%20Jupyter%20notebook.png">

We will be uploading a *Scala* notebook that you can download from [/samples/notebooks/](https://github.com/Azure/azure-documentdb-spark/tree/master/samples/notebooks) of this repository.

To upload the notebook:

* Click on *Scala* within your Juptyer UI
* On the upper right, click **Upload**
* Navigate to the [sample notebook](https://github.com/Azure/azure-documentdb-spark/tree/master/samples/notebooks) you had recently downloaded
* Click *Open*
* And then click *Upload* for your file.

Now your notebook has been uploaded and is ready to use.
