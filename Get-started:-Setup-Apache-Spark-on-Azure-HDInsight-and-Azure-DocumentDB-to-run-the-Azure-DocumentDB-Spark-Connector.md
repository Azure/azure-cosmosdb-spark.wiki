Here are the steps to setup Apache Spark on Azure HDInsight and Azure DocumentDB to run the Azure-DocumentDB-Spark Connector:

* Create Apache Spark cluster in Azure HDInsight
* Create an Azure DocumentDB cluster
* Uploading your notebook to Jupyter notebook service in Azure HDInsight
* Running the Azure-DocumentDB-Spark Connector demo end-to-end.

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
* Complete the basic settings configuration by choosing your *resource group* and *location*.  Keep this *location* in mind as you will want to configure Azure DocumentDB to be in the same region as your Apache Spark on Azure HDInsight cluster.
* Click **Next** to go to your *Storage Settings*

For your storage settings, you can go with the defaults:
* Primary storage type: Azure Storage
* Selection method: My subscription
* All the remaining configurations are optional or filled in by default.
* Click **Next** to go to yoru configuration summary

Once you click **Create**, your Apache Spark on Azure HDInsight cluster will be deployed.


### Step 2: Upload Spark Connector JARs to your HDI cluster's storage account





## Create an Azure DocumentDB cluster


## Uploading your notebook to Jupyter notebook service in Azure HDInsight


## Running the Azure-DocumentDB-Spark Connector demo end-to-end



