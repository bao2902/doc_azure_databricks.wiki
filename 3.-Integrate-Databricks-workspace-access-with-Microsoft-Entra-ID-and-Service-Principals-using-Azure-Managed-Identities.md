
# Concepts

## Databricks Managed Identity

In Azure Databricks, a Managed Identity provides your Databricks workspace, clusters, and jobs with an automatically managed identity in Microsoft Entra ID (formerly Azure Active Directory).
* By leveraging Managed Identities, Databricks can access external Azure resources—such as Azure Data Lake Storage Gen2 (ADLS Gen2), Azure SQL, or Azure Key Vault—without requiring developers to store client secrets, account keys, or tokens inside Databricks code or secrets managers.

**Client ID**

In Azure Databricks, the Managed Identity Client ID (also known as the Application ID) is the unique, 36-character GUID assigned by Microsoft Entra ID (formerly Azure AD) to identify a specific Managed Identity during authentication requests.

## Databricks Service Principal

Databricks Service Principal is an identity created in Databricks or linked from Microsoft Entra ID (Azure AD) designed specifically for automated processes, applications, CI/CD pipelines, and background jobs.
* Rather than using an individual human user's account (like bao2902@gmail.com) to run production workflows or deploy infrastructure, you use a Service Principal.

**Microsoft Entra Application ID**

Microsoft Entra Application ID (also commonly referred to as the Client ID) is a unique, 36-character GUID assigned by Microsoft Entra ID (formerly Azure Active Directory) when an Application Registration or Service Principal is created.

## Access Connector for Azure Databricks

An Access Connector for Azure Databricks is a first-party Azure resource (Microsoft.Databricks/accessConnectors) that acts as a secure bridge between Unity Catalog and your Azure resources (like ADLS Gen2 storage accounts).
* It eliminates the need to manage secret keys, connection strings, or service principal client secrets inside Databricks.

<img alt="image" src="https://github.com/user-attachments/assets/c7dbc362-ead0-450c-afdd-c33c6b3d99cb" />

## Unity Catalog 

**Storage Credential**

A Unity Catalog Storage Credential is an administrative object in Databricks that encapsulates a long-term identity and its secret-free authentication mechanism to access cloud object storage (such as Azure Data Lake Storage Gen2, AWS S3, or Google Cloud Storage).
* Rather than embedding storage keys, connection strings, or service principal client secrets into notebooks or configuration files, Unity Catalog abstracts authentication into this central security object.

<img alt="image" src="https://github.com/user-attachments/assets/3e8510db-b38e-4da9-8c8a-7d18ac202aad" />

**External Location**

An External Location in Unity Catalog is a governance object that combines a Storage Credential with a specific cloud storage path (such as an ADLS Gen2 container path or AWS S3 bucket URI).
* It defines where data can live in your cloud storage and how Unity Catalog authenticates to read or write data at that specific URI.

**External Volume**

An External Volume in Unity Catalog is a schema-level governance object that provides a unified, POSIX-like file path abstraction over a specific folder location within cloud object storage (such as ADLS Gen2, AWS S3, or Google Cloud Storage).
* Unlike Managed Volumes (where Databricks manages the underlying path automatically), an External Volume is explicitly pointed to a custom directory path within an External Location.  

## Storage Account

An Azure Storage Account is a cloud container in Microsoft Azure that provides scalable, secure, and highly available cloud storage for data, files, and messaging.

**Container**

An Azure Storage Account Container is a logical directory within an Azure Storage Account that organizes and holds data objects (called Blobs).
* Think of a Storage Account as a hard drive, and a Container as a top-level root folder on that drive. 

**Storage Blob Data Contributor**

Storage Blob Data Contributor is a built-in Azure Role-Based Access Control (RBAC) role that grants full read, write, and delete permissions to data stored within Azure Blob Storage containers and Azure Data Lake Storage Gen2 (ADLS Gen2).
* It is the standard role assigned to Service Principals, Managed Identities, and data engineers who need to manage data files and Delta Lake tables in Databricks without having administrative control over the storage account itself.

# Prerequisites

## Create Azure Databricks infrastructures

https://github.com/bao2902/doc_azure_databricks/wiki/1.-Create-Azure-Databricks-infrastructures

## Get Subscription ID, Resource group, Managed Identity Name and Client ID

<img alt="image" src="https://github.com/user-attachments/assets/cc3f4227-9950-4e91-aff8-90bdbc0876d2" />

Managed Identity > dbmanagedidentity

* Subscription ID: 6cb6bca2-bf6d-4cd2-b720-bdb1592bc5c5
* Resource group: databricks-rg-databricks-workspace-2902-02-ofucrrlwyhgz6
* Name: dbmanagedidentity
* Client ID: 65395cb9-cda9-4150-97a1-239bb431cbde


# Integrate Databricks workspace access with Microsoft Entra ID and Service Principals using Azure Managed Identities

## Step 1: Assign Storage Role to Access Connector (Azure CLI)

**Assign Storage Blob Data Contributor role to the Access Connector**

> PS C:\Users\baovietnguyen\source_vscode\azure_databricks> az role assignment create --assignee-object-id (az resource show --ids "/subscriptions/6cb6bca2-bf6d-4cd2-b720-bdb1592bc5c5/resourceGroups/databricks-rg-databricks-workspace-2902-02-ofucrrlwyhgz6/providers/Microsoft.Databricks/accessConnectors/unity-catalog-access-connector" --query "identity.principalId" -o tsv) --role "Storage Blob Data Contributor" --scope "/subscriptions/6cb6bca2-bf6d-4cd2-b720-bdb1592bc5c5/resourceGroups/ResourceGroup1/providers/Microsoft.Storage/storageAccounts/storageaccount2902"
> RBAC service might reject creating role assignment without --assignee-principal-type in the future. Better to specify --assignee-principal-type manually.
> {
>   "condition": null,
>   "conditionVersion": null,
>   "createdBy": null,
>   "createdOn": "2026-10-21T08:32:06.319816+00:00",
>   "delegatedManagedIdentityResourceId": null,
>   "description": null,
>   "id": "/subscriptions/6cb6bca2-bf6d-4cd2-b720-bdb1592bc5c5/resourceGroups/ResourceGroup1/providers/Microsoft.Storage/storageAccounts/storageaccount2902/providers/Microsoft.Authorization/roleAssignments/721b4efc-f690-4b7d-b932-ddebc0928fe4",
>   "name": "721b4efc-f690-4b7d-b932-ddebc0928fe4",
>   "principalId": "15e087db-2a90-43fd-ac45-a7260ff9bf17",
>   "principalType": "ServicePrincipal",
>   "resourceGroup": "ResourceGroup1",
>   "roleDefinitionId": "/subscriptions/6cb6bca2-bf6d-4cd2-b720-bdb1592bc5c5/providers/Microsoft.Authorization/roleDefinitions/ba92f5b4-2d11-453d-a403-e96b0029c9fe",
>   "scope": "/subscriptions/6cb6bca2-bf6d-4cd2-b720-bdb1592bc5c5/resourceGroups/ResourceGroup1/providers/Microsoft.Storage/storageAccounts/storageaccount2902",
>   "systemData": null,
>   "type": "Microsoft.Authorization/roleAssignments",
>   "updatedBy": "557a9a95-a904-455e-b972-680346470e23",
>   "updatedOn": "2026-10-21T08:32:06.888940+00:00"
> }

<img alt="image" src="https://github.com/user-attachments/assets/ff2fba68-8694-4623-aedc-542c4abc6ec7" />

## Step 2: Add Service Principal in Databricks Account Console

<img alt="image" src="https://github.com/user-attachments/assets/8d370d54-6f1d-4a22-8b71-f17705afd3cc" />

Settings > Identity and access > Service principals > Add service principal

* Management: Microsoft Entra ID managed
* Microsoft Entra application ID: 65395cb9-cda9-4150-97a1-239bb431cbde
* Service principal name: dbmanagedidentity

## Step 3: Create Unity Catalog Storage Credential

**Get Your Account's Object ID**

> PS C:\Users\baovietnguyen\source_vscode\azure_databricks> az ad signed-in-user show --query id --output tsv
> 557a9a95-a904-455e-b972-680346470e23

**Grant Your Account Contributor Role on the Access Connector for Azure Databricks**

> PS C:\Users\baovietnguyen\source_vscode\azure_databricks> az role assignment create --assignee "557a9a95-a904-455e-b972-680346470e23" --role "Contributor" --scope "/subscriptions/6cb6bca2-bf6d-4cd2-b720-bdb1592bc5c5/resourceGroups/databricks-rg-databricks-workspace-2902-02-ofucrrlwyhgz6/providers/Microsoft.Databricks/accessConnectors/unity-catalog-access-connector"
> {
>   "condition": null,
>   "conditionVersion": null,
>   "createdBy": null,
>   "createdOn": "2026-10-21T07:56:48.694322+00:00",
>   "delegatedManagedIdentityResourceId": null,
>   "description": null,
>   "id": "/subscriptions/6cb6bca2-bf6d-4cd2-b720-bdb1592bc5c5/resourceGroups/databricks-rg-databricks-workspace-2902-02-ofucrrlwyhgz6/providers/Microsoft.Databricks/accessConnectors/unity-catalog-access-connector/providers/Microsoft.Authorization/roleAssignments/10c02c0e-d871-432e-9303-89f1465598ed",
>   "name": "10c02c0e-d871-432e-9303-89f1465598ed",
>   "principalId": "557a9a95-a904-455e-b972-680346470e23",
>   "principalType": "User",
>   "resourceGroup": "databricks-rg-databricks-workspace-2902-02-ofucrrlwyhgz6",
>   "roleDefinitionId": "/subscriptions/6cb6bca2-bf6d-4cd2-b720-bdb1592bc5c5/providers/Microsoft.Authorization/roleDefinitions/b24988ac-6180-42a0-ab88-20f7382dd24c",
>   "scope": "/subscriptions/6cb6bca2-bf6d-4cd2-b720-bdb1592bc5c5/resourceGroups/databricks-rg-databricks-workspace-2902-02-ofucrrlwyhgz6/providers/Microsoft.Databricks/accessConnectors/unity-catalog-access-connector",
>   "systemData": null,
>   "type": "Microsoft.Authorization/roleAssignments",
>   "updatedBy": "557a9a95-a904-455e-b972-680346470e23",
>   "updatedOn": "2026-10-21T07:56:49.176327+00:00"
> }

<img alt="image" src="https://github.com/user-attachments/assets/9f5c06b0-620f-4bad-a4f1-76f471a05536" />

**Create Unity Catalog Storage Credential**

Catalog > Create > Create a new credential

* Storage Credential
* Credential Type: Azure Managed Identity
* Credential name: uc_managed_identity_cred
* Access connector ID: /subscriptions/6cb6bca2-bf6d-4cd2-b720-bdb1592bc5c5/resourceGroups/databricks-rg-databricks-workspace-2902-02-ofucrrlwyhgz6/providers/Microsoft.Databricks/accessConnectors/unity-catalog-access-connector

<img alt="image" src="https://github.com/user-attachments/assets/47767b78-07ea-4864-922d-3e84f48c6f37" />

## Step 4: Define External Location & Grant Unity Catalog Permissions

SQL_1.dbquery.ipynb

**1. Create External Location pointing to your container**

> CREATE EXTERNAL LOCATION IF NOT EXISTS adls_landing_zone
>   URL 'abfss://container2902@storageaccount2902.dfs.core.windows.net/'
>   WITH (STORAGE CREDENTIAL uc_managed_identity_cred)
>   COMMENT 'Landing zone for raw streaming data';

**2. Create Schema under main catalog**

> CREATE SCHEMA IF NOT EXISTS main.raw_data;

**3. Create External Volume for landing raw files**

> CREATE EXTERNAL VOLUME IF NOT EXISTS main.raw_data.landing_volume
>   LOCATION 'abfss://container2902@storageaccount2902.dfs.core.windows.net/raw/'
>   COMMENT 'Volume for incoming Auto Loader file landing';

**4. Grant access to your Service Principal for automated ingestion**

-- Grant access to DABs Automation Service Principal
> GRANT READ VOLUME, WRITE VOLUME ON VOLUME main.raw_data.landing_volume TO `8e435886-0ca1-413e-ac9b-efee80116c60`;

-- Grant access to User-Assigned Managed Identity Service Principal
> GRANT READ VOLUME, WRITE VOLUME ON VOLUME main.raw_data.landing_volume TO `65395cb9-cda9-4150-97a1-239bb431cbde`;

## Step 5: Run Validation Test in Notebook

Notebook_Temp.ipynb

**Write test file to the landing volume**

> dbutils.fs.put("/Volumes/main/raw_data/landing_volume/test.txt", "Unity Catalog integration successfully verified!", True)

**Verify directory contents**

> display(dbutils.fs.ls("/Volumes/main/raw_data/landing_volume/"))

<img alt="image" src="https://github.com/user-attachments/assets/ff916801-7ec1-4143-ae02-10f8ad0e52db" />

**Check Storage Account**

<img alt="image" src="https://github.com/user-attachments/assets/1af02190-c6f8-45be-9395-2a0ee7a36ceb" />



