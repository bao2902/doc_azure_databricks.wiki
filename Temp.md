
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

## Unity Catalog Storage Credential

A Unity Catalog Storage Credential is an administrative object in Databricks that encapsulates a long-term identity and its secret-free authentication mechanism to access cloud object storage (such as Azure Data Lake Storage Gen2, AWS S3, or Google Cloud Storage).
* Rather than embedding storage keys, connection strings, or service principal client secrets into notebooks or configuration files, Unity Catalog abstracts authentication into this central security object.

<img alt="image" src="https://github.com/user-attachments/assets/3e8510db-b38e-4da9-8c8a-7d18ac202aad" />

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

## Get Managed Identity Name and Client ID

<img alt="image" src="https://github.com/user-attachments/assets/cc3f4227-9950-4e91-aff8-90bdbc0876d2" />

Managed Identity > dbmanagedidentity

* Name: dbmanagedidentity
* Client ID: 65395cb9-cda9-4150-97a1-239bb431cbde

## Step 1: Assign Storage Permissions to the Managed Identity

**Assign Storage Blob Data Contributor role to the Managed Identity on ADLS Gen2**

> PS C:\Users\baovietnguyen\source_vscode\azure_databricks> az role assignment create --assignee "65395cb9-cda9-4150-97a1-239bb431cbde" --role "Storage Blob Data Contributor" --scope "/subscriptions/6cb6bca2-bf6d-4cd2-b720-bdb1592bc5c5/resourceGroups/ResourceGroup1/providers/Microsoft.Storage/storageAccounts/storageaccount2902"
> {
>   "condition": null,
>   "conditionVersion": null,
>   "createdBy": null,
>   "createdOn": "2026-10-21T02:51:39.407668+00:00",
>   "delegatedManagedIdentityResourceId": null,
>   "description": null,
>   "id": "/subscriptions/6cb6bca2-bf6d-4cd2-b720-bdb1592bc5c5/resourceGroups/ResourceGroup1/providers/Microsoft.Storage/storageAccounts/storageaccount2902/providers/Microsoft.Authorization/roleAssignments/5cc78901-6438-41a9-92cd-6942c981a71a",
>   "name": "5cc78901-6438-41a9-92cd-6942c981a71a",
>   "principalId": "cc30a32d-4ddc-4b68-a35d-cf7fb23187ba",
>   "principalType": "ServicePrincipal",
>   "resourceGroup": "ResourceGroup1",
>   "roleDefinitionId": "/subscriptions/6cb6bca2-bf6d-4cd2-b720-bdb1592bc5c5/providers/Microsoft.Authorization/roleDefinitions/ba92f5b4-2d11-453d-a403-e96b0029c9fe",
>   "scope": "/subscriptions/6cb6bca2-bf6d-4cd2-b720-bdb1592bc5c5/resourceGroups/ResourceGroup1/providers/Microsoft.Storage/storageAccounts/storageaccount2902",
>   "systemData": null,
>   "type": "Microsoft.Authorization/roleAssignments",
>   "updatedBy": "557a9a95-a904-455e-b972-680346470e23",
>   "updatedOn": "2026-10-21T02:51:40.149542+00:00"
> }

<img alt="image" src="https://github.com/user-attachments/assets/016281aa-99e6-4b28-8cd4-cdfbf42cec4e" />

## Step 2: Add Service Principal in Databricks Account Console

<img alt="image" src="https://github.com/user-attachments/assets/8d370d54-6f1d-4a22-8b71-f17705afd3cc" />

Settings > Identity and access > Service principals > Add service principal

* Management: Microsoft Entra ID managed
* Microsoft Entra application ID: 65395cb9-cda9-4150-97a1-239bb431cbde
* Service principal name: dbmanagedidentity

## Step 3: Create Unity Catalog Storage Credential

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






