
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









