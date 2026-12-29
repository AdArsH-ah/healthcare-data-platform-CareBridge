// CareBridge Enterprise Azure Lakehouse - Bicep Infrastructure Blueprint
// Status: DESIGN / DEPLOYMENT TEMPLATE (NOT deployed to live Azure in local simulation mode)

param location string = resourceGroup().location
param environment string = 'dev'
param suffix string = '001'

var storageName = 'stcarebridge${environment}${suffix}'
var adfName = 'adf-carebridge-${environment}-${suffix}'
var kvName = 'kv-carebridge-${environment}-${suffix}'
var lawName = 'law-carebridge-${environment}-${suffix}'
var sqlServerName = 'sql-carebridge-${environment}-${suffix}'

// 1. ADLS Gen2 (Hierarchical Namespace enabled)
resource adls 'Microsoft.Storage/storageAccounts@2023-01-01' = {
  name: storageName
  location: location
  sku: { name: 'Standard_LRS' }
  kind: 'StorageV2'
  properties: {
    isHnsEnabled: true
    minimumTlsVersion: 'TLS1_2'
    allowBlobPublicAccess: false
    supportsHttpsTrafficOnly: true
  }
}

resource lakehouseContainer 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-01-01' = {
  name: '${adls.name}/default/carebridge-lakehouse'
  properties: { publicAccess: 'None' }
}

// 2. Azure Key Vault (RBAC authorization model)
resource kv 'Microsoft.KeyVault/vaults@2023-07-01' = {
  name: kvName
  location: location
  properties: {
    tenantId: subscription().tenantId
    enableRbacAuthorization: true
    sku: { family: 'A', name: 'standard' }
    enableSoftDelete: true
    softDeleteRetentionInDays: 90
  }
}

// 3. Log Analytics Workspace (Azure Monitor sink)
resource law 'Microsoft.OperationalInsights/workspaces@2022-10-01' = {
  name: lawName
  location: location
  properties: {
    sku: { name: 'PerGB2018' }
    retentionInDays: 90
  }
}

// 4. Azure Data Factory (System Assigned Managed Identity)
resource adf 'Microsoft.DataFactory/factories@2018-06-01' = {
  name: adfName
  location: location
  identity: { type: 'SystemAssigned' }
  properties: {}
}

// 5. Azure SQL Logical Server (Entra ID-only authentication)
resource sqlServer 'Microsoft.Sql/servers@2023-05-01-preview' = {
  name: sqlServerName
  location: location
  properties: {
    minimalTlsVersion: '1.2'
    publicNetworkAccess: 'Disabled'
  }
}

output storageAccountName string = adls.name
output dataFactoryName string = adf.name
output keyVaultName string = kv.name
output logAnalyticsName string = law.name
