# Serverless compute and a firewalled storage account

This note explains why a serverless pipeline can fail with a 403 on a storage
account that has its firewall set to `Deny`, and how to fix it. It is based on
the public Azure Databricks documentation for serverless networking. Check the
current documentation before you apply it, because this area changes often.

## The problem

Classic compute runs in a VNet that you own (or in a managed VNet in your
subscription). You can allow that VNet on the storage firewall.

Serverless compute runs in the Databricks serverless compute plane, in a
Databricks-owned subscription. Its traffic does not come from your VNet. The
storage firewall does not know it, so it returns `403 AuthorizationFailure`
or `This request is not authorized to perform this operation`.

The resource instance rule for the access connector (see `terraform/main.tf`)
does not solve this. That rule lets Azure services that act as the connector
identity through. It does not open a network path for serverless clusters
that read data with that identity.

## The fix: a network connectivity config (NCC)

An NCC is an account-level object. You bind it to one or more workspaces in
the same region. It gives serverless compute one of two network paths:

1. **Private endpoint rules (recommended).** Databricks creates a private
   endpoint from the serverless plane to your storage account, one per
   sub-resource (`dfs`, `blob`). A storage owner approves each endpoint
   connection. Traffic then stays on the Azure backbone. `serverless_ncc.tf`
   creates these rules when `create_ncc = true`.
2. **Stable service subnets.** The NCC lists Azure subnet IDs that serverless
   traffic uses. You add these subnets to the storage firewall. In this
   design, put them in `allowed_subnet_ids`. Use this path only when private
   endpoints are not possible.

## Steps

1. Get a Databricks account admin. Workspace admins cannot create an NCC.
2. Set `create_ncc = true` and `databricks_account_id`, then run `terraform apply`.
3. In the storage account, open **Networking > Private endpoint connections**.
4. Approve the two pending connections (`dfs` and `blob`).
5. Wait until the rules show `ESTABLISHED` in the account console. This can take several minutes.
6. Restart the serverless pipeline. New serverless clusters pick up the NCC; running ones may not.

## Things to check when it still fails

- The NCC and the workspace are in the same Azure region.
- The NCC binding exists for the workspace ID (not the workspace resource ID).
- Both `dfs` and `blob` rules exist. Auto Loader and Delta use both endpoints.
- The access connector still has `Storage Blob Data Contributor` on the account.
- Private endpoints have a cost. Check the account limits on rules per NCC.

## Status in this repository

None of this is tested. No NCC, workspace or storage account was created.
The Terraform for the NCC follows the public provider documentation for
`databricks_mws_network_connectivity_config`,
`databricks_mws_ncc_private_endpoint_rule` and `databricks_mws_ncc_binding`.
