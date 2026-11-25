---
navigation_title: "Cluster state encryption"
description: "How Elasticsearch encrypts sensitive values stored in cluster state using a cluster state encryption key, including password requirements, key rotation, and recovery."
applies_to:
  stack: ga 9.5
products:
  - id: elasticsearch
---

# Cluster state encryption [cluster-state-encryption]

Some {{es}} features need to store sensitive values, such as credentials for {{esql}} data federation, in cluster state. With **cluster state encryption**, this data is protected both at rest and in transit between nodes, so that secrets are never persisted or replicated in plain text.

These feature-managed secrets differ from [secure settings](docs-content://deploy-manage/security/secure-settings.md) in the {{es}} keystore. Secure settings are provided by the operator and stored locally on each node. They are not designed for secrets that features create or update through cluster APIs and then store in cluster state.

{{es}} generates a single, cluster-wide encryption key automatically. Features that need to persist secrets never handle the key directly. They call an internal encryption service that encrypts and decrypts values on their behalf. The key itself is never exposed through any API.

The first feature to use cluster state encryption is [{{esql}} data federation](/reference/query-languages/esql/esql-data-federation.md), which encrypts the credentials used to connect to external data sources.

:::{note}
Cluster state encryption is distinct from [customer-managed encryption keys](docs-content://deploy-manage/security/encrypt-deployment-with-customer-managed-encryption-key.md). Customer-managed keys protect an {{ech}} deployment's files and snapshots at the infrastructure layer. Cluster state encryption protects feature-managed secrets before {{es}} stores or replicates them in cluster state. The two mechanisms are complementary.
:::

## How the cluster state encryption key works [cluster-state-encryption-key-lifecycle]

{{es}} generates the cluster state encryption key automatically and stores it in cluster state, where it's distributed to every node. It's excluded from cluster state REST responses and from snapshots.

Each node keeps a copy of the key in memory. To survive a restart, a node also persists a copy of the key to local disk, protected by a password so it isn't stored in plain text.

## Protect the cluster state encryption key with a password [cluster-state-encryption-key-password]

To let a node persist the key to disk, it needs a password configured as a [secure setting](docs-content://deploy-manage/security/secure-settings.md) in the {{es}} keystore:

`cluster.state.encryption.password.<id>`
:   A secure setting holding an encryption password, identified by `<id>`.

`cluster.state.encryption.active_password_id`
:   The `<id>` of the password currently used to protect newly written keys.

These settings are node-local. Configure a different password value on each node. Password IDs can be the same across nodes.

Every master-eligible and data node needs a password. These nodes write cluster state to disk, and a node that can't persist the key can't persist cluster state at all. Other nodes, such as dedicated coordinating nodes, don't need one. Starting with {{es}} 9.5.8 and 9.6.1, {{es}} enforces this:

* {{es}} creates the cluster state encryption key only once every master-eligible and data node has a password configured. Until then, the elected master logs a warning that names the nodes without one, reports them in its health report, and checks again periodically. During a rolling upgrade it also waits until every node is upgraded, and logs a separate warning while it does.
* Once the key exists, a master-eligible or data node without a password can't join the cluster. It logs a message containing `cannot join the cluster: the cluster uses a cluster state encryption key` and keeps retrying. Configure the password in its keystore and restart it, or reload its secure settings. During a rolling upgrade, a node that still runs an earlier version isn't checked when it joins, so configure the password before you restart a node that doesn't have one.
* {{es}} rejects a secure settings reload that would remove the password from a master-eligible or data node, even before the key exists, since the elected master might already be creating it. To remove the password, update the keystore and restart the node. After a restart, a node without a password can't join the cluster once the key exists, until you configure the password again.
* A password that's configured but can't be used, such as one shorter than 14 characters in FIPS mode, counts as missing.

:::{warning}
Add both settings to every node's keystore before you reload secure settings on any node, and before any new node joins. A node without the password can't save cluster state. Refer to [known issues](/release-notes/known-issues.md#elasticsearch-9.6.0-known-issues).
:::

**On {{ech}} and {{ece}}**, the control plane supplies this password automatically.

**On self-managed standalone Stack** deployments, this password is generated by the [automatic security setup](docs-content://deploy-manage/security/self-auto-setup.md) on a node's first start, and stored in the keystore as `cluster.state.encryption.password.autoconfigured`.

If the automatic security setup doesn't run, [configure the password on every node](#cluster-state-encryption-configure-password) yourself.

`cluster.state.encryption.required`
:   Whether a password is required before {{es}} will store secrets using the cluster state encryption key. Defaults to `true`.

    :::{warning}
    Setting this to `false` is not recommended. {{es}} falls back to storing secrets in plain text instead, and logs a warning.

    :::

### Configure the password on every node [cluster-state-encryption-configure-password]

1. On every node, add a password and set it as active. For example, to use the password ID `v1`:

   ```sh
   bin/elasticsearch-keystore add cluster.state.encryption.password.v1
   bin/elasticsearch-keystore add cluster.state.encryption.active_password_id
   ```

   Enter `v1` when prompted for `active_password_id`.

2. On every node, confirm that both settings are listed:

   ```sh
   bin/elasticsearch-keystore list
   ```

3. Reload secure settings on all nodes at once:

   ```console
   POST /_nodes/reload_secure_settings
   ```

   Check that every node is in the response and that each node's `secure_setting_names` includes both settings. Don't reload nodes one at a time. The elected master can briefly step down while the nodes reload.

4. Send the following request directly to each node:

   ```console
   GET /_health_report/cluster_state_encryption
   ```

   Each node should report a green status, with `active_password_id` and `metadata_password_id` set to `v1`.

### Recover a node that's missing the password [cluster-state-encryption-recover-missing-password]

A master-eligible node without the password rejects cluster state updates but doesn't log an error itself. Instead, the elected master or another master-eligible node logs an error that names the affected node and contains `cannot wrap PEK for disk`. A data-only node logs the error itself. If most master-eligible nodes are affected, the cluster has no elected master, and the `cluster_state_encryption` health indicator reports an `unknown` status on every node.

1. Find the nodes missing the password by running `bin/elasticsearch-keystore list` on each node, or by checking the logs for the node names in `cannot wrap PEK for disk` errors.
2. Add `cluster.state.encryption.password.<id>` and `cluster.state.encryption.active_password_id` to the keystore of each affected node. Any password works.
3. Reload secure settings:

   ```console
   POST /_nodes/reload_secure_settings
   ```

   A node that the elected master has removed from the cluster isn't included in the response. Send the following request directly to each such node:

   ```console
   POST /_nodes/_local/reload_secure_settings
   ```

4. Once most master-eligible nodes have the password, the cluster elects a master. Send `GET /_health_report/cluster_state_encryption` directly to each node and check that it reports a green status.

Don't reset the cluster state encryption key to recover. Adding the password to the affected nodes restores the cluster without losing data.

### Upgrade existing deployments [cluster-state-encryption-upgrades]

You don't need to configure an encryption password to upgrade an existing deployment. If no password is configured after the upgrade, the cluster remains healthy and reports that cluster state encryption is not configured. Because encryption is required by default, {{es}} rejects attempts to store feature-managed secrets with an HTTP `503` response until a password is configured.

If the deployment already has a cluster state encryption key, check that every master-eligible and data node has a password before you upgrade to {{es}} 9.5.8, 9.6.1, or later. On earlier versions, a data node without a password logs `cannot wrap PEK for disk` errors but stays in the cluster. After the upgrade, that node can't rejoin the cluster when it restarts, until you configure the password. To find and fix such nodes, follow [Recover a node that's missing the password](#cluster-state-encryption-recover-missing-password).

* **Self-managed deployments:** Automatic security setup doesn't run again during an upgrade. Before a feature first stores a managed secret, [configure the password on every node](#cluster-state-encryption-configure-password). A restart isn't required.
* **{{eck}} deployments:** ECK doesn't provision the password automatically during an upgrade. Before a feature first stores a managed secret, configure `cluster.state.encryption.password.<id>` and `cluster.state.encryption.active_password_id` through [ECK secure settings](docs-content://deploy-manage/security/k8s-secure-settings.md), then call `POST /_nodes/reload_secure_settings`. A restart isn't required.
* **{{ech}} and {{ece}} deployments:** When an existing deployment is upgraded to 9.5 or later, the control plane provisions the password and reloads the secure settings automatically.

### Rotate the encryption password [cluster-state-encryption-password-rotation]

You can rotate each node's password independently without restarting {{es}}. The following procedure rotates the password on one node. Repeat it for any other nodes whose passwords you want to rotate. Keep a node's old password available until that node has loaded the new password and rewrapped its on-disk copy of the cluster state encryption key.

1. Add the new password to the node's local {{es}} keystore. For example, to use the password ID `v2`:

   ```sh
   bin/elasticsearch-keystore add cluster.state.encryption.password.v2
   ```

2. On the same node, set `cluster.state.encryption.active_password_id` to `v2`:

   ```sh
   bin/elasticsearch-keystore add -f cluster.state.encryption.active_password_id
   ```

3. Reload the secure settings on that node:

   ```console
   POST /_nodes/<node_id>/reload_secure_settings
   ```

4. Send the following request directly to the node's HTTP endpoint:

   ```console
   GET /_health_report/cluster_state_encryption
   ```

   Before proceeding, verify that the node reports a green status and that both `active_password_id` and `metadata_password_id` are `v2`.

5. Remove the old password from the node's keystore, then reload the secure settings on that node again.

## Automatic key rotation [cluster-state-encryption-key-rotation]

{{es}} rotates the cluster state encryption key (not the password in the keystore) automatically. You can control the schedule with:

`xpack.encryption.key_rotation.interval`
:   How often the key is rotated. Defaults to `30d`. Set to `0` to disable automatic rotation.

`xpack.encryption.key_rotation.check_interval`
:   How often {{es}} checks whether rotation is due. Defaults to `1h`, must be at least `1s`, and can't be greater than `key_rotation.interval`.

## Check cluster state encryption health [cluster-state-encryption-key-health]

The `cluster_state_encryption` health indicator reports on the status of the cluster state encryption:

* **Green**: encryption is either working normally, or hasn't been configured (which is expected on most self-managed clusters that haven't set a password).
* **Yellow**: a password is missing where one is required, a master-eligible or data node can't persist the key to disk, {{es}} failed to decrypt the key, or the elected master is waiting for nodes without a password before it creates the key.

The health report is calculated by the node that receives the request. Only the elected master knows which nodes it's waiting for: send the request to the elected master to see them in `nodes_without_password`.

## Reset the cluster state encryption key [cluster-state-encryption-key-reset]

:::{warning}
Resetting the cluster state encryption key is **destructive and irreversible**. Any data that was encrypted with the previous key is permanently lost.
:::

As a last resort, if the encryption password is lost or corrupted and can't be recovered, you can discard the current cluster state encryption key and everything encrypted with it:

```console
POST /_encryption/_reset?accept_data_loss=true
```

The `accept_data_loss=true` query parameter is required. {{es}} generates a new cluster state encryption key on the next write.

## Related topics [cluster-state-encryption-related-topics]

The first Elastic feature to use cluster state encryption is [{{esql}} data federation](/reference/query-languages/esql/esql-data-federation.md), which encrypts the credentials used to connect to external data sources.

To learn more about the concepts and tools involved, refer to:

* [Cluster state](docs-content://deploy-manage/distributed-architecture/discovery-cluster-formation/cluster-state-overview.md)
* [Secure settings](docs-content://deploy-manage/security/secure-settings.md)
* [`elasticsearch-keystore`](/reference/elasticsearch/command-line-tools/elasticsearch-keystore.md)
* [Automatic security setup](docs-content://deploy-manage/security/self-auto-setup.md)
* [Health API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-health-report)
