# Clean up after a failure

Do these steps after a failed `up`, after a lost head, or when `down` reports that something is left.

## 1. Run `down`

```bash
ray-vast down cluster.yaml
```

`down` finds the resources by tag, name and label. So it works when `up` failed before it finished, when the head is gone, and when the local state file is missing.
You can run it again with no risk.

## 2. Run `down` again if something is left

`down` lists what is left and exits with code 1. Often AWS or vast is only slow to delete a resource. Run `down` again.

If `down` could not terminate the head, it says that nothing was cleaned up. The head and the vast instances can still run and cost money. Correct the AWS error and run `down` again.

Two lines can follow the list:

- `vast cleanup failed`: vast instances are left, or `down` could not check them. `HTTP 401` means that the vast key is wrong. Correct [the key](../reference/cli.md#environment-variables-and-env).
- `AWS cleanup failed`: AWS resources may be left. The AWS error is on stderr.

## 3. Remove the leftovers by hand

If something is still left after the second `down`, check each resource in this table:

| Resource | Name or marker | Where |
|---|---|---|
| vast instances | label `ray-vast:<cluster_name>` | `vastai show instances`, or the vast console |
| EC2 head | tag `ray-vast-cluster=<cluster_name>` | EC2 console |
| Security groups | `ray-vast-<cluster_name>-0` … `-4` | EC2 console |
| EC2 key pair | `ray-vast-<cluster_name>` | EC2 console, **Key Pairs** |
| IAM instance profile and role | `ray-vast-<cluster_name>` | IAM console |
| Local state | `~/.ray-vast/<cluster_name>.json`, `~/.ray-vast/<cluster_name>/` | Your laptop |

Do not delete the IAM policy `ray-vast-head-boundary`. All clusters use it.

To destroy a vast instance, run `vastai destroy instance <instance id>`.

## `down` without a vast key

Without a vast key, `down` cleans AWS only, prints a warning, and exits with code 1. A vast instance can still run and cost money.
Set the key and run `down` again. Or destroy the instances with the label `ray-vast:<cluster_name>` by hand.

Do not wait for the workers to destroy themselves. This does not always work. Read [When the head dies](../explanation/architecture.md#when-the-head-dies).
