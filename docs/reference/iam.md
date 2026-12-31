# AWS permissions

With an admin user, you need nothing from this page. Read it to use a restricted user, or to see what ray-vast does in your account.

## What `up` makes in AWS

| Resource | What it is for |
|---|---|
| An EC2 instance, with its disk | The head. |
| 5 security groups | The firewall of the head. |
| An EC2 key pair | SSH to the head. |
| An IAM role and an instance profile | They let the head add and remove worker IPs in the security groups. |

They have the name `ray-vast-<cluster_name>` (the groups add `-0` … `-4`) and the tag `ray-vast-cluster=<cluster_name>`. The head is in the default VPC of the region. `down` deletes them all.

The first `up` in the account also creates the IAM policy `ray-vast-head-boundary`. All clusters use it, and `down` does not delete it.

## The head role

The role of the head can do only this:

- read the EC2 instances and security groups of the account;
- add and remove rules in the 5 security groups of its cluster.

Its permissions boundary is the policy `ray-vast-head-boundary`. So the role can never change more than the rules of security groups with the tag `ray-vast-cluster`, also if somebody changes the policy of the role later.

## The boundary policy { #the-boundary-policy }

```json
--8<-- "src/ray_vast/iam/ray-vast-head-boundary.json"
```

`up` creates this policy when it is missing. A restricted user cannot do that. Then an admin creates the policy once in the account:

```bash
IAM_DIR="$(python -c 'import ray_vast, os; print(os.path.dirname(ray_vast.__file__))')/iam"
aws iam create-policy --policy-name ray-vast-head-boundary \
    --policy-document "file://$IAM_DIR/ray-vast-head-boundary.json" --profile my-admin-profile
```

If the output says `EntityAlreadyExists`, the policy exists already.

## A restricted user { #a-restricted-user }

The policy `ray-vast-user` gives a user only what `ray-vast` needs:

- EC2: make, change and delete only resources with the tag `ray-vast-cluster`.
- EC2: start instances only from public images, in any subnet of the account.
- IAM: make and delete only roles and instance profiles with names `ray-vast-*`, and roles only with the boundary `ray-vast-head-boundary`.

Do not add `iam:CreatePolicy` to this user. A user that can create policies can also create an admin policy.

```json
--8<-- "src/ray_vast/iam/ray-vast-user.json"
```

To make the user:

1. As an admin, create [the boundary policy](#the-boundary-policy).
2. As an admin, create the policy `ray-vast-user`, the user, and an access key:

    ```bash
    IAM_DIR="$(python -c 'import ray_vast, os; print(os.path.dirname(ray_vast.__file__))')/iam"
    ACCOUNT=$(aws sts get-caller-identity --query Account --output text --profile my-admin-profile)
    aws iam create-policy --policy-name ray-vast-user \
        --policy-document "file://$IAM_DIR/ray-vast-user.json" --profile my-admin-profile
    aws iam create-user --user-name ray-vast --profile my-admin-profile
    aws iam attach-user-policy --user-name ray-vast \
        --policy-arn "arn:aws:iam::$ACCOUNT:policy/ray-vast-user" --profile my-admin-profile
    aws iam create-access-key --user-name ray-vast --profile my-admin-profile
    ```

    The last command prints the access key ID and the secret access key. Keep the secret safe.

3. Put this key in `.env`. Read [Set up AWS](../getting-started.md#aws-setup).
