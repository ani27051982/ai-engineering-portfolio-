# Identity and access

Access to Larkspur resources is controlled by roles. A role is a set of permissions, and a binding grants a role to a user, a group or a service account on an organization, a project or a single resource.

## Predefined roles

The viewer role can read resources, the editor role can change them, and the owner role can also manage bindings. Custom roles can be created at the organization level.

## Service accounts

Workloads authenticate as service accounts. Kubernetes workloads can use workload identity to obtain short-lived tokens without storing keys.
