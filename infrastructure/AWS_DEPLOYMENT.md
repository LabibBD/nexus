# Optional AWS deployment evaluation

**Decision:** Terraform is a good fit once an AWS deployment is authorized. Compose remains the verified deployment for this project. No AWS configuration was applied, and the current SDK adapters accept local endpoints only.

## Proposed service mapping

| Local component | Potential AWS deployment |
| --- | --- |
| Application image and API | ECR, an ECS Fargate service, and an HTTPS Application Load Balancer using the API readiness endpoint |
| Publisher, workers, audit publisher | Separate ECS services using the same image with distinct commands and task IAM roles |
| PostgreSQL | Private RDS PostgreSQL with TLS, backups, and explicit connection budgets for replicas |
| ElasticMQ | SQS standard source queue and matching DLQ with a redrive policy |
| DynamoDB Local | DynamoDB table keyed by `job_id` and `event_id` |
| Alembic one-shot service | A single ECS migration task whose successful exit gates application rollout |
| Process telemetry | CloudWatch structured logs and alarms for queue age, DLQ depth and publisher failures |

Managed services reduce the work of operating the broker and databases. ECS allows independent scaling by role and keeps the process model familiar. Worker scaling could use the backlog per running worker, with bounds set by PostgreSQL connection capacity and measured job duration. RDS, Fargate, the load balancer, network egress or private endpoints, and log retention are the main cost decisions to review before deployment. Compose remains the lower-complexity option for local reliability work and benchmarking. [AWS asynchronous queue reference architecture](https://docs.aws.amazon.com/reference-architecture-diagrams/latest/autoscaling-async-job-queues/autoscaling-async-job-queues.html)

## Terraform and application ownership

Terraform would own networking, security groups, IAM, queues and redrive attributes, the audit table, and ECS service definitions. The deployment workflow would build and select an immutable application image and run the migration exactly once per rollout. Runtime task roles would use the AWS credential chain with scoped permissions for dispatch, receive/delete/change-visibility, or audit writes. Production adapters would need an explicit cloud configuration path and tests while preserving the local default. Resource creation and redrive mutation would move out of the runtime, and database secrets would be provided through a secret store. [ECS task IAM guidance](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/security-iam-roles.html)

If deployment is authorized, start with provider and module version locks, a versioned S3 state bucket with locking, and a reviewable plan. Keep state and credentials out of Git. Review rollback of image updates independently from migration compatibility. A successful Terraform plan would validate infrastructure configuration. An authorized integration run would still be needed to validate cloud IAM and AWS behavior. [Terraform S3 backend and locking](https://developer.hashicorp.com/terraform/language/backend/s3)
