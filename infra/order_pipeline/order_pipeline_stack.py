from aws_cdk import (
    CfnOutput,
    Duration,
    RemovalPolicy,
    Stack,
    aws_dynamodb as dynamodb,
    aws_iam as iam,
    aws_lambda as _lambda,
    aws_lambda_event_sources as event_sources,
    aws_logs as logs,
    aws_sqs as sqs,
)
from constructs import Construct

RULE_VERSION = "2.2.0"


class OrderPipelineStack(Stack):
    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # ------------------------------------------------------------------
        # Table
        #
        # Single-table design, append-only:
        #   PK = ORDER#<order_id>
        #   SK = ORDER | DECISION | ACTION
        #
        # Every write is a new item (never an update to an existing SK), so
        # lineage for a given order is just the three items sharing its PK,
        # and the stream only ever sees INSERT events for this pipeline.
        # ------------------------------------------------------------------
        table = dynamodb.Table(
            self,
            "OrdersTable",
            table_name="orders",
            partition_key=dynamodb.Attribute(name="PK", type=dynamodb.AttributeType.STRING),
            sort_key=dynamodb.Attribute(name="SK", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            stream=dynamodb.StreamViewType.NEW_IMAGE,
            removal_policy=RemovalPolicy.RETAIN,
        )

        # ------------------------------------------------------------------
        # Dead-letter queues (one per function). These catch stream batches
        # that fail all retries on the event source mapping, not general
        # Lambda invocation errors.
        # ------------------------------------------------------------------
        decision_dlq = sqs.Queue(
            self,
            "DecisionEngineDLQ",
            queue_name="order-pipeline-decision-engine-dlq",
            retention_period=Duration.days(14),
        )
        action_dlq = sqs.Queue(
            self,
            "ActionDLQ",
            queue_name="order-pipeline-action-dlq",
            retention_period=Duration.days(14),
        )

        # ------------------------------------------------------------------
        # Log groups (explicit, so retention is pinned rather than defaulted
        # to "never expire").
        # ------------------------------------------------------------------
        decision_log_group = logs.LogGroup(
            self,
            "DecisionEngineLogGroup",
            log_group_name="/aws/lambda/order-pipeline-decision-engine",
            retention=logs.RetentionDays.ONE_WEEK,
            removal_policy=RemovalPolicy.DESTROY,
        )
        action_log_group = logs.LogGroup(
            self,
            "ActionLogGroup",
            log_group_name="/aws/lambda/order-pipeline-action",
            retention=logs.RetentionDays.ONE_WEEK,
            removal_policy=RemovalPolicy.DESTROY,
        )

        # ------------------------------------------------------------------
        # Lambda 1: decision engine
        #   ORDER item lands -> score it -> write a DECISION item.
        # ------------------------------------------------------------------
        decision_fn = _lambda.Function(
            self,
            "DecisionEngineFunction",
            function_name="order-pipeline-decision-engine",
            runtime=_lambda.Runtime.PYTHON_3_12,
            architecture=_lambda.Architecture.ARM_64,
            handler="handler.handler",
            code=_lambda.Code.from_asset("lambda/decision_engine"),
            timeout=Duration.seconds(30),
            memory_size=256,
            log_group=decision_log_group,
            environment={
                "TABLE_NAME": table.table_name,
                "RULE_VERSION": RULE_VERSION,
            },
        )
        table.grant_read_write_data(decision_fn)

        # ------------------------------------------------------------------
        # Lambda 2: action
        #   DECISION item lands -> read the ORDER item -> write an ACTION item.
        # ------------------------------------------------------------------
        action_fn = _lambda.Function(
            self,
            "ActionFunction",
            function_name="order-pipeline-action",
            runtime=_lambda.Runtime.PYTHON_3_12,
            architecture=_lambda.Architecture.ARM_64,
            handler="handler.handler",
            code=_lambda.Code.from_asset("lambda/action"),
            timeout=Duration.seconds(30),
            memory_size=256,
            log_group=action_log_group,
            environment={
                "TABLE_NAME": table.table_name,
            },
        )
        table.grant_read_write_data(action_fn)

        # ------------------------------------------------------------------
        # Event source mappings.
        #
        # This is what stops the loop: each mapping is filtered on the SK of
        # the *new* item, not just "any write to the table".
        #
        #   DecisionEngineFunction <- INSERT where NewImage.SK == "ORDER"
        #   ActionFunction         <- INSERT where NewImage.SK == "DECISION"
        #
        # Trace the writes through the filters:
        #   ORDER item written    -> matches decision_fn's filter only
        #   DECISION item written -> matches action_fn's filter only
        #     (decision_fn's own write does NOT match its own filter, since
        #      SK == "DECISION" != "ORDER" -> no self-retrigger)
        #   ACTION item written   -> matches neither filter -> chain stops
        #
        # eventName == "INSERT" is also pinned explicitly, even though the
        # table is append-only today, so a future MODIFY/REMOVE on these
        # items (TTL expiry, manual fix-up, etc.) can never accidentally
        # re-enter the pipeline.
        # ------------------------------------------------------------------
        decision_fn.add_event_source(
            event_sources.DynamoEventSource(
                table,
                starting_position=_lambda.StartingPosition.TRIM_HORIZON,
                batch_size=10,
                max_batching_window=Duration.seconds(5),
                retry_attempts=3,
                bisect_batch_on_error=True,
                report_batch_item_failures=True,
                on_failure=event_sources.SqsDlq(decision_dlq),
                filters=[
                    _lambda.FilterCriteria.filter(
                        {
                            "eventName": _lambda.FilterRule.is_equal("INSERT"),
                            "dynamodb": {
                                "NewImage": {
                                    "SK": {"S": _lambda.FilterRule.is_equal("ORDER")},
                                },
                            },
                        }
                    ),
                ],
            )
        )

        action_fn.add_event_source(
            event_sources.DynamoEventSource(
                table,
                starting_position=_lambda.StartingPosition.TRIM_HORIZON,
                batch_size=10,
                max_batching_window=Duration.seconds(5),
                retry_attempts=3,
                bisect_batch_on_error=True,
                report_batch_item_failures=True,
                on_failure=event_sources.SqsDlq(action_dlq),
                filters=[
                    _lambda.FilterCriteria.filter(
                        {
                            "eventName": _lambda.FilterRule.is_equal("INSERT"),
                            "dynamodb": {
                                "NewImage": {
                                    "SK": {"S": _lambda.FilterRule.is_equal("DECISION")},
                                },
                            },
                        }
                    ),
                ],
            )
        )

        # ------------------------------------------------------------------
        # Read-only IAM user for external assessment/review access. No
        # console password or access keys are provisioned here -- minting a
        # credential in source (even encrypted) means it ends up in the CFN
        # template/state; set one out-of-band via `aws iam
        # create-login-profile` (console) or `aws iam create-access-key`
        # (programmatic) once, after this deploys.
        # ------------------------------------------------------------------
        iam.User(
            self,
            "AssessmentReviewer",
            user_name="assessment-reviewer",
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name("ReadOnlyAccess"),
            ],
        )

        CfnOutput(
            self,
            "AssessmentReviewerConsoleSignInUrl",
            value=f"https://{Stack.of(self).account}.signin.aws.amazon.com/console",
            description=(
                "Console sign-in URL for assessment-reviewer. Set a console "
                "password via IAM (Security credentials tab, or `aws iam "
                "create-login-profile --user-name assessment-reviewer`) "
                "before this is usable."
            ),
        )
