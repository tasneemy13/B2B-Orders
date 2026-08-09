#!/usr/bin/env python3
import aws_cdk as cdk

from order_pipeline.order_pipeline_stack import OrderPipelineStack

app = cdk.App()

OrderPipelineStack(
    app,
    "OrderPipelineStack",
    env=cdk.Environment(region="eu-north-1"),
)

app.synth()
