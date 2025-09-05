from datetime import timedelta
from typing import Dict, Any

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError

from src.activities.shipping_activities import prepare_package_activity, dispatch_carrier_activity

@workflow.defn
class ShippingWorkflow:
    def __init__(self) -> None:
        self._order: Dict[str, Any] = {}
        self._package_prepared = False
        self._dispatch_attempted = False

    @workflow.run
    async def run(self, order: Dict[str, Any]) -> str:
        """Handle package preparation and carrier dispatch"""
        self._order = order
        order_id = order.get("order_id", "unknown")
        
        workflow.logger.info(f"Starting shipping workflow for order {order_id}")
        
        try:
            await self._prepare_package()
            result = await self._dispatch_carrier()
            
            workflow.logger.info(f"Shipping completed successfully for order {order_id}")
            return result
            
        except Exception as e:
            workflow.logger.error(f"Shipping workflow failed for order {order_id}: {str(e)}")
            await self._signal_parent_dispatch_failed(str(e))
            raise

    async def _prepare_package(self) -> None:
        """Prepare package for shipping"""
        try:
            result = await workflow.execute_activity(
                prepare_package_activity,
                self._order,
                start_to_close_timeout=timedelta(seconds=30),
                retry_policy=RetryPolicy(
                    initial_interval=timedelta(seconds=1),
                    backoff_coefficient=2.0,
                    maximum_interval=timedelta(seconds=10),
                    maximum_attempts=5,
                ),
            )
            self._package_prepared = True
            workflow.logger.info(f"Package preparation result: {result}")
            
        except ActivityError as e:
            workflow.logger.error(f"Package preparation failed after retries: {e}")
            raise

    async def _dispatch_carrier(self) -> str:
        """Dispatch carrier for package delivery"""
        self._dispatch_attempted = True
        try:
            result = await workflow.execute_activity(
                dispatch_carrier_activity,
                self._order,
                start_to_close_timeout=timedelta(seconds=30),
                retry_policy=RetryPolicy(
                    initial_interval=timedelta(seconds=1),
                    backoff_coefficient=2.0,
                    maximum_interval=timedelta(seconds=10),
                    maximum_attempts=5,
                ),
            )
            workflow.logger.info(f"Carrier dispatch result: {result}")
            return result
            
        except ActivityError as e:
            workflow.logger.error(f"Carrier dispatch failed after retries: {e}")
            raise

    async def _signal_parent_dispatch_failed(self, reason: str) -> None:
        """Notify parent workflow of dispatch failure"""
        try:
            parent_workflow_id = f"order-workflow-{self._order.get('order_id')}"
            parent_handle = workflow.get_external_workflow_handle(parent_workflow_id)
            
            await parent_handle.signal(
                "dispatch_failed",
                {
                    "order_id": self._order.get("order_id"),
                    "reason": reason,
                    "shipping_workflow_id": workflow.info().workflow_id
                }
            )
            workflow.logger.info(f"Signaled parent workflow about dispatch failure: {reason}")
            
        except Exception as e:
            workflow.logger.error(f"Failed to signal parent workflow: {e}")

    @workflow.query
    def get_status(self) -> Dict[str, Any]:
        """Get current shipping workflow status"""
        return {
            "order_id": self._order.get("order_id"),
            "package_prepared": self._package_prepared,
            "dispatch_attempted": self._dispatch_attempted,
            "workflow_id": workflow.info().workflow_id,
            "run_id": workflow.info().run_id
        }