from datetime import timedelta
from typing import Dict, Any, Optional

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import CancelledError

from src.workflows.shipping_workflow import ShippingWorkflow
from src.activities.order_activities import (
    receive_order_activity,
    validate_order_activity,
    charge_payment_activity
)

@workflow.defn
class OrderWorkflow:
    def __init__(self) -> None:
        self._order: Dict[str, Any] = {}
        self._shipping_workflow_id: Optional[str] = None
        self._dispatch_failed = False
        self._dispatch_failure_reason = ""
        self.current_step = "initialized"
        self.retry_count = 0
        self.recent_errors: list[str] = []
        self.cancelled = False
        self.manual_review_approved = False
        self.shipping_address: Optional[Dict[str, str]] = None
        self._payment_result: Optional[Dict[str, Any]] = None
        self._shipping_result: Optional[str] = None

    @workflow.run
    async def run(self, order_id: str, payment_id: str) -> str:
        """Process order from creation through shipping completion"""
        workflow.logger.info(f"Starting order workflow for {order_id}")
        
        order = {"order_id": order_id, "payment_id": payment_id}
        
        retry_policy = RetryPolicy(
            initial_interval=timedelta(seconds=1),
            backoff_coefficient=2.0,
            maximum_interval=timedelta(seconds=10),
            maximum_attempts=3
        )
        
        try:
            # Receive and validate the order
            self.current_step = "receiving_order"
            self._order = await workflow.execute_activity(
                receive_order_activity,
                order_id,
                start_to_close_timeout=timedelta(seconds=5),
                retry_policy=retry_policy
            )
            workflow.logger.info(f"Order received: {self._order}")
            
            self.current_step = "validating_order"
            is_valid = await workflow.execute_activity(
                validate_order_activity,
                self._order,
                start_to_close_timeout=timedelta(seconds=5),
                retry_policy=retry_policy
            )
            workflow.logger.info(f"Order validation: {is_valid}")
            
            # Wait for manual approval
            self.current_step = "manual_review"
            workflow.logger.info("Waiting for manual review approval...")
            
            try:
                await workflow.wait_condition(
                    lambda: self.manual_review_approved or self.cancelled,
                    timeout=timedelta(seconds=10)
                )
            except TimeoutError:
                workflow.logger.warning("Manual review timed out, auto-approving")
                self.manual_review_approved = True
            
            if self.cancelled:
                self.current_step = "cancelled"
                return f"Order {order_id} cancelled during manual review"
            
            # Process payment
            self.current_step = "charging_payment"
            self._payment_result = await workflow.execute_activity(
                charge_payment_activity,
                args=[self._order, payment_id],
                start_to_close_timeout=timedelta(seconds=5),
                retry_policy=retry_policy
            )
            workflow.logger.info(f"Payment charged: {self._payment_result}")
            
            # Handle shipping
            self.current_step = "shipping"
            if self.shipping_address:
                self._order["address"] = self.shipping_address
            
            await self._start_shipping_workflow()
            return await self._handle_shipping_completion()

        except CancelledError as e:
            workflow.logger.info(f"Order workflow cancelled: {e}")
            self.current_step = "cancelled"
            return f"Order {order_id} cancelled: {str(e)}"
        except Exception as e:
            workflow.logger.error(f"Order workflow failed: {e}")
            self.recent_errors.append(str(e))
            self.current_step = "failed"
            self.retry_count += 1
            raise

    async def _start_shipping_workflow(self) -> None:
        """Start shipping workflow on dedicated task queue"""
        self._shipping_workflow_id = f"shipping-{self._order.get('order_id')}-{workflow.now().timestamp()}"
        
        try:
            self._shipping_result = await workflow.execute_child_workflow(
                ShippingWorkflow.run,
                self._order,
                id=self._shipping_workflow_id,
                task_queue="shipping-tq",
                execution_timeout=timedelta(minutes=5),
            )
            workflow.logger.info(f"Shipping completed: {self._shipping_result}")
            
        except Exception as e:
            workflow.logger.error(f"Shipping workflow failed: {e}")
            raise

    async def _handle_shipping_completion(self) -> str:
        """Handle shipping completion or retry on failure"""
        if self._dispatch_failed:
            workflow.logger.info(f"Retrying shipping due to dispatch failure: {self._dispatch_failure_reason}")
            self._dispatch_failed = False
            self._dispatch_failure_reason = ""
            await self._start_shipping_workflow()
        
        self.current_step = "completed"
        return f"Order {self._order.get('order_id')} completed successfully"

    @workflow.signal(name="cancel_order")
    async def cancel_order(self):
        """Handle order cancellation request"""
        workflow.logger.info("Order cancellation requested")
        self.cancelled = True

    @workflow.signal(name="update_address")
    async def update_address(self, address: Dict[str, str]):
        """Update shipping address before dispatch"""
        workflow.logger.info(f"Updating shipping address: {address}")
        self.shipping_address = address

    @workflow.signal(name="approve_manual_review")
    async def approve_manual_review(self):
        """Approve manual review to proceed with payment"""
        workflow.logger.info("Manual review approved")
        self.manual_review_approved = True

    @workflow.signal(name="dispatch_failed")
    async def dispatch_failed(self, failure_info: Dict[str, Any]) -> None:
        """Handle shipping dispatch failure from child workflow"""
        self._dispatch_failed = True
        self._dispatch_failure_reason = failure_info.get("reason", "Unknown failure")
        workflow.logger.info(f"Received dispatch failure signal: {failure_info}")

    @workflow.query(name="status")
    def status(self) -> Dict[str, Any]:
        """Get current workflow state and progress"""
        return {
            "order_id": self._order.get("order_id") if self._order else None,
            "current_step": self.current_step,
            "retry_count": self.retry_count,
            "recent_errors": self.recent_errors[-5:],
            "cancelled": self.cancelled,
            "address": self.shipping_address
        }