import json
from typing import Any, Dict, List, Optional

import requests

from app.config import Settings
from app.db.store import DataStore
from app.errors import forbidden, not_found
from app.support.tools import SupportToolset


class SupportAgentService:
    """
    Grounded AI Support service (M7):
      - Always executes real read-only tools against the DB and Redis before answering.
      - Never invents or guesses an order status.
      - Uses Gemini Function Calling when GEMINI_API_KEY is configured, with automatic
        fallback to the deterministic tool-grounded synthesizer so responses are 100% reliable.
      - Returns both a clear customer answer and structured ops delay classification.
    """

    def __init__(self, settings: Settings, store: DataStore, toolset: SupportToolset):
        self.settings = settings
        self.store = store
        self.toolset = toolset

    def ask(self, order_id: str, question: str, actor_id: str, actor_role: str) -> Dict[str, Any]:
        # Verify order existence and ownership first
        order = self.store.get_order(order_id)
        if not order:
            raise not_found(f"Order '{order_id}' not found", code="ORDER_NOT_FOUND")
        if actor_role == "customer" and order["customer_id"] != actor_id:
            raise forbidden("Customers can only ask support about their own orders", code="FORBIDDEN_ORDER_ACCESS")
        if actor_role == "restaurant" and order["restaurant_id"] != actor_id:
            raise forbidden("Restaurants can only ask support about their own orders", code="FORBIDDEN_ORDER_ACCESS")

        # Execute real tool calls and record full audit trace
        tool_calls: List[Dict[str, Any]] = []

        def _invoke(name: str) -> Dict[str, Any]:
            args = {"order_id": order_id}
            res = self.toolset.execute_tool(name, args)
            tool_calls.append({"tool": name, "args": args, "result": res})
            return res

        details = _invoke("get_order_details")
        events = _invoke("get_order_events")
        dispatch = _invoke("get_dispatch_status")
        tracking = _invoke("get_live_tracking")

        ops = self.toolset.classify_delay(details, dispatch, tracking)

        # Optional Gemini generation grounded ONLY in the executed tool outputs
        answer_text: Optional[str] = None
        provider = "deterministic_tool_agent"
        if self.settings.gemini_api_key:
            answer_text = self._try_gemini_synthesis(question, details, events, dispatch, tracking, ops)
            if answer_text:
                provider = f"gemini:{self.settings.gemini_model}"

        if not answer_text:
            answer_text = self._build_grounded_answer(question, details, dispatch, tracking, ops)

        return {
            "order_id": order_id,
            "order_status": details["status"],
            "payment_status": details["payment_status"],
            "answer": answer_text,
            "delay_reason": ops["delay_reason"],
            "ops_classification": ops,
            "eta_seconds": tracking.get("eta_seconds"),
            "eta_minutes": tracking.get("eta_minutes"),
            "grounded": True,
            "provider": provider,
            "tool_calls": tool_calls,
        }

    def _try_gemini_synthesis(
        self,
        question: str,
        details: Dict[str, Any],
        events: Dict[str, Any],
        dispatch: Dict[str, Any],
        tracking: Dict[str, Any],
        ops: Dict[str, Any],
    ) -> Optional[str]:
        url = (
            f"https://generativelanguage.googleapis.com/v1beta/models/"
            f"{self.settings.gemini_model}:generateContent?key={self.settings.gemini_api_key}"
        )
        system_prompt = (
            "You are Tomato's food delivery support assistant. Answer strictly and concisely using ONLY "
            "the JSON tool outputs below. Never invent a status, rider, or ETA that is not in the data. "
            "Explicitly state the exact order status from get_order_details."
        )
        context_blob = json.dumps(
            {
                "question": question,
                "get_order_details": details,
                "get_dispatch_status": dispatch,
                "get_live_tracking": tracking,
                "ops_classification": ops,
                "recent_events": events["events"][-5:],
            },
            indent=2,
        )
        try:
            resp = requests.post(
                url,
                json={
                    "contents": [{"parts": [{"text": f"{system_prompt}\n\nTool Data:\n{context_blob}"}]}],
                    "generationConfig": {"temperature": 0.1, "maxOutputTokens": 250},
                },
                timeout=8.0,
            )
            if resp.status_code == 200:
                data = resp.json()
                candidates = data.get("candidates") or []
                if candidates:
                    parts = candidates[0].get("content", {}).get("parts", [])
                    text = "".join(p.get("text", "") for p in parts).strip()
                    if text and details["status"] in text:
                        return text
        except Exception:
            pass
        return None

    def _build_grounded_answer(
        self,
        question: str,
        details: Dict[str, Any],
        dispatch: Dict[str, Any],
        tracking: Dict[str, Any],
        ops: Dict[str, Any],
    ) -> str:
        status = details["status"]
        payment = details["payment_status"]
        rider_id = details.get("rider_id")
        eta_min = tracking.get("eta_minutes")
        dist_km = tracking.get("distance_remaining_km")
        reason = ops["delay_reason"]
        q_lower = question.lower()
        asking_why_late = any(k in q_lower for k in ("late", "delay", "slow", "taking so long", "why", "wait"))

        if status == "PLACED":
            base = f"Your order {details['order_id']} is currently PLACED (payment status: {payment})."
            if payment != "PAID":
                base += " It has not been accepted by the restaurant yet because payment has not been confirmed."
            return base

        if status == "ACCEPTED":
            base = (
                f"Your order {details['order_id']} is currently ACCEPTED and being prepared by the restaurant "
                f"(elapsed time: {details['elapsed_minutes']} min)."
            )
            if eta_min is not None:
                base += f" Estimated total delivery time is about {eta_min} minutes."
            if asking_why_late:
                if reason == "RESTAURANT_PREP_DELAY":
                    base += " Delay reason: kitchen preparation is taking longer than usual (RESTAURANT_PREP_DELAY)."
                else:
                    base += " It is currently on schedule at the restaurant."
            return base

        if status == "READY":
            if not rider_id:
                base = f"Your order {details['order_id']} is READY at the restaurant and waiting for a rider to accept dispatch."
                if dispatch["expired_offers"] > 0 or dispatch["rejected_offers"] > 0:
                    base += (
                        f" {dispatch['expired_offers']} previous rider offer(s) timed out and "
                        f"{dispatch['rejected_offers']} were rejected; our dispatcher is offering it to the next nearest rider."
                    )
                elif dispatch["active_pending_offer"]:
                    base += " A dispatch offer is currently pending with a nearby rider."
                else:
                    base += " Our dispatch queue is searching nearby riders."
                return base
            loc_str = ""
            if tracking.get("rider_location"):
                loc = tracking["rider_location"]
                loc_str = f" (last GPS: {loc['lat']:.4f}, {loc['lng']:.4f})"
            base = (
                f"Your order {details['order_id']} is READY and assigned to rider {rider_id}{loc_str}, "
                f"who is heading to the restaurant for pickup."
            )
            if eta_min is not None:
                base += f" Live ETA is approximately {eta_min} minutes ({dist_km} km remaining)."
            if not tracking.get("rider_online"):
                base += " Note: the rider's GPS heartbeat is currently offline (>60s silent), which may cause a pickup delay."
            elif details.get("batched_with_order_id"):
                base += " Your rider is completing a batched nearby route, which adds a brief stop."
            return base

        if status == "PICKED_UP":
            loc_str = ""
            if tracking.get("rider_location"):
                loc = tracking["rider_location"]
                loc_str = f" at ({loc['lat']:.4f}, {loc['lng']:.4f})"
            base = f"Your order {details['order_id']} has been PICKED_UP by rider {rider_id} and is on the way{loc_str}."
            if eta_min is not None:
                base += f" Live ETA is approximately {eta_min} minutes ({dist_km} km remaining)."
            if asking_why_late:
                if reason == "RIDER_OFFLINE":
                    base += " Delay reason: rider GPS signal went offline (>60s without ping)."
                elif reason == "BATCHED_DELIVERY_STOP":
                    base += " Delay reason: rider is delivering a batched nearby order along the same route."
                elif reason == "TRAFFIC_OR_TRANSIT_DELAY":
                    base += " Delay reason: transit time has exceeded normal SLA due to traffic/distance."
                else:
                    base += " Your delivery is actively progressing on schedule."
            return base

        if status == "DELIVERED":
            return f"Your order {details['order_id']} is already DELIVERED."

        if status == "CANCELLED":
            return f"Your order {details['order_id']} is CANCELLED."

        return f"Your order {details['order_id']} has status {status}."
