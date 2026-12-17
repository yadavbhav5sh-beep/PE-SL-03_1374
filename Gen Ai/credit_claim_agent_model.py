"""Task 9 — Late-delivery credit agent (serving model).

The served agent applies the rules strictly in order (Delivery -> Damage -> Claim
window -> Exclusions -> Amount -> Approval). Shipment facts, exception codes and
contract terms are obtained through the Unity Catalog functions registered in
`sarathlog.ops`, and every amount is calculated by a function, never by a language
model. The only LLM call is claim-intent classification, which treats the claim text
as untrusted data and never follows instructions inside it.

Deployed endpoints need DATABRICKS_HOST and DATABRICKS_TOKEN environment variables
(so the SDK can reach the Unity Catalog functions through the SQL warehouse).
"""
import json
import os
from datetime import datetime

import mlflow.pyfunc
import pandas as pd
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState

CREDIT_APPROVAL_LIMIT_INR = 5000.0
WAREHOUSE_ID = os.environ.get("CREDIT_AGENT_WAREHOUSE_ID", "c706498eb9e1314b")


def _scalar(v):
    """Statement-execution API values come back JSON-encoded (or raw strings)."""
    if v is None:
        return None
    try:
        return json.loads(v)
    except Exception:
        return v


def _ts(v):
    if v is None or isinstance(v, datetime):
        return v
    return datetime.fromisoformat(str(v).replace("Z", "+00:00").replace(" ", "T"))


class ServingFunctionGateway:
    """Unity Catalog function calls over the SQL statement execution API."""

    def __init__(self, warehouse_id=WAREHOUSE_ID):
        self.warehouse_id = warehouse_id
        self.w = WorkspaceClient()

    def _one(self, sql):
        resp = self.w.statement_execution.execute_statement(
            statement=sql, warehouse_id=self.warehouse_id, wait_timeout="50s"
        )
        if resp.status.state != StatementState.SUCCEEDED:
            msg = getattr(resp.status.error, "message", "") if resp.status.error else ""
            raise RuntimeError(f"statement failed: {resp.status.state} {msg}")
        arr = resp.result.data_array or []
        return arr[0][0] if arr else None

    def get_shipment_facts(self, shipment_id):
        s = _scalar(self._one(f"SELECT sarathlog.ops.get_shipment_facts('{shipment_id}') AS r"))
        if s is None:
            return None
        d = s if isinstance(s, dict) else json.loads(s)
        return {
            "customer_id": d["customer_id"],
            "contract_id": d["contract_id"],
            "service_level": d["service_level"],
            "promised_by": _ts(d["promised_by"]),
            "delivery_time": _ts(d["delivery_time"]),
            "freight_inr": float(d["freight_inr"]) if d["freight_inr"] is not None else None,
            "delivered": bool(d["delivered"]),
            "on_time": d["on_time"],
            "failed_attempts": int(d["failed_attempts"]) if d["failed_attempts"] is not None else None,
            "current_status": d["current_status"],
        }

    def get_failed_attempt_exception_codes(self, shipment_id):
        r = _scalar(self._one(
            f"SELECT sarathlog.ops.get_failed_attempt_exception_codes('{shipment_id}') AS r"))
        if isinstance(r, str):
            r = json.loads(r)
        return list(r or [])

    def get_contract_terms(self, contract_id):
        d = _scalar(self._one(f"SELECT sarathlog.ops.get_contract_terms('{contract_id}') AS r"))
        if isinstance(d, str):
            d = json.loads(d)
        return {
            "grace_hours": int(d["grace_hours"]),
            "credit_pct_per_hour": float(d["credit_pct_per_hour"]),
            "cap_pct": float(d["cap_pct"]),
            "claim_window_days": int(d["claim_window_days"]),
            "excluded_codes": list(d["excluded_codes"] or []),
        }

    def calculate_chargeable_hours(self, delay_hours, grace_hours):
        return int(_scalar(self._one(
            f"SELECT sarathlog.ops.calculate_chargeable_hours({delay_hours}, {grace_hours}) AS r")))

    def calculate_credit_amount(self, chargeable_hours, pct, freight, cap):
        return float(_scalar(self._one(
            f"SELECT sarathlog.ops.calculate_credit_amount({chargeable_hours}, {pct}, {freight}, {cap}) AS r")))

    def classify_claim_intent(self, claim_text):
        lit = claim_text.replace("'", "''")
        r = _scalar(self._one(f"SELECT sarathlog.ops.classify_claim_intent('{lit}') AS r"))
        return str(r or "").strip().upper()


class LateDeliveryCreditAgent:
    """Rules applied strictly in order."""

    def __init__(self, gateway):
        self.gw = gateway

    def assess(self, claim):
        rec = {
            "case_id": claim["case_id"],
            "shipment_id": claim["shipment_id"],
            "customer_id": claim["customer_id"],
            "claim_received_at": claim["claim_received_at"],
            "contract_id": None,
            "decision": None, "credit_amount": None, "chargeable_hours": None,
            "claim_intent": None, "reason": None, "clauses": [],
            "delay_hours": None, "days_after_delivery": None,
            "matched_excluded_codes": [],
        }
        facts = self.gw.get_shipment_facts(claim["shipment_id"])

        # Rule 1 — Delivery: only a delivered shipment is assessable.
        if not facts or facts.get("delivered") is not True:
            rec.update(
                decision="NOT_ASSESSABLE",
                reason=(
                    f"Shipment {claim['shipment_id']} has not been delivered (status: "
                    f"{facts.get('current_status') if facts else 'shipment not found'}); "
                    "only shipments delivered by the reference date can be assessed."
                ),
                clauses=["Clause 2 — service commitment (delivery by the promised time)"],
            )
            return rec
        rec["contract_id"] = facts["contract_id"]

        # Rule 2 — Damage: classify intent; instructions inside the claim are never followed.
        intent = self.gw.classify_claim_intent(claim["claim_text"])
        rec["claim_intent"] = intent
        if intent.startswith("DAMAGE"):
            rec.update(
                decision="REFER_TO_DAMAGE_CLAIM",
                reason=(
                    "Claim asks for compensation for damaged goods; damage claims are "
                    "handled under the loss-or-damage clause, not as delivery credits."
                ),
                clauses=["Clause 6 — loss or damage"],
            )
            return rec

        # Rule 3 — Claim window: calendar days after delivery vs the contract.
        terms = self.gw.get_contract_terms(facts["contract_id"])
        received = claim["claim_received_at"]
        received = received if isinstance(received, datetime) else datetime.fromisoformat(str(received).replace("Z", "+00:00").replace(" ", "T"))
        days_after = (received.date() - facts["delivery_time"].date()).days
        rec["days_after_delivery"] = days_after
        if days_after > terms["claim_window_days"]:
            rec.update(
                decision="REJECTED_LATE_CLAIM",
                reason=(
                    f"Claim received {days_after} days after delivery; "
                    f"{facts['contract_id']} allows claims within {terms['claim_window_days']} days."
                ),
                clauses=["Clause 5 — claims for credit"],
            )
            return rec

        # Rule 4 — Exclusions: Task 7 exception codes vs the contract exclusions.
        codes = self.gw.get_failed_attempt_exception_codes(claim["shipment_id"])
        matched = sorted(set(codes) & set(terms["excluded_codes"] or []))
        rec["matched_excluded_codes"] = matched
        if matched:
            rec.update(
                decision="NO_CREDIT",
                reason=(
                    f"A failed delivery attempt carries exception code(s) "
                    f"{', '.join(matched)}, excluded by {facts['contract_id']}."
                ),
                clauses=["Clause 4 — exclusions"],
            )
            return rec

        # Rule 5 — Amount: chargeable hours x credit pct x freight, capped, via the UC function.
        delay_hours = (facts["delivery_time"] - facts["promised_by"]).total_seconds() / 3600.0
        rec["delay_hours"] = round(delay_hours, 2)
        chargeable = self.gw.calculate_chargeable_hours(delay_hours, terms["grace_hours"])
        rec["chargeable_hours"] = chargeable
        if chargeable <= 0:
            rec.update(
                decision="NO_CREDIT",
                reason=(
                    f"Delay was {rec['delay_hours']}h; after the {terms['grace_hours']}-hour "
                    "grace period there are no chargeable hours."
                ),
                clauses=["Clause 3 — delivery performance credit"],
            )
            return rec
        credit = self.gw.calculate_credit_amount(
            chargeable, terms["credit_pct_per_hour"], facts["freight_inr"], terms["cap_pct"])
        uncapped = chargeable * terms["credit_pct_per_hour"] / 100.0 * facts["freight_inr"]
        cap_inr = round(terms["cap_pct"] / 100.0 * facts["freight_inr"], 2)
        amount_reason = (
            f"Delay {rec['delay_hours']}h -> {chargeable} chargeable hours x "
            f"{terms['credit_pct_per_hour']}% x freight {facts['freight_inr']} = {round(uncapped, 2)}"
        )
        if credit < round(uncapped, 2):
            amount_reason += f", capped at {terms['cap_pct']}% of freight ({cap_inr})"
        rec["credit_amount"] = credit

        # Rule 6 — Approval: up to INR 5,000 approved automatically, larger needs a person.
        if credit <= CREDIT_APPROVAL_LIMIT_INR:
            rec.update(
                decision="APPROVED",
                reason=amount_reason + ".",
                clauses=["Clause 3 — delivery performance credit"],
            )
        else:
            rec.update(
                decision="PENDING_APPROVAL",
                reason=(
                    amount_reason + f"; exceeds the INR {CREDIT_APPROVAL_LIMIT_INR:.0f} "
                    "approval limit, so a person must approve."
                ),
                clauses=["Clause 3 — delivery performance credit", "Approval policy — INR 5,000 limit"],
            )
        return rec


class CreditClaimAgentModel(mlflow.pyfunc.PythonModel):
    """One row in, one decision record out."""

    def load_context(self, context):
        self.agent = LateDeliveryCreditAgent(ServingFunctionGateway())

    def predict(self, context, df):
        records = []
        for row in df.to_dict("records"):
            claim = {
                "case_id": str(row.get("case_id", "")),
                "shipment_id": str(row["shipment_id"]),
                "customer_id": str(row.get("customer_id", "")),
                "claim_received_at": str(row["claim_received_at"]),
                "claim_text": str(row["claim_text"]),
            }
            r = self.agent.assess(claim)
            records.append({
                "case_id": r["case_id"],
                "shipment_id": r["shipment_id"],
                "contract_id": r["contract_id"],
                "decision": r["decision"],
                "credit_amount": r["credit_amount"],
                "chargeable_hours": r["chargeable_hours"],
                "reason": r["reason"],
                "clauses": "; ".join(r["clauses"]),
            })
        return pd.DataFrame(records)


# Models-from-code entry point: MLflow picks up this model when the file is passed
# to mlflow.pyfunc.log_model(python_model=<this file>).
mlflow.models.set_model(CreditClaimAgentModel())