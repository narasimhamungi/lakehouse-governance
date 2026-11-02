"""The read path for every consumer (CLI, notebooks, the serving layer).

A read resolves the principal to a role, checks the grant, runs the query
under that role's Postgres identity (SET LOCAL ROLE) against the role's own
view, and writes one append-only audit row whether the read was allowed or
denied. The checks here give clear error messages; the database enforces
the same rules independently, which `execute_as` exists to prove.
"""
from __future__ import annotations

import hashlib
from dataclasses import dataclass

import pandas as pd
import psycopg2
from psycopg2 import errors, sql

from lhgov.entitlements.policy import Policy, PolicyError, parse_predicate


class EntitlementDenied(PermissionError):
    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class Filter:
    column: str
    op: str
    value: object = None
    values: tuple = ()


def _db_reason(exc: Exception) -> str:
    text = (getattr(exc, "pgerror", None) or str(exc)).strip().splitlines()[0]
    return "database refused: " + text.replace("ERROR:", "").strip()


def _fingerprint(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()[:16]


class Gateway:
    def __init__(self, conn, policy: Policy):
        self.conn = conn
        self.policy = policy

    # ------------------------------------------------------------------ audit
    def _audit(self, principal: str, role: str | None, dataset_id: str | None, columns, decision: str,
               rows: int | None, reason: str | None, fingerprint: str | None) -> None:
        with self.conn.cursor() as cur:
            cur.execute(
                """INSERT INTO governance.access_audit (principal, role_name, dataset_id, columns_requested,
                                                        decision, rows_returned, reason, query_fingerprint)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
                (principal, role, dataset_id, list(columns) if columns else None, decision, rows, reason, fingerprint),
            )
        self.conn.commit()

    def _deny(self, principal, role, dataset_id, columns, reason, fingerprint=None):
        self._audit(principal, role, dataset_id, columns, "denied", None, reason, fingerprint)
        raise EntitlementDenied(reason)

    # ------------------------------------------------------------ resolution
    def role_for(self, principal: str) -> str | None:
        with self.conn.cursor() as cur:
            cur.execute("SELECT role_name FROM governance.ent_principal WHERE principal = %s AND active", (principal,))
            row = cur.fetchone()
        self.conn.commit()
        return row[0] if row else None

    def entitlements(self, principal: str) -> dict[str, list[str]]:
        role = self.role_for(principal)
        if role is None or role not in self.policy.roles:
            return {}
        return {ds: list(g.columns) for ds, g in self.policy.roles[role].grants.items()}

    # ------------------------------------------------------------------ reads
    def read(self, principal: str, dataset_id: str, columns: list[str] | None = None,
             filters: list[Filter] | None = None, order_by: list[str] | None = None,
             limit: int | None = None) -> pd.DataFrame:
        role = self.role_for(principal)
        if role is None or role not in self.policy.roles:
            self._deny(principal, None, dataset_id, columns, "unknown or inactive principal")
        grant = self.policy.grant_for(role, dataset_id)
        if grant is None:
            self._deny(principal, role, dataset_id, columns, f"role {role} has no grant on {dataset_id}")
        wanted = list(columns) if columns else list(grant.columns)
        unlicensed = [c for c in wanted if c not in grant.columns]
        if unlicensed:
            self._deny(principal, role, dataset_id, wanted, f"columns not licensed to {role}: {unlicensed}")
        compiled = []
        for f in filters or []:
            if f.column not in grant.columns:
                self._deny(principal, role, dataset_id, wanted, f"cannot filter on unlicensed column {f.column}")
            try:
                raw = {"column": f.column, "op": f.op}
                if f.op in ("in", "not_in"):
                    raw["values"] = list(f.values)
                else:
                    raw["value"] = f.value
                compiled.append(parse_predicate(raw, grant.columns, "filter").compile())
            except PolicyError as exc:
                self._deny(principal, role, dataset_id, wanted, str(exc))
        for col in order_by or []:
            if col.lstrip("-") not in wanted:
                self._deny(principal, role, dataset_id, wanted, f"cannot order by {col}: not selected")

        ds = self.policy.datasets[dataset_id]
        pg_role = self.policy.roles[role].pg_role
        query = sql.SQL("SELECT {cols} FROM {schema}.{view}").format(
            cols=sql.SQL(", ").join(sql.Identifier(c) for c in wanted),
            schema=sql.Identifier(self.policy.roles[role].schema), view=sql.Identifier(ds.view_name))
        if compiled:
            query = sql.SQL("{} WHERE {}").format(query, sql.SQL(" AND ").join(compiled))
        if order_by:
            query = sql.SQL("{} ORDER BY {}").format(query, sql.SQL(", ").join(
                sql.SQL("{} DESC").format(sql.Identifier(c[1:])) if c.startswith("-") else sql.Identifier(c)
                for c in order_by))
        if limit is not None:
            query = sql.SQL("{} LIMIT {}").format(query, sql.Literal(int(limit)))
        text = query.as_string(self.conn)
        try:
            with self.conn:
                with self.conn.cursor() as cur:
                    cur.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(pg_role)))
                    cur.execute(query)
                    data = cur.fetchall()
                    names = [d[0] for d in cur.description]
        except (errors.InsufficientPrivilege, errors.UndefinedTable) as exc:
            self._deny(principal, role, dataset_id, wanted, _db_reason(exc), _fingerprint(text))
        frame = pd.DataFrame(data, columns=names)
        self._audit(principal, role, dataset_id, wanted, "allowed", len(frame), None, _fingerprint(text))
        return frame

    def execute_as(self, principal: str, raw_sql: str) -> list[tuple]:
        """Run arbitrary SQL under the principal's database role. Exists to
        show that enforcement does not depend on going through read()."""
        role = self.role_for(principal)
        if role is None or role not in self.policy.roles:
            self._deny(principal, None, None, None, "unknown or inactive principal", _fingerprint(raw_sql))
        pg_role = self.policy.roles[role].pg_role
        try:
            with self.conn:
                with self.conn.cursor() as cur:
                    cur.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(pg_role)))
                    cur.execute(raw_sql)
                    out = cur.fetchall() if cur.description else []
        except psycopg2.Error as exc:
            self._deny(principal, role, None, None, _db_reason(exc), _fingerprint(raw_sql))
        self._audit(principal, role, None, None, "allowed", len(out), "raw sql", _fingerprint(raw_sql))
        return out
