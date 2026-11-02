"""Entitlement policy: datasets, roles, grants and principals, loaded from
config/entitlements.yml, validated, and compiled into Postgres DDL.

Enforcement is the database's job, not the caller's: each role becomes a
NOLOGIN Postgres role that owns nothing and is granted SELECT only on the
views in its own schema (ent_<role>). Each view projects the licensed
columns and carries the row filter in its WHERE clause, and is created with
security_barrier so a caller-supplied function cannot see filtered rows.
The base tables are never granted, so even raw SQL under the role fails.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path

import yaml
from psycopg2 import sql

NAME = re.compile(r"^[a-z][a-z0-9_]{0,40}$")
RELATION = re.compile(r"^[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*$")
RELATIVE = re.compile(r"^-\d+ (minute|minutes|hour|hours|day|days)$")
OPS = {"=": "=", "!=": "<>", "<": "<", "<=": "<=", ">": ">", ">=": ">=", "in": "IN", "not_in": "NOT IN"}
ROLE_PREFIX = "lhgov_"


class PolicyError(ValueError):
    pass


@dataclass(frozen=True)
class Predicate:
    column: str
    op: str
    value: object = None
    values: tuple = ()
    relative: str | None = None

    def compile(self) -> sql.Composable:
        col = sql.Identifier(self.column)
        if self.op in ("in", "not_in"):
            items = sql.SQL(", ").join(sql.Literal(v) for v in self.values)
            return sql.SQL("{} {} ({})").format(col, sql.SQL(OPS[self.op]), items)
        if self.relative is not None:
            rhs = sql.SQL("(now() + {}::interval)").format(sql.Literal(self.relative))
        else:
            rhs = sql.Literal(self.value)
        return sql.SQL("{} {} {}").format(col, sql.SQL(OPS[self.op]), rhs)


@dataclass(frozen=True)
class Grant:
    dataset_id: str
    columns: tuple[str, ...]
    row_filter: tuple[Predicate, ...] = ()


@dataclass(frozen=True)
class Role:
    name: str
    description: str
    grants: dict[str, Grant]

    @property
    def pg_role(self) -> str:
        return ROLE_PREFIX + self.name

    @property
    def schema(self) -> str:
        return "ent_" + self.name


@dataclass(frozen=True)
class DatasetBinding:
    dataset_id: str
    relation: str
    columns: tuple[str, ...]
    description: str = ""
    base_view: str | None = None

    @property
    def view_name(self) -> str:
        return self.dataset_id.replace(".", "_")


@dataclass
class Policy:
    datasets: dict[str, DatasetBinding]
    roles: dict[str, Role]
    principals: dict[str, str]
    gateway_login: str | None = None
    source: Path | None = field(default=None, compare=False)

    def grant_for(self, role: str, dataset_id: str) -> Grant | None:
        r = self.roles.get(role)
        return r.grants.get(dataset_id) if r else None


def parse_predicate(raw: dict, columns: tuple[str, ...], where: str) -> Predicate:
    col, op = raw.get("column"), raw.get("op")
    if col not in columns:
        raise PolicyError(f"{where}: filter column '{col}' is not a column of the dataset")
    if op not in OPS:
        raise PolicyError(f"{where}: unknown op '{op}'")
    if op in ("in", "not_in"):
        values = raw.get("values")
        if not isinstance(values, list) or not values:
            raise PolicyError(f"{where}: '{op}' needs a non-empty 'values' list")
        return Predicate(col, op, values=tuple(values))
    if "relative" in raw:
        rel = str(raw["relative"]).strip()
        if not RELATIVE.match(rel):
            raise PolicyError(f"{where}: relative must look like '-15 minutes' or '-1 day'")
        return Predicate(col, op, relative=rel)
    if "value" not in raw:
        raise PolicyError(f"{where}: predicate needs value, values or relative")
    return Predicate(col, op, value=raw["value"])


def parse_policy(raw: dict, source: Path | None = None) -> Policy:
    datasets: dict[str, DatasetBinding] = {}
    for ds_id, d in (raw.get("datasets") or {}).items():
        relation = d.get("relation", "")
        if not RELATION.match(relation):
            raise PolicyError(f"dataset {ds_id}: relation must be schema.name in lower case")
        base_view = d.get("base_view")
        if base_view and not relation.startswith(("governance.", "refdata.")):
            raise PolicyError(f"dataset {ds_id}: lhgov only creates base views in its own schemas")
        cols = tuple(d.get("columns") or ())
        if not cols:
            raise PolicyError(f"dataset {ds_id}: list its columns")
        datasets[ds_id] = DatasetBinding(ds_id, relation, cols, d.get("description", ""), base_view)
    roles: dict[str, Role] = {}
    for name, r in (raw.get("roles") or {}).items():
        if not NAME.match(name):
            raise PolicyError(f"role '{name}': use lower case letters, digits and underscores")
        grants: dict[str, Grant] = {}
        for ds_id, g in (r.get("grants") or {}).items():
            if ds_id not in datasets:
                raise PolicyError(f"role {name}: grant on unknown dataset {ds_id}")
            available = datasets[ds_id].columns
            cols = g.get("columns", "all")
            cols = available if cols == "all" else tuple(cols)
            unknown = [c for c in cols if c not in available]
            if unknown:
                raise PolicyError(f"role {name} on {ds_id}: unknown columns {unknown}")
            preds = tuple(parse_predicate(p, available, f"role {name} on {ds_id}") for p in g.get("row_filter") or ())
            grants[ds_id] = Grant(ds_id, cols, preds)
        roles[name] = Role(name, r.get("description", ""), grants)
    principals = {str(p): str(role) for p, role in (raw.get("principals") or {}).items()}
    for p, role in principals.items():
        if role not in roles:
            raise PolicyError(f"principal {p}: unknown role {role}")
    return Policy(datasets, roles, principals, raw.get("gateway_login"), source)


def load_policy(path: Path) -> Policy:
    return parse_policy(yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}, Path(path))


def compile_policy(policy: Policy) -> list[sql.Composable]:
    """DDL that makes the database match the policy. Role schemas are rebuilt
    on every apply, so removing a grant from the file removes the view."""
    stmts: list[sql.Composable] = []
    for ds in policy.datasets.values():
        if ds.base_view:
            schema, name = ds.relation.split(".")
            stmts.append(sql.SQL("CREATE OR REPLACE VIEW {}.{} AS {}").format(
                sql.Identifier(schema), sql.Identifier(name), sql.SQL(ds.base_view.strip().rstrip(";"))))
    for role in policy.roles.values():
        stmts.append(sql.SQL(
            "DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = {lit}) "
            "THEN CREATE ROLE {ident} NOLOGIN; END IF; END $$"
        ).format(lit=sql.Literal(role.pg_role), ident=sql.Identifier(role.pg_role)))
        stmts.append(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(role.schema)))
        stmts.append(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(role.schema)))
        for grant in role.grants.values():
            ds = policy.datasets[grant.dataset_id]
            schema, name = ds.relation.split(".")
            query = sql.SQL("SELECT {cols} FROM {schema}.{name}").format(
                cols=sql.SQL(", ").join(sql.Identifier(c) for c in grant.columns),
                schema=sql.Identifier(schema), name=sql.Identifier(name))
            if grant.row_filter:
                query = sql.SQL("{} WHERE {}").format(query, sql.SQL(" AND ").join(p.compile() for p in grant.row_filter))
            stmts.append(sql.SQL("CREATE VIEW {}.{} WITH (security_barrier = true) AS {}").format(
                sql.Identifier(role.schema), sql.Identifier(ds.view_name), query))
        stmts.append(sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(
            sql.Identifier(role.schema), sql.Identifier(role.pg_role)))
        stmts.append(sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA {} TO {}").format(
            sql.Identifier(role.schema), sql.Identifier(role.pg_role)))
        if policy.gateway_login:
            stmts.append(sql.SQL("GRANT {} TO {}").format(
                sql.Identifier(role.pg_role), sql.Identifier(policy.gateway_login)))
    return stmts


def apply_policy(conn, policy: Policy) -> dict[str, int]:
    """Compile and apply the policy in one transaction, then mirror it into
    the governance.ent_* catalog tables. Roles that disappeared from the file
    lose their schema and catalog rows."""
    with conn.cursor() as cur:
        cur.execute("SELECT role_name FROM governance.ent_role")
        previous = {r[0] for r in cur.fetchall()}
        for gone in sorted(previous - set(policy.roles)):
            cur.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier("ent_" + gone)))
        for stmt in compile_policy(policy):
            cur.execute(stmt)
        cur.execute("DELETE FROM governance.ent_principal")
        cur.execute("DELETE FROM governance.ent_policy")
        cur.execute("DELETE FROM governance.ent_role")
        for role in policy.roles.values():
            cur.execute("INSERT INTO governance.ent_role (role_name, pg_role, description) VALUES (%s, %s, %s)",
                        (role.name, role.pg_role, role.description))
            for grant in role.grants.values():
                filt = None
                if grant.row_filter:
                    filt = sql.SQL(" AND ").join(p.compile() for p in grant.row_filter).as_string(conn)
                cur.execute(
                    """INSERT INTO governance.ent_policy (role_name, dataset_id, columns, row_filter, view_name)
                       VALUES (%s, %s, %s, %s, %s)""",
                    (role.name, grant.dataset_id, list(grant.columns), filt,
                     f"{role.schema}.{policy.datasets[grant.dataset_id].view_name}"),
                )
        for principal, role in policy.principals.items():
            cur.execute("INSERT INTO governance.ent_principal (principal, role_name) VALUES (%s, %s)", (principal, role))
    conn.commit()
    return {"roles": len(policy.roles), "grants": sum(len(r.grants) for r in policy.roles.values()),
            "principals": len(policy.principals), "removed_roles": len(previous - set(policy.roles))}
