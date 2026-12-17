# Author: Animesh Kumar Dubey

"""Generate the synthetic Corvane corpus and the labelled question set.

Corvane is a fictional logistics software company. Everything here (teams, people,
services, vendors, projects, incidents and decisions) is invented. The generator is
deterministic: the same code always writes the same bytes, and ``--check`` fails when
the committed files under data/ differ from what it would write (CI runs it).

    python -m scripts.generate_corpus           # write data/corpus/*.md and data/eval/questions.jsonl
    python -m scripts.generate_corpus --check   # exit 1 if the committed files are stale

Facts are stated once, in the document that owns them (ownership in the service
document, leadership in the team document, a contract owner in the vendor document),
so answering a question about two linked facts needs two documents. Some sentences
refer to an entity by a short name ("the Ledger service", "Brightline") or with a small
misspelling, which the entity resolution step has to merge.
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CORPUS_DIR = ROOT / "data" / "corpus"
QUESTIONS_FILE = ROOT / "data" / "eval" / "questions.jsonl"


# ----------------------------------------------------------------------------- world


@dataclass(frozen=True)
class Team:
    slug: str
    name: str
    lead: str
    members: tuple[str, ...]
    mission: str
    rituals: str


@dataclass(frozen=True)
class Service:
    slug: str
    name: str
    alias: str
    team: str
    purpose: str
    depends_on: tuple[str, ...]
    vendor: tuple[str, str] | None  # (vendor name, what it provides)
    runs_on: str
    availability: str
    latency: str


@dataclass(frozen=True)
class Vendor:
    slug: str
    name: str
    alias: str
    owner: str
    provides: str
    renews: str
    value: str
    notice: str
    risks: tuple[str, ...]


@dataclass(frozen=True)
class Incident:
    number: int
    title: str
    service_ref: str  # how the incident document names the affected service
    severity: str
    date: str
    minutes: int
    commander: str
    root_cause: str
    caused_by: str | None  # a vendor, when one caused it
    actions: tuple[str, ...]


@dataclass(frozen=True)
class Project:
    slug: str
    name: str
    sponsor: str
    team: str
    changes: str
    technology: str | None
    goal: str
    status: str
    detail: str


@dataclass(frozen=True)
class Decision:
    number: int
    title: str
    applies_to: str
    approved_by: str
    part_of: str | None
    supersedes: int | None
    prompted_by: int | None
    context: str
    decision: str
    consequence: str
    status: str = "accepted"


TEAMS = (
    Team(
        "payments",
        "Payments",
        "Dana Whitlock",
        ("Omar Reyes", "Priya Natarajan"),
        "builds and runs the systems that move money for Corvane customers",
        "The team plans in two-week cycles and reviews every settlement discrepancy on Mondays.",
    ),
    Team(
        "platform",
        "Platform Infrastructure",
        "Marcus Feld",
        ("Lena Kovac", "Tomasz Wren"),
        "provides the compute, networking and deployment tooling that every other team builds on",
        "The team keeps a public roadmap and runs a weekly capacity review.",
    ),
    Team(
        "search",
        "Search and Discovery",
        "Aiko Brandt",
        ("Felix Osei",),
        "makes shipments, customers and documents findable in under a second",
        "The team measures relevance every Friday with a fixed set of judged searches.",
    ),
    Team(
        "messaging",
        "Messaging",
        "Rosa Lindqvist",
        ("Hugo Tran",),
        "delivers every email, push and text message that Corvane sends",
        "The team runs a delivery-rate review each morning and owns the customer contact preferences.",
    ),
    Team(
        "data",
        "Data Platform",
        "Nadia Petrov",
        ("Sam Okafor", "Jonah Pike"),
        "collects, curates and serves the data behind reporting and forecasting",
        "The team publishes a data catalogue and answers dataset requests within two working days.",
    ),
    Team(
        "security",
        "Security Engineering",
        "Elliot Grange",
        ("Mira Castell",),
        "protects staff and customer accounts and runs the vulnerability programme",
        "The team triages new vulnerabilities daily and runs a phishing exercise every quarter.",
    ),
)

SERVICES = (
    Service(
        "ledger-api",
        "Ledger API",
        "Ledger",
        "Payments",
        "records every money movement as double-entry postings",
        ("Sentinel Auth",),
        ("Brightline Payments", "card settlement"),
        "PostgreSQL",
        "99.95 percent",
        "180 milliseconds",
    ),
    Service(
        "tally-billing",
        "Tally Billing",
        "Tally",
        "Payments",
        "generates customer invoices and applies usage-based pricing",
        ("Ledger API",),
        None,
        "PostgreSQL",
        "99.9 percent",
        "450 milliseconds",
    ),
    Service(
        "harbor-gateway",
        "Harbor Gateway",
        "Harbor",
        "Platform Infrastructure",
        "terminates TLS and routes all public API traffic",
        ("Sentinel Auth",),
        ("Northgate Cloud", "load balancers and compute"),
        "Kubernetes",
        "99.99 percent",
        "40 milliseconds",
    ),
    Service(
        "orbit-scheduler",
        "Orbit Scheduler",
        "Orbit",
        "Platform Infrastructure",
        "runs scheduled and batch jobs for every team",
        ("Relay Queue",),
        ("Cobalt Monitoring", "job monitoring"),
        "Kubernetes",
        "99.5 percent",
        "2 seconds",
    ),
    Service(
        "atlas-search",
        "Atlas Search",
        "Atlas",
        "Search and Discovery",
        "indexes shipments and customer records for full-text search",
        ("Quarry Data Lake",),
        None,
        "OpenSearch",
        "99.9 percent",
        "250 milliseconds",
    ),
    Service(
        "beacon-notifications",
        "Beacon Notifications",
        "Beacon",
        "Messaging",
        "sends email, push and SMS notifications to customers",
        ("Relay Queue",),
        ("Kestrel SMS", "SMS delivery"),
        "Redis",
        "99.9 percent",
        "300 milliseconds",
    ),
    Service(
        "relay-queue",
        "Relay Queue",
        "Relay",
        "Messaging",
        "carries internal events between services",
        (),
        None,
        "Kafka",
        "99.95 percent",
        "25 milliseconds",
    ),
    Service(
        "quarry-data-lake",
        "Quarry Data Lake",
        "Quarry",
        "Data Platform",
        "stores raw and curated datasets for analytics",
        (),
        ("Fernhill Storage", "object storage"),
        "Iceberg",
        "99.5 percent",
        "5 seconds",
    ),
    Service(
        "prism-analytics",
        "Prism Analytics",
        "Prism",
        "Data Platform",
        "serves dashboards and scheduled reports",
        ("Quarry Data Lake",),
        None,
        "PostgreSQL",
        "99.5 percent",
        "1.5 seconds",
    ),
    Service(
        "sentinel-auth",
        "Sentinel Auth",
        "Sentinel",
        "Security Engineering",
        "issues and validates access tokens for staff and customers",
        (),
        ("Granite Identity", "staff single sign-on"),
        "PostgreSQL",
        "99.99 percent",
        "35 milliseconds",
    ),
)

VENDORS = (
    Vendor(
        "brightline-payments",
        "Brightline Payments",
        "Brightline",
        "Priya Natarajan",
        "card acquiring and settlement",
        "2027-06-30",
        "420,000 USD",
        "120 days",
        (
            "the contract auto-renews for three years unless notice is given 120 days before renewal",
            "the liability cap is one month of fees, far below the value of a settlement failure",
        ),
    ),
    Vendor(
        "northgate-cloud",
        "Northgate Cloud",
        "Northgate",
        "Lena Kovac",
        "compute, load balancers and managed networking",
        "2027-03-31",
        "1,150,000 USD",
        "90 days",
        (
            "hosting is single-region with no contractual failover to a second region",
            "egress fees are not capped and grew 30 percent last year",
        ),
    ),
    Vendor(
        "kestrel-sms",
        "Kestrel SMS",
        "Kestrel",
        "Hugo Tran",
        "SMS delivery in 40 countries",
        "2027-02-01",
        "84,000 USD",
        "60 days",
        (
            "there is no delivery-rate SLA for international messages",
            "a price increase of 18 percent applies at renewal",
        ),
    ),
    Vendor(
        "fernhill-storage",
        "Fernhill Storage",
        "Fernhill",
        "Sam Okafor",
        "object storage for the data lake",
        "2027-09-15",
        "260,000 USD",
        "90 days",
        (
            "data residency is limited to a single country, which blocks the planned expansion",
            "deletion of our data within 30 days of termination is not guaranteed",
        ),
    ),
    Vendor(
        "cobalt-monitoring",
        "Cobalt Monitoring",
        "Cobalt",
        "Tomasz Wren",
        "metrics, logs and job monitoring",
        "2027-01-15",
        "190,000 USD",
        "30 days",
        (
            "per-host pricing grows with autoscaling and is hard to forecast",
            "the vendor can change its ingestion API with only 30 days notice",
        ),
    ),
    Vendor(
        "granite-identity",
        "Granite Identity",
        "Granite",
        "Mira Castell",
        "staff single sign-on and multi-factor authentication",
        "2027-04-30",
        "150,000 USD",
        "60 days",
        (
            "an outage of single sign-on earns no service credits",
            "the subprocessor list can change without our consent",
        ),
    ),
)

INCIDENTS = (
    Incident(
        2041,
        "Ledger posting delays",
        "the Ledger service",
        "SEV-2",
        "2026-03-14",
        47,
        "Omar Reyes",
        "connection pool exhaustion after a deploy doubled the number of workers",
        None,
        ("cap the database connection pool per pod", "alert when pool saturation passes 80 percent"),
    ),
    Incident(
        2058,
        "Public API certificate expiry",
        "Harbor Gateway",
        "SEV-1",
        "2026-04-02",
        38,
        "Lena Kovac",
        "an expired TLS certificate on the public load balancer",
        None,
        ("automate certificate renewal", "alert 30 days before any certificate expires"),
    ),
    Incident(
        2063,
        "Text messages not delivered",
        "Beacon Notifications",
        "SEV-2",
        "2026-04-27",
        95,
        "Hugo Tran",
        "a regional outage at Kestrel SMS that dropped outbound text messages",
        "Kestrel SMS",
        ("add a second SMS provider", "queue undelivered messages for replay"),
    ),
    Incident(
        2077,
        "Search results missing",
        "Atlas Search",
        "SEV-3",
        "2026-05-19",
        120,
        "Felix Osei",
        "an index mapping change deployed without a canary",
        None,
        ("require a canary for index mapping changes", "add a search result count alert"),
    ),
    Incident(
        2085,
        "Staff locked out of internal tools",
        "Sentinel Auth",
        "SEV-2",
        "2026-06-08",
        64,
        "Mira Castell",
        "an outage at Granite Identity that blocked staff single sign-on",
        "Granite Identity",
        ("document a break-glass login procedure", "test the break-glass procedure every quarter"),
    ),
    Incident(
        2090,
        "Batch jobs stalled",
        "the Orbit service",
        "SEV-3",
        "2026-07-21",
        210,
        "Tomasz Wren",
        "an expired client certificate between Orbit Scheduler and Relay Queue",
        None,
        ("move client certificates to automated renewal", "page the on-call engineer when jobs stall"),
    ),
    Incident(
        2102,
        "Data lake exports throttled",
        "Quarry Data Lake",
        "SEV-3",
        "2026-09-03",
        180,
        "Sam Okafor",
        "request throttling at Fernhill Storage during a bulk export",
        "Fernhill Storage",
        ("spread bulk exports across the night", "negotiate a higher request quota"),
    ),
    Incident(
        2117,
        "Month-end invoices delayed",
        "Tally Billing",
        "SEV-2",
        "2026-10-31",
        75,
        "Priya Natarajan",
        "connection pool exhaustion in Tally Billing during month-end invoicing",
        None,
        ("load test month-end invoicing", "cap the database connection pool per pod"),
    ),
)

PROJECTS = (
    Project(
        "lantern",
        "Project Lantern",
        "Aiko Brandt",
        "Search and Discovery",
        "Atlas Search",
        "OpenSearch",
        "cut median search latency in half",
        "on track for 2027-Q1",
        "The project rebuilds the indexing pipeline and retires the old ranking rules.",
    ),
    Project(
        "keel",
        "Project Keel",
        "Dana Whitlock",
        "Payments",
        "Ledger API",
        None,
        "add a second card acquirer so settlement survives a vendor failure",
        "at risk because of the 120-day notice period in the current acquiring contract",
        "The project adds an acquirer-neutral settlement interface to the ledger.",
    ),
    Project(
        "meridian",
        "Project Meridian",
        "Hugo Tran",
        "Messaging",
        "Beacon Notifications",
        None,
        "route text messages through two SMS providers with automatic failover",
        "in design, with provider selection due in 2026-12",
        "The project follows the text message outage in April.",
    ),
    Project(
        "foundry",
        "Project Foundry",
        "Marcus Feld",
        "Platform Infrastructure",
        "Orbit Scheduler",
        "Kubernetes",
        "move every batch job onto shared Kubernetes clusters",
        "70 percent of jobs migrated",
        "The project removes the last hand-managed virtual machines.",
    ),
    Project(
        "tidepool",
        "Project Tidepool",
        "Jonah Pike",
        "Data Platform",
        "Quarry Data Lake",
        "Iceberg",
        "make curated datasets queryable within 15 minutes of an event",
        "on track for 2027-Q2",
        "The project replaces nightly batch loads with streaming ingestion.",
    ),
    Project(
        "bastion",
        "Project Bastion",
        "Mira Castell",
        "Security Engineering",
        "Sentinel Auth",
        None,
        "replace staff passwords with passkeys",
        "pilot running with two teams",
        "The project also adds a break-glass path that does not depend on single sign-on.",
    ),
)

DECISIONS = (
    Decision(
        7,
        "Use PostgreSQL as the default datastore",
        "Ledger API",
        "Dana Whitlock",
        "Project Keel",
        None,
        None,
        "Teams ran four different databases, which spread on-call knowledge thin.",
        "We decided that new services store their data in PostgreSQL unless a review approves another store.",
        "Teams share one backup, migration and tuning practice.",
    ),
    Decision(
        9,
        "Send notifications through a single SMS vendor",
        "Beacon Notifications",
        "Rosa Lindqvist",
        None,
        None,
        None,
        "One vendor was cheaper and simpler to integrate.",
        "We decided to route all text messages through one SMS vendor.",
        "A vendor outage stops every text message.",
        status="superseded",
    ),
    Decision(
        11,
        "Run batch jobs on Kubernetes",
        "Orbit Scheduler",
        "Marcus Feld",
        "Project Foundry",
        None,
        None,
        "Batch jobs ran on hand-managed virtual machines that drifted from their configuration.",
        "We decided to run every batch job as a Kubernetes job scheduled by Orbit.",
        "Jobs get the same deployment, logging and resource limits as services.",
    ),
    Decision(
        12,
        "Adopt OpenSearch for Atlas Search",
        "Atlas Search",
        "Aiko Brandt",
        "Project Lantern",
        None,
        None,
        "The self-managed search cluster needed manual shard balancing every month.",
        "We decided to move the search index to OpenSearch.",
        "Index mapping changes now go through a reviewed migration.",
    ),
    Decision(
        14,
        "Store curated data as Iceberg tables",
        "Quarry Data Lake",
        "Nadia Petrov",
        "Project Tidepool",
        None,
        None,
        "Curated datasets were rewritten in full every night.",
        "We decided to store curated datasets as Iceberg tables with incremental commits.",
        "Readers see consistent snapshots and old snapshots expire after 7 days.",
    ),
    Decision(
        16,
        "Add a second SMS provider",
        "Beacon Notifications",
        "Rosa Lindqvist",
        "Project Meridian",
        9,
        2063,
        "The April outage showed that one SMS vendor is a single point of failure.",
        "We decided to send text messages through two providers with health-based failover.",
        "Each provider must meet the same delivery-rate reporting.",
    ),
    Decision(
        19,
        "Require automated certificate renewal",
        "Harbor Gateway",
        "Elliot Grange",
        None,
        None,
        2058,
        "Two incidents this year were caused by certificates that expired unnoticed.",
        "We decided that every certificate is issued and renewed by automation, never by hand.",
        "Certificates that cannot be automated need a named owner and an expiry alert.",
    ),
    Decision(
        21,
        "Cap database connection pools per pod",
        "Ledger API",
        "Dana Whitlock",
        None,
        None,
        2041,
        "Scaling out workers multiplied open database connections until the pool was exhausted.",
        "We decided to cap the connection pool of every pod and to scale workers on queue depth.",
        "Throughput per pod is bounded, so capacity planning uses the pool cap.",
    ),
)


# ----------------------------------------------------------------------------- documents


@dataclass
class Doc:
    doc_id: str
    title: str
    doc_type: str
    entity: str
    sections: list[tuple[str, list[str]]] = field(default_factory=list)

    def render(self) -> str:
        lines = [
            "---",
            f"id: {self.doc_id}",
            f"title: {self.title}",
            f"type: {self.doc_type}",
            f"entity: {self.entity}",
            "---",
            "",
            f"# {self.title}",
            "",
        ]
        for heading, paragraphs in self.sections:
            if heading:
                lines += [f"## {heading}", ""]
            for paragraph in paragraphs:
                lines += [paragraph, ""]
        return "\n".join(lines).rstrip() + "\n"


def team_doc(team: Team) -> Doc:
    doc = Doc(f"team-{team.slug}", f"{team.name} team", "team", team.name)
    doc.sections.append(("", [f"The {team.name} team {team.mission}."]))
    people = [f"{team.lead} leads the {team.name} team."]
    people += [f"{member} is a member of the {team.name} team." for member in team.members]
    doc.sections.append(("People", [" ".join(people)]))
    doc.sections.append(
        (
            "Ways of working",
            [
                team.rituals,
                "On-call duty rotates weekly, and the person coming off call writes a short handover note.",
            ],
        )
    )
    return doc


def service_doc(svc: Service) -> Doc:
    doc = Doc(f"svc-{svc.slug}", svc.name, "service", svc.name)
    doc.sections.append(("", [f"The {svc.name} (also called {svc.alias}) {svc.purpose}."]))
    doc.sections.append(("Ownership", [f"The {svc.name} is owned by the {svc.team} team."]))
    deps = [f"The {svc.name} depends on {dep}." for dep in svc.depends_on]
    if svc.vendor:
        vendor, what = svc.vendor
        # one deliberate misspelling for entity resolution to merge
        vendor_ref = "Brightline Payment" if vendor == "Brightline Payments" else vendor
        deps.append(f"The {svc.name} uses {vendor_ref} for {what}.")
    deps.append(f"The {svc.name} runs on {svc.runs_on}.")
    doc.sections.append(("Dependencies", [" ".join(deps)]))
    doc.sections.append(
        (
            "Operations",
            [
                f"The {svc.name} has an availability target of {svc.availability}. "
                f"Its p99 latency objective is {svc.latency}.",
                "Deployments go through the shared pipeline with an automatic rollback on failed health checks.",
            ],
        )
    )
    return doc


def vendor_doc(vendor: Vendor) -> Doc:
    doc = Doc(f"vendor-{vendor.slug}", f"{vendor.name} contract summary", "vendor", vendor.name)
    doc.sections.append(("", [f"{vendor.name} (also called {vendor.alias}) provides {vendor.provides}."]))
    doc.sections.append(("Contract owner", [f"{vendor.owner} is the contract owner for {vendor.name}."]))
    doc.sections.append(
        (
            "Terms",
            [
                f"The {vendor.name} contract renews on {vendor.renews}. "
                f"The annual value of the {vendor.name} contract is {vendor.value}. "
                f"Termination requires {vendor.notice} written notice."
            ],
        )
    )
    doc.sections.append(("Risks", [" ".join(f"Risk: {risk}." for risk in vendor.risks)]))
    return doc


def incident_doc(inc: Incident) -> Doc:
    doc = Doc(f"inc-{inc.number}", f"INC-{inc.number}: {inc.title}", "incident", f"INC-{inc.number}")
    summary = (
        f"INC-{inc.number} affected {inc.service_ref} for {inc.minutes} minutes on {inc.date}. "
        f"It was rated {inc.severity}. {inc.commander} was the incident commander for INC-{inc.number}."
    )
    doc.sections.append(("Summary", [summary]))
    cause = f"The root cause of INC-{inc.number} was {inc.root_cause}."
    if inc.caused_by:
        cause += f" INC-{inc.number} was caused by an outage at {inc.caused_by}."
    doc.sections.append(("Root cause", [cause]))
    doc.sections.append(("Follow-up actions", [" ".join(f"Action: {a}." for a in inc.actions)]))
    doc.sections.append(
        (
            "Timeline",
            [
                "Alerts fired within five minutes, the incident channel was opened and status updates went "
                "out every 30 minutes until recovery."
            ],
        )
    )
    return doc


def project_doc(proj: Project) -> Doc:
    doc = Doc(f"proj-{proj.slug}", proj.name, "project", proj.name)
    intro = [
        f"{proj.sponsor} sponsors {proj.name}.",
        f"The {proj.team} team works on {proj.name}.",
        f"{proj.name} changes {proj.changes}.",
    ]
    if proj.technology:
        intro.append(f"{proj.name} migrates to {proj.technology}.")
    doc.sections.append(("", [" ".join(intro)]))
    doc.sections.append(("Goals", [f"Goal: {proj.goal}. {proj.detail}"]))
    doc.sections.append(("Status", [f"Status: {proj.status}."]))
    return doc


def decision_doc(dec: Decision) -> Doc:
    adr = f"ADR-{dec.number:03d}"
    doc = Doc(f"adr-{dec.number:03d}", f"{adr}: {dec.title}", "decision", adr)
    links = [f"{adr} applies to {dec.applies_to}.", f"{dec.approved_by} approved {adr}."]
    if dec.part_of:
        links.append(f"{adr} is part of {dec.part_of}.")
    if dec.supersedes:
        links.append(f"{adr} supersedes ADR-{dec.supersedes:03d}.")
    if dec.prompted_by:
        links.append(f"{adr} was prompted by INC-{dec.prompted_by}.")
    doc.sections.append(("", [f"Status: {dec.status}. " + " ".join(links)]))
    doc.sections.append(("Context", [dec.context]))
    doc.sections.append(("Decision", [dec.decision]))
    doc.sections.append(("Consequences", [dec.consequence]))
    return doc


def overview_docs() -> list[Doc]:
    overview = Doc("org-overview", "Corvane engineering overview", "overview", "Corvane")
    overview.sections.append(
        (
            "",
            [
                "Corvane builds software that plans, tracks and bills freight shipments for mid-sized "
                "carriers. Engineering is organised into six teams that each own a small set of services."
            ],
        )
    )
    overview.sections.append(
        (
            "How teams work together",
            [
                "Teams publish their service level objectives, run their own on-call rotation and record "
                "significant technical choices as architecture decision records. Incidents of severity "
                "SEV-1 and SEV-2 get a written review within five working days.",
                "Vendor contracts are reviewed every year by the contract owner together with finance.",
            ],
        )
    )
    oncall = Doc("oncall-handbook", "On-call handbook", "handbook", "On-call handbook")
    oncall.sections.append(
        (
            "Paging",
            [
                "The primary on-call engineer acknowledges a page within five minutes. If nobody "
                "acknowledges, the page escalates to the secondary and then to the engineering manager.",
            ],
        )
    )
    oncall.sections.append(
        (
            "Severity levels",
            [
                "SEV-1 means customers cannot use a core feature. SEV-2 means a core feature is degraded. "
                "SEV-3 means an internal feature is degraded with a workaround.",
            ],
        )
    )
    oncall.sections.append(
        (
            "Handover",
            [
                "At the end of a rotation the outgoing engineer writes down open issues, noisy alerts and "
                "anything that needs a follow-up ticket.",
            ],
        )
    )
    return [overview, oncall]


def build_docs() -> list[Doc]:
    docs: list[Doc] = []
    docs += [team_doc(t) for t in TEAMS]
    docs += [service_doc(s) for s in SERVICES]
    docs += [vendor_doc(v) for v in VENDORS]
    docs += [incident_doc(i) for i in INCIDENTS]
    docs += [project_doc(p) for p in PROJECTS]
    docs += [decision_doc(d) for d in DECISIONS]
    docs += overview_docs()
    return docs


# ----------------------------------------------------------------------------- questions


def q(qid: str, qtype: str, question: str, facts: list[str], docs: list[str], answerable: bool = True) -> dict:
    return {
        "id": qid,
        "type": qtype,
        "question": question,
        "gold_facts": facts,
        "supporting_docs": docs,
        "answerable": answerable,
    }


def _vendor(name: str) -> Vendor:
    return next(v for v in VENDORS if v.name == name)


def build_questions() -> list[dict]:
    kestrel, northgate = _vendor("Kestrel SMS"), _vendor("Northgate Cloud")
    single = [
        q("s01", "single_hop", "Who leads the Payments team?", ["Dana Whitlock"], ["team-payments"]),
        q("s02", "single_hop", "Which team owns Atlas Search?", ["Search and Discovery"], ["svc-atlas-search"]),
        q(
            "s03",
            "single_hop",
            "Which vendor does Beacon Notifications use for SMS delivery?",
            ["Kestrel SMS"],
            ["svc-beacon-notifications"],
        ),
        q("s04", "single_hop", "When does the Kestrel SMS contract renew?", [kestrel.renews], ["vendor-kestrel-sms"]),
        q("s05", "single_hop", "What was the root cause of INC-2041?", ["connection pool exhaustion"], ["inc-2041"]),
        q("s06", "single_hop", "Who was the incident commander for INC-2063?", ["Hugo Tran"], ["inc-2063"]),
        q("s07", "single_hop", "Which service does ADR-014 apply to?", ["Quarry Data Lake"], ["adr-014"]),
        q("s08", "single_hop", "Who sponsors Project Lantern?", ["Aiko Brandt"], ["proj-lantern"]),
        q("s09", "single_hop", "What does Relay Queue run on?", ["Kafka"], ["svc-relay-queue"]),
        q(
            "s10",
            "single_hop",
            "What is the availability target of the Ledger API?",
            ["99.95 percent"],
            ["svc-ledger-api"],
        ),
        q("s11", "single_hop", "What is the goal of Project Tidepool?", ["within 15 minutes"], ["proj-tidepool"]),
        q("s12", "single_hop", "Which decision supersedes ADR-009?", ["ADR-016"], ["adr-016"]),
        q(
            "s13",
            "single_hop",
            "What is the annual value of the Northgate Cloud contract?",
            [northgate.value],
            ["vendor-northgate-cloud"],
        ),
        q("s14", "single_hop", "Which team is Lena Kovac a member of?", ["Platform Infrastructure"], ["team-platform"]),
        q(
            "s15",
            "single_hop",
            "What are the follow-up actions for INC-2058?",
            ["automate certificate renewal"],
            ["inc-2058"],
        ),
        q("s16", "single_hop", "What does Orbit Scheduler do?", ["scheduled and batch jobs"], ["svc-orbit-scheduler"]),
    ]
    multi = [
        q(
            "m01",
            "multi_hop",
            "Who leads the team that owns the service affected by INC-2041?",
            ["Dana Whitlock"],
            ["inc-2041", "svc-ledger-api", "team-payments"],
        ),
        q(
            "m02",
            "multi_hop",
            "Who is the contract owner of the vendor that caused INC-2063?",
            ["Hugo Tran"],
            ["inc-2063", "vendor-kestrel-sms"],
        ),
        q(
            "m03",
            "multi_hop",
            "Which team owns the service that ADR-012 applies to?",
            ["Search and Discovery"],
            ["adr-012", "svc-atlas-search"],
        ),
        q(
            "m04",
            "multi_hop",
            "Who leads the team that works on Project Tidepool?",
            ["Nadia Petrov"],
            ["proj-tidepool", "team-data"],
        ),
        q(
            "m05",
            "multi_hop",
            "Which vendor is used by the service that Project Meridian changes?",
            ["Kestrel SMS"],
            ["proj-meridian", "svc-beacon-notifications"],
        ),
        q(
            "m06",
            "multi_hop",
            "Which team owns the service that Orbit Scheduler depends on?",
            ["Messaging"],
            ["svc-orbit-scheduler", "svc-relay-queue"],
        ),
        q(
            "m07",
            "multi_hop",
            "Who was the incident commander for the incident that prompted ADR-021?",
            ["Omar Reyes"],
            ["adr-021", "inc-2041"],
        ),
        q(
            "m08",
            "multi_hop",
            "Who sponsors the project that ADR-016 is part of?",
            ["Hugo Tran"],
            ["adr-016", "proj-meridian"],
        ),
        q(
            "m09",
            "multi_hop",
            "Who is the contract owner of the vendor used by Quarry Data Lake?",
            ["Sam Okafor"],
            ["svc-quarry-data-lake", "vendor-fernhill-storage"],
        ),
        q(
            "m10",
            "multi_hop",
            "Which services depend on the service owned by the Security Engineering team?",
            ["Ledger API", "Harbor Gateway"],
            ["svc-sentinel-auth", "svc-ledger-api", "svc-harbor-gateway"],
        ),
        q(
            "m11",
            "multi_hop",
            "When does the contract of the vendor used by Harbor Gateway renew?",
            [northgate.renews],
            ["svc-harbor-gateway", "vendor-northgate-cloud"],
        ),
        q(
            "m12",
            "multi_hop",
            "Who leads the team whose service was affected by INC-2102?",
            ["Nadia Petrov"],
            ["inc-2102", "svc-quarry-data-lake", "team-data"],
        ),
        q(
            "m13",
            "multi_hop",
            "Which team is the incident commander of INC-2085 a member of?",
            ["Security Engineering"],
            ["inc-2085", "team-security"],
        ),
        q(
            "m14",
            "multi_hop",
            "Which incident affected the service that Project Lantern changes?",
            ["INC-2077"],
            ["proj-lantern", "inc-2077"],
        ),
        q(
            "m15",
            "multi_hop",
            "Who approved the decision that applies to the service affected by INC-2058?",
            ["Elliot Grange"],
            ["inc-2058", "adr-019"],
        ),
        q(
            "m16",
            "multi_hop",
            "What does the service changed by Project Keel run on?",
            ["PostgreSQL"],
            ["proj-keel", "svc-ledger-api"],
        ),
        q(
            "m17",
            "multi_hop",
            "Who sponsors the project that changes the service affected by INC-2085?",
            ["Mira Castell"],
            ["inc-2085", "proj-bastion"],
        ),
        q(
            "m18",
            "multi_hop",
            "Who is the contract owner of the vendor that caused INC-2102?",
            ["Sam Okafor"],
            ["inc-2102", "vendor-fernhill-storage"],
        ),
    ]
    global_ = [
        q(
            "g01",
            "global",
            "What are the main risks across all vendor contracts?",
            [
                "auto-renews",
                "liability cap",
                "single-region",
                "egress fees",
                "delivery-rate SLA",
                "price increase",
                "data residency",
                "deletion",
                "per-host pricing",
                "ingestion API",
                "service credits",
                "subprocessor",
            ],
            [f"vendor-{v.slug}" for v in VENDORS],
        ),
        q(
            "g02",
            "global",
            "What are the recurring root causes across all incidents?",
            ["connection pool exhaustion", "expired", "Kestrel SMS", "Granite Identity", "Fernhill Storage", "canary"],
            [f"inc-{i.number}" for i in INCIDENTS],
        ),
        q(
            "g03",
            "global",
            "What are the main themes across all decisions?",
            ["PostgreSQL", "Kubernetes", "OpenSearch", "Iceberg", "two providers", "automation", "connection pool"],
            [f"adr-{d.number:03d}" for d in DECISIONS],
        ),
        q(
            "g04",
            "global",
            "Summarise the goals of all projects.",
            ["search latency", "second card acquirer", "two SMS providers", "batch job", "15 minutes", "passkeys"],
            [f"proj-{p.slug}" for p in PROJECTS],
        ),
        q(
            "g05",
            "global",
            "What follow-up actions recur across incident reviews?",
            ["connection pool", "certificate renewal", "second SMS provider", "canary", "break-glass", "load test"],
            [f"inc-{i.number}" for i in INCIDENTS],
        ),
        q(
            "g06",
            "global",
            "When do all the vendor contracts renew?",
            [v.renews for v in VENDORS],
            [f"vendor-{v.slug}" for v in VENDORS],
        ),
        q(
            "g07",
            "global",
            "What is the overall status of the projects across the organisation?",
            ["on track", "at risk", "in design", "70 percent", "pilot"],
            [f"proj-{p.slug}" for p in PROJECTS],
        ),
        q(
            "g08",
            "global",
            "What availability targets do services commit to across the platform?",
            ["99.95 percent", "99.9 percent", "99.99 percent", "99.5 percent"],
            [f"svc-{s.slug}" for s in SERVICES],
        ),
    ]
    unanswerable = [
        q("u01", "unanswerable", "Who leads the Legal team?", [], [], answerable=False),
        q("u02", "unanswerable", "What is the annual value of the Zephyr Telecom contract?", [], [], answerable=False),
        q("u03", "unanswerable", "What was the root cause of INC-3001?", [], [], answerable=False),
        q("u04", "unanswerable", "Which office building does the Payments team sit in?", [], [], answerable=False),
        q("u05", "unanswerable", "What is the parental leave policy?", [], [], answerable=False),
        q("u06", "unanswerable", "Which vendor provides satellite links for Harbor Gateway?", [], [], answerable=False),
    ]
    return single + multi + global_ + unanswerable


# ----------------------------------------------------------------------------- output


def render_all() -> dict[Path, str]:
    files: dict[Path, str] = {}
    for doc in build_docs():
        files[CORPUS_DIR / f"{doc.doc_id}.md"] = doc.render()
    questions = build_questions()
    files[QUESTIONS_FILE] = "".join(json.dumps(item, ensure_ascii=False) + "\n" for item in questions)
    return files


def check(files: dict[Path, str]) -> list[str]:
    problems = []
    for path, text in files.items():
        if not path.exists():
            problems.append(f"missing: {path.relative_to(ROOT)}")
        elif path.read_text(encoding="utf-8") != text:
            problems.append(f"differs: {path.relative_to(ROOT)}")
    expected = {p.name for p in files if p.parent == CORPUS_DIR}
    for path in sorted(CORPUS_DIR.glob("*.md")):
        if path.name not in expected:
            problems.append(f"unexpected: {path.relative_to(ROOT)}")
    return problems


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--check", action="store_true", help="fail if committed files are stale")
    args = parser.parse_args(argv)
    files = render_all()
    if args.check:
        problems = check(files)
        for problem in problems:
            print(problem, file=sys.stderr)
        if problems:
            print("run: python -m scripts.generate_corpus", file=sys.stderr)
            return 1
        n_docs = sum(1 for p in files if p.parent == CORPUS_DIR)
        print(f"ok: {n_docs} documents and the question set match the generator")
        return 0
    CORPUS_DIR.mkdir(parents=True, exist_ok=True)
    QUESTIONS_FILE.parent.mkdir(parents=True, exist_ok=True)
    for stale in CORPUS_DIR.glob("*.md"):
        if stale not in files:
            stale.unlink()
    for path, text in files.items():
        path.write_text(text, encoding="utf-8")
    n_docs = sum(1 for p in files if p.parent == CORPUS_DIR)
    print(
        f"wrote {n_docs} documents to {CORPUS_DIR.relative_to(ROOT)} and "
        f"{len(build_questions())} questions to {QUESTIONS_FILE.relative_to(ROOT)}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
