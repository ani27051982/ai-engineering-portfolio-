---
doc_id: record-keeping-standard
title: Record-Keeping Standard
version: 1.1
effective_date: 2024-05-20
owner: Head of Data Governance
supersedes:
---

# Record-Keeping Standard

Northwind Payments Ltd is a fictional payment institution. This document is synthetic and was written for a software demonstration.

## 1 Purpose

This standard defines how Northwind Payments Ltd creates, stores, protects and retrieves the records it needs to run its business and to demonstrate compliance. How long records are kept is set by the Data Retention and Deletion Policy, not by this standard. The Head of Data Governance owns this standard.

## 2 What counts as a record

A record is any information created or received in the course of business that is evidence of a decision, a transaction or an obligation. Records include customer files, payment instructions, approvals, policies, meeting minutes of governance committees and regulatory correspondence. Drafts and personal notes are not records unless they are relied on for a decision.

## 3 Creating records

### 3.1 Minimum metadata

Every record must carry a unique identifier, a record category from the record classification scheme, the business owner, the date of creation and the system of origin. Records without the minimum metadata are rejected by the records archive.

### 3.2 Approved systems

Records must be kept in an approved system of record listed in the system inventory. Personal email accounts, messaging apps on personal devices and removable media are not approved systems, and records must never be kept in them.

## 4 Integrity and security

Records in the archive are stored in write once storage so that they cannot be altered after they are filed. Every access to a record classified as confidential is logged, and the access logs are kept for two years. Records are encrypted at rest and in transit.

## 5 Retrieval

The firm must be able to retrieve any record requested by a regulator or a court within five business days. Customer due diligence records requested by the Financial Intelligence Unit must be produced within two business days. The Data Governance team tests retrieval every quarter by sampling 25 records from different categories.

## 6 Breaches of this standard

A record that is lost, altered without authority or kept outside an approved system is treated as an incident and reported under the Incident and Breach Notification Procedure. Repeated breaches by the same team are reported to the Operational Risk Committee.
